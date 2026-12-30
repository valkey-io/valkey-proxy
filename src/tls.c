/* ── TLS (make BUILD_TLS=yes) ─────────────────────────────────────────────
 *
 * The build decides, not the config: with BUILD_TLS=yes both sides of the
 * proxy speak TLS, without it both are plaintext. (A Unix socket client is
 * never TLS, as in Valkey: that traffic doesn't leave the host.)
 *
 * Backends: every connection the proxy opens to a Valkey node -- the startup
 * and refresh CLUSTER NODES fetches, the version probe, and every worker
 * pool / shared (mux) connection -- does a TLS handshake right after the TCP
 * connect, inside tcp_connect_timeout() (config.c), waiting for it.
 *
 * Clients: client_tls_start() is called as a worker takes a client over, and
 * the handshake then advances with the event loop (client_tls_handshake()),
 * never blocking the worker's other clients.
 *
 * Callers keep working with a plain int fd: the SSL object lives in a table
 * indexed by fd, and conn_read() / conn_write() / conn_close() look it up.
 * For an fd without one they are read() / write() / close().
 *
 * conn_read() / conn_write() follow read() / write(): > 0 bytes, 0 at
 * EOF, -1 with errno set -- EAGAIN when OpenSSL wants to wait for the socket
 * (SSL_ERROR_WANT_READ / _WANT_WRITE). Under the edge-triggered event loop
 * that keeps every existing "read until EAGAIN" loop correct: without
 * read-ahead OpenSSL reads one record at a time, so bytes it hasn't handed
 * back yet stay in its buffer exactly as they would have stayed in the
 * socket's, and the next edge drains both. A caller that stops reading
 * before EAGAIN gets no edge for those bytes: it must check
 * conn_read_pending() before waiting (client_input_pending() in proxy.h
 * does).
 *
 * Writes: SSL_MODE_ENABLE_PARTIAL_WRITE lets conn_write() report a short
 * count like write() (it keeps calling SSL_write() until the socket is full),
 * and SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER lets a retry after EAGAIN pass
 * the same bytes from a different address (wbuf may be realloc'ed in
 * between). It must be the same bytes, though: after EAGAIN, even with
 * nothing reported as written, OpenSSL may hold an encrypted record of them.
 *
 * The table entry is cleared before close(): another thread may get the
 * same fd number back from socket() the moment it's closed. */
#include "proxy.h"

#ifdef USE_TLS
#include <openssl/x509v3.h>
#include <poll.h>
#include <sys/resource.h>
#include <time.h>

static SSL_CTX *g_backend_ctx = NULL; /* proxy as a TLS client */
static SSL_CTX *g_client_ctx = NULL;  /* proxy as the TLS server */
static SSL **g_fd_ssl = NULL;         /* fd -> SSL, NULL for a plain fd */
static int g_fd_ssl_cap = 0;

static void log_ssl_errors(const char *what) {
    unsigned long e;
    int any = 0;
    while ((e = ERR_get_error()) != 0) {
        char buf[256];
        ERR_error_string_n(e, buf, sizeof(buf));
        LOG_CRITICAL(LC_CONFIG, "%s: %s", what, buf);
        any = 1;
    }
    if (!any) LOG_CRITICAL(LC_CONFIG, "%s failed", what);
}

/* Loads a certificate chain and its key into ctx; the names are the
 * proxy.conf options, for the log. -1 after logging why. */
static int load_cert(SSL_CTX *ctx, const char *cert, const char *cert_opt, const char *key, const char *key_opt) {
    char what[128];
    if (SSL_CTX_use_certificate_chain_file(ctx, cert) != 1) {
        snprintf(what, sizeof(what), "TLS: loading %s", cert_opt);
        log_ssl_errors(what);
        return -1;
    }
    if (SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1) {
        snprintf(what, sizeof(what), "TLS: loading %s", key_opt);
        log_ssl_errors(what);
        return -1;
    }
    if (SSL_CTX_check_private_key(ctx) != 1) {
        LOG_CRITICAL(LC_CONFIG, "TLS: %s and %s don't match", cert_opt, key_opt);
        return -1;
    }
    return 0;
}

static int client_ctx_init(void) {
    const char *cert = g_config.tls_cert_file, *key = g_config.tls_key_file;
    if (!cert[0] || !key[0]) {
        LOG_CRITICAL(LC_CONFIG, "this build speaks TLS to its clients: set tls-cert-file and tls-key-file "
                                "(or build without BUILD_TLS=yes for plaintext)");
        return -1;
    }
    /* Same meaning, default and CA requirement as Valkey's own option. */
    const char *auth = g_config.tls_auth_clients;
    const char *ca_file = g_config.tls_ca_cert_file[0] ? g_config.tls_ca_cert_file : NULL;
    const char *ca_dir = g_config.tls_ca_cert_dir[0] ? g_config.tls_ca_cert_dir : NULL;
    int verify = SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT;
    if (!strcmp(auth, "no"))
        verify = SSL_VERIFY_NONE;
    else if (!strcmp(auth, "optional"))
        verify = SSL_VERIFY_PEER;
    if (verify != SSL_VERIFY_NONE && !ca_file && !ca_dir) {
        LOG_CRITICAL(LC_CONFIG,
                     "tls-auth-clients %s needs tls-ca-cert-file or tls-ca-cert-dir to check the clients' "
                     "certificates against (tls-auth-clients no doesn't ask for one)",
                     auth);
        return -1;
    }
    SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
    if (!ctx) {
        log_ssl_errors("TLS (clients): SSL_CTX_new");
        return -1;
    }
    SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
    /* RELEASE_BUFFERS: an idle client doesn't hold on to its record buffers. */
    SSL_CTX_set_mode(ctx,
                     SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER | SSL_MODE_RELEASE_BUFFERS);
    SSL_CTX_set_options(ctx, SSL_OP_NO_COMPRESSION | SSL_OP_NO_RENEGOTIATION | SSL_OP_CIPHER_SERVER_PREFERENCE);
    SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_OFF); /* resumption uses tickets, nothing kept here */
    if (load_cert(ctx, cert, "tls-cert-file", key, "tls-key-file") < 0) {
        SSL_CTX_free(ctx);
        return -1;
    }
    if ((ca_file || ca_dir) && SSL_CTX_load_verify_locations(ctx, ca_file, ca_dir) != 1) {
        log_ssl_errors("TLS (clients): loading tls-ca-cert-file/-dir");
        SSL_CTX_free(ctx);
        return -1;
    }
    SSL_CTX_set_verify(ctx, verify, NULL);
    /* With client certificates OpenSSL refuses to resume a session (from a
     * ticket) unless this is set. */
    static const unsigned char sid_ctx[] = "valkey-proxy";
    SSL_CTX_set_session_id_context(ctx, sid_ctx, sizeof(sid_ctx) - 1);
    g_client_ctx = ctx;
    LOG_INFO(LC_CONFIG, "TLS to clients enabled: cert=%s auth-clients=%s ca=%s", cert, auth,
             ca_file ? ca_file : (ca_dir ? ca_dir : "(none)"));
    return 0;
}

static int backend_ctx_init(void) {
    const char *cert = g_config.tls_backend_cert_file, *key = g_config.tls_backend_key_file;
    if (!cert[0] != !key[0]) {
        LOG_CRITICAL(LC_CONFIG, "tls-backend-cert-file and tls-backend-key-file must be set together");
        return -1;
    }
    SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
    if (!ctx) {
        log_ssl_errors("TLS (backend): SSL_CTX_new");
        return -1;
    }
    SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
    SSL_CTX_set_mode(ctx, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    SSL_CTX_set_options(ctx, SSL_OP_NO_COMPRESSION);

    const char *ca_file = g_config.tls_backend_ca_cert_file[0] ? g_config.tls_backend_ca_cert_file : NULL;
    const char *ca_dir = g_config.tls_backend_ca_cert_dir[0] ? g_config.tls_backend_ca_cert_dir : NULL;
    if (ca_file || ca_dir) {
        if (SSL_CTX_load_verify_locations(ctx, ca_file, ca_dir) != 1) {
            log_ssl_errors("TLS (backend): loading tls-backend-ca-cert-file/-dir");
            SSL_CTX_free(ctx);
            return -1;
        }
    } else if (g_config.tls_backend_verify_peer && SSL_CTX_set_default_verify_paths(ctx) != 1) {
        log_ssl_errors("TLS (backend): loading the system CA store");
        SSL_CTX_free(ctx);
        return -1;
    }
    SSL_CTX_set_verify(ctx, g_config.tls_backend_verify_peer ? SSL_VERIFY_PEER : SSL_VERIFY_NONE, NULL);

    if (cert[0]) {
        if (load_cert(ctx, cert, "tls-backend-cert-file", key, "tls-backend-key-file") < 0) {
            SSL_CTX_free(ctx);
            return -1;
        }
    }

    g_backend_ctx = ctx;
    LOG_INFO(LC_CONFIG, "TLS to backends enabled: ca=%s cert=%s verify-peer=%s%s%s",
             ca_file ? ca_file : (ca_dir ? ca_dir : "(system)"), cert[0] ? cert : "(none)",
             g_config.tls_backend_verify_peer ? "yes" : "no",
             g_config.tls_backend_server_name[0] ? " server-name=" : "", g_config.tls_backend_server_name);
    return 0;
}

int tls_init(void) {
    /* No cleanup at exit(): the workers and the refresh thread still run
     * then, and may be in the middle of an OpenSSL call. */
    OPENSSL_init_ssl(OPENSSL_INIT_NO_ATEXIT, NULL);
    /* Every fd the process can hold: the soft RLIMIT_NOFILE, as raised by
     * adjust_open_files_limit() before this runs. An unlimited or huge
     * limit is capped; a connection on an fd past the table is refused
     * (see ssl_new_on_fd()). */
    rlim_t cap = (rlim_t)g_config.max_connection + 64;
    struct rlimit lim;
    if (getrlimit(RLIMIT_NOFILE, &lim) == 0 && lim.rlim_cur != RLIM_INFINITY && lim.rlim_cur > cap) cap = lim.rlim_cur;
    if (cap > (1 << 20)) cap = 1 << 20;
    g_fd_ssl = zcalloc((size_t)cap, sizeof(*g_fd_ssl));
    if (!g_fd_ssl) {
        LOG_CRITICAL(LC_CONFIG, "TLS: out of memory");
        return -1;
    }
    g_fd_ssl_cap = (int)cap;
    return client_ctx_init() < 0 || backend_ctx_init() < 0 ? -1 : 0;
}

static SSL *fd_ssl(int fd) {
    if (fd < 0 || fd >= g_fd_ssl_cap) return NULL;
    return __atomic_load_n(&g_fd_ssl[fd], __ATOMIC_ACQUIRE);
}

/* A new SSL from ctx on fd, not in the table yet. NULL after logging why. */
static SSL *ssl_new_on_fd(SSL_CTX *ctx, int fd, const char *peer) {
    if (fd < 0 || fd >= g_fd_ssl_cap) {
        LOG_WARN(LC_POOL, "TLS handshake with %s: fd %d is past the TLS table (%d)", peer, fd, g_fd_ssl_cap);
        return NULL;
    }
    ERR_clear_error();
    SSL *ssl = SSL_new(ctx);
    if (!ssl || SSL_set_fd(ssl, fd) != 1) {
        LOG_WARN(LC_POOL, "TLS handshake with %s: out of memory", peer);
        ERR_clear_error();
        SSL_free(ssl);
        return NULL;
    }
    return ssl;
}

static void fd_ssl_set(int fd, SSL *ssl) {
    SSL *stale = __atomic_exchange_n(&g_fd_ssl[fd], ssl, __ATOMIC_ACQ_REL);
    if (stale) {
        /* An fd closed with close() instead of conn_close(): a bug. */
        LOG_WARN(LC_POOL, "TLS: fd %d still had a TLS session from a closed connection", fd);
        SSL_free(stale);
    }
}

/* Why the last handshake call failed, into buf; clears the error queue. */
static const char *handshake_error(SSL *ssl, int err, int saved_errno, char *buf, size_t cap) {
    long vr = SSL_get_verify_result(ssl);
    unsigned long e = ERR_peek_error();
    if (vr != X509_V_OK) snprintf(buf, cap, "certificate verify failed: %s", X509_verify_cert_error_string(vr));
#ifdef SSL_R_UNEXPECTED_EOF_WHILE_READING
    else if (e && ERR_GET_REASON(e) == SSL_R_UNEXPECTED_EOF_WHILE_READING)
        snprintf(buf, cap, "connection closed by the peer");
#endif
    else if (e)
        ERR_error_string_n(e, buf, cap);
    else if (err == SSL_ERROR_SYSCALL && saved_errno)
        snprintf(buf, cap, "%s", strerror(saved_errno));
    else
        snprintf(buf, cap, "connection closed by the peer");
    ERR_clear_error();
    return buf;
}

static long long ms_left(const struct timespec *deadline) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (long long)(deadline->tv_sec - now.tv_sec) * 1000 + (deadline->tv_nsec - now.tv_nsec) / 1000000;
}

/* Runs the TLS handshake on fd (connected and non-blocking), bounded by
 * timeout_ms (on top of the TCP connect's own). host is what the proxy was told to connect to -- a node's IP
 * from CLUSTER NODES, or server-ip -- and the certificate must name it (as
 * an IP or DNS SAN) unless tls-backend-server-name says otherwise or
 * tls-backend-verify-peer is no. 0 on success; -1 after logging why, with
 * fd left open for the caller to close. */
int backend_tls_handshake(int fd, const char *host, int port, int timeout_ms) {
    SSL *ssl = ssl_new_on_fd(g_backend_ctx, fd, host);
    if (!ssl) return -1;
    const char *name = g_config.tls_backend_server_name[0] ? g_config.tls_backend_server_name : host;
    struct in_addr a4;
    int is_ip = inet_pton(AF_INET, name, &a4) == 1;
    if (!is_ip) SSL_set_tlsext_host_name(ssl, name); /* SNI is for names only */
    if (g_config.tls_backend_verify_peer) {
        int ok = is_ip ? X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), name) : SSL_set1_host(ssl, name);
        if (ok != 1) {
            LOG_WARN(LC_POOL, "TLS handshake with %s:%d: can't verify against \"%s\"", host, port, name);
            SSL_free(ssl);
            return -1;
        }
    }

    struct timespec deadline;
    clock_gettime(CLOCK_MONOTONIC, &deadline);
    deadline.tv_sec += timeout_ms / 1000;
    deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }
    for (;;) {
        ERR_clear_error();
        errno = 0;
        int rc = SSL_connect(ssl);
        int saved_errno = errno;
        if (rc == 1) break;
        int err = SSL_get_error(ssl, rc);
        if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
            long long left = ms_left(&deadline);
            struct pollfd pfd = {.fd = fd, .events = err == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT};
            int pr = 0;
            if (left > 0) {
                do pr = poll(&pfd, 1, (int)left);
                while (pr < 0 && errno == EINTR);
            }
            if (pr > 0) continue;
            LOG_WARN(LC_POOL, "TLS handshake with %s:%d: timed out after %d ms", host, port, timeout_ms);
            SSL_free(ssl);
            return -1;
        }
        char buf[256];
        LOG_WARN(LC_POOL, "TLS handshake with %s:%d: %s", host, port,
                 handshake_error(ssl, err, saved_errno, buf, sizeof(buf)));
        SSL_free(ssl);
        return -1;
    }

    fd_ssl_set(fd, ssl);
    LOG_DEBUG(LC_POOL, "TLS handshake with %s:%d done: fd=%d %s %s", host, port, fd, SSL_get_version(ssl),
              SSL_get_cipher_name(ssl));
    return 0;
}

/* Puts a client's fd (non-blocking, just accepted) in TLS mode; its
 * handshake is then driven by client_tls_accept(). -1 after logging why. */
int client_tls_start(int fd, const char *addr) {
    SSL *ssl = ssl_new_on_fd(g_client_ctx, fd, addr);
    if (!ssl) return -1;
    SSL_set_accept_state(ssl);
    fd_ssl_set(fd, ssl);
    return 0;
}

/* Takes a client's handshake as far as the socket allows: 1 done, 0 waiting
 * for an event (*events: EL_READABLE or EL_WRITABLE), -1 failed, with the
 * reason in err. */
int client_tls_accept(int fd, int *events, char *err, size_t cap) {
    SSL *ssl = fd_ssl(fd);
    if (!ssl) {
        snprintf(err, cap, "no TLS session");
        return -1;
    }
    ERR_clear_error();
    errno = 0;
    int rc = SSL_accept(ssl);
    int saved_errno = errno;
    if (rc == 1) return 1;
    int e = SSL_get_error(ssl, rc);
    if (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) {
        *events = e == SSL_ERROR_WANT_READ ? EL_READABLE : EL_WRITABLE;
        return 0;
    }
    handshake_error(ssl, e, saved_errno, err, cap);
    SSL_set_quiet_shutdown(ssl, 1);
    return -1;
}

/* Bytes OpenSSL has already taken off the socket and decrypted, but not
 * handed out: the rest of the record conn_read() last read from (at most
 * 16KB). Reading that many can't block. */
int conn_read_pending(int fd) {
    SSL *ssl = fd_ssl(fd);
    return ssl ? SSL_pending(ssl) : 0;
}

/* A failed SSL_read()/SSL_write() as read()/write() would report it. */
static ssize_t tls_io_result(SSL *ssl, int rc, int fd, const char *op) {
    int saved_errno = errno;
    int err = SSL_get_error(ssl, rc);
    switch (err) {
        case SSL_ERROR_WANT_READ:
        case SSL_ERROR_WANT_WRITE: errno = EAGAIN; return -1;
        case SSL_ERROR_ZERO_RETURN: /* close_notify */ return 0;
        case SSL_ERROR_SYSCALL:
            /* No close_notify, just a closed socket (OpenSSL 1.1), or a socket
         * error. Either way the session can't be shut down cleanly. */
            SSL_set_quiet_shutdown(ssl, 1);
            ERR_clear_error();
            if (saved_errno == 0) return 0;
            errno = saved_errno;
            return -1;
        default: {
            SSL_set_quiet_shutdown(ssl, 1);
            unsigned long e = ERR_peek_error();
#ifdef SSL_R_UNEXPECTED_EOF_WHILE_READING
            if (ERR_GET_REASON(e) == SSL_R_UNEXPECTED_EOF_WHILE_READING) {
                ERR_clear_error();
                return 0;
            }
#endif
            char buf[256] = "";
            if (e) ERR_error_string_n(e, buf, sizeof(buf));
            /* E.g. the server refusing the proxy's certificate: under TLS 1.3
         * it does that after the client side of the handshake is done, so
         * the alert first shows up here. */
            LOG_WARN(LC_POOL, "TLS %s on fd=%d failed: %s", op, fd, buf[0] ? buf : "unknown error");
            ERR_clear_error();
            errno = EIO;
            return -1;
        }
    }
}

ssize_t conn_read(int fd, void *buf, size_t len) {
    SSL *ssl = fd_ssl(fd);
    if (!ssl) return read(fd, buf, len);
    if (len > INT_MAX) len = INT_MAX;
    ERR_clear_error();
    errno = 0;
    int rc = SSL_read(ssl, buf, (int)len);
    if (rc > 0) return rc;
    return tls_io_result(ssl, rc, fd, "read");
}

/* Loops: in partial-write mode SSL_write() returns after each record (at
 * most 16KB), with the socket not necessarily full -- stopping there would
 * leave the caller waiting for an EL_WRITABLE edge that never comes. Like
 * write(), a short count means the socket took no more. */
ssize_t conn_write(int fd, const void *buf, size_t len) {
    SSL *ssl = fd_ssl(fd);
    if (!ssl) return write(fd, buf, len);
    if (len == 0) return 0;
    if (len > INT_MAX) len = INT_MAX;
    size_t done = 0;
    while (done < len) {
        ERR_clear_error();
        errno = 0;
        int rc = SSL_write(ssl, (const char *)buf + done, (int)(len - done));
        if (rc > 0) {
            done += (size_t)rc;
            continue;
        }
        ssize_t r = tls_io_result(ssl, rc, fd, "write");
        /* EAGAIN after some bytes went out: report those; the caller comes
         * back with the rest, which starts with the record OpenSSL is
         * still holding (ACCEPT_MOVING_WRITE_BUFFER allows the new address). */
        if (done > 0 && r < 0 && errno == EAGAIN) break;
        return done > 0 && r < 0 ? (ssize_t)done : r;
    }
    return (ssize_t)done;
}

/* An idle backend connection (no request in flight) turned readable. 1 if
 * it's still usable: all it had were TLS records carrying no data, such as
 * the TLS 1.3 session tickets a server sends right after the handshake.
 * 0 if it's closed, failed, or sent bytes nobody asked for. */
int backend_idle_readable_ok(int fd) {
    char buf[256];
    ssize_t n = conn_read(fd, buf, sizeof(buf));
    return n < 0 && errno == EAGAIN;
}

int conn_close(int fd) {
    if (fd >= 0 && fd < g_fd_ssl_cap) {
        SSL *ssl = __atomic_exchange_n(&g_fd_ssl[fd], NULL, __ATOMIC_ACQ_REL);
        if (ssl) {
            /* One close_notify, without waiting for the server's: a socket
             * that can't take it right away just doesn't get one. */
            ERR_clear_error();
            if (!SSL_get_quiet_shutdown(ssl) && SSL_is_init_finished(ssl)) SSL_shutdown(ssl);
            ERR_clear_error();
            SSL_free(ssl);
        }
    }
    return close(fd);
}

/* Serial (hex) and seconds until expiry of cert, for INFO's TLS section. */
static void cert_info(X509 *cert, char *serial, size_t cap, long long *expires_in) {
    if (!cert) return;
    BIGNUM *bn = ASN1_INTEGER_to_BN(X509_get_serialNumber(cert), NULL);
    char *hex = bn ? BN_bn2hex(bn) : NULL;
    if (hex) snprintf(serial, cap, "%s", hex);
    OPENSSL_free(hex);
    BN_free(bn);
    int days = 0, secs = 0;
    if (ASN1_TIME_diff(&days, &secs, NULL, X509_get0_notAfter(cert))) *expires_in = (long long)days * 86400 + secs;
}

/* The certificate the proxy shows its clients. */
void client_tls_cert_info(char *serial, size_t cap, long long *expires) {
    snprintf(serial, cap, "none");
    *expires = 0;
    if (g_client_ctx) cert_info(SSL_CTX_get0_certificate(g_client_ctx), serial, cap, expires);
}

/* The client certificate the proxy shows the backends and the first CA
 * certificate it checks theirs against; "none"/0 when unset. */
void backend_tls_cert_info(char *client_serial, size_t client_cap, long long *client_expires, char *ca_serial,
                           size_t ca_cap, long long *ca_expires) {
    snprintf(client_serial, client_cap, "none");
    snprintf(ca_serial, ca_cap, "none");
    *client_expires = *ca_expires = 0;
    if (!g_backend_ctx) return;
    cert_info(SSL_CTX_get0_certificate(g_backend_ctx), client_serial, client_cap, client_expires);
    X509_STORE *store = SSL_CTX_get_cert_store(g_backend_ctx);
    STACK_OF(X509_OBJECT) *objs = store ? X509_STORE_get0_objects(store) : NULL;
    for (int i = 0; objs && i < sk_X509_OBJECT_num(objs); i++) {
        X509 *ca = X509_OBJECT_get0_X509(sk_X509_OBJECT_value(objs, i));
        if (ca) {
            cert_info(ca, ca_serial, ca_cap, ca_expires);
            break;
        }
    }
}

#else /* !USE_TLS */

ssize_t conn_read(int fd, void *buf, size_t len) {
    return read(fd, buf, len);
}
ssize_t conn_write(int fd, const void *buf, size_t len) {
    return write(fd, buf, len);
}
int conn_close(int fd) {
    return close(fd);
}
int conn_read_pending(int fd) {
    (void)fd;
    return 0;
}
int backend_idle_readable_ok(int fd) {
    char buf[256];
    ssize_t n = read(fd, buf, sizeof(buf));
    return n < 0 && errno == EAGAIN;
}

#endif
