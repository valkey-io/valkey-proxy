/* run-test as a TLS client of the proxies (--tls-ca). The suites work with
 * plain fds; the SSL object of each is kept here, by fd. */
#define TLS_CLIENT_IMPL
#include "test_common.h"

#ifdef USE_TLS
#include <errno.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <signal.h>
#include <sys/time.h>

#define MAX_FD 65536
static SSL_CTX *g_ctx;
static SSL *g_ssl[MAX_FD];
static struct {
    char host[64];
    int port;
} g_proxies[4];
static int g_nproxies;

int tls_client_init(const char *ca_file, const char *cert, const char *key) {
    signal(SIGPIPE, SIG_IGN);
    g_ctx = SSL_CTX_new(TLS_client_method());
    if (!g_ctx || SSL_CTX_load_verify_locations(g_ctx, ca_file, NULL) != 1) {
        fprintf(stderr, "--tls-ca: can't load %s\n", ca_file);
        ERR_print_errors_fp(stderr);
        return -1;
    }
    SSL_CTX_set_verify(g_ctx, SSL_VERIFY_PEER, NULL);
    if (cert[0] && (SSL_CTX_use_certificate_chain_file(g_ctx, cert) != 1 ||
                    SSL_CTX_use_PrivateKey_file(g_ctx, key, SSL_FILETYPE_PEM) != 1)) {
        fprintf(stderr, "--tls-cert / --tls-key: can't load %s, %s\n", cert, key);
        ERR_print_errors_fp(stderr);
        return -1;
    }
    return 0;
}

SSL_CTX *tls_client_ctx(void) {
    return g_ctx;
}

/* Gives ctx a self-signed certificate, made here. */
static int use_stranger_cert(SSL_CTX *ctx) {
    EVP_PKEY *pk = NULL;
    EVP_PKEY_CTX *kc = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, NULL);
    X509 *x = X509_new();
    int ok = kc && x && EVP_PKEY_keygen_init(kc) == 1 && EVP_PKEY_CTX_set_rsa_keygen_bits(kc, 2048) == 1 &&
             EVP_PKEY_keygen(kc, &pk) == 1;
    if (ok) {
        X509_set_version(x, 2);
        ASN1_INTEGER_set(X509_get_serialNumber(x), 1);
        X509_gmtime_adj(X509_getm_notBefore(x), -3600);
        X509_gmtime_adj(X509_getm_notAfter(x), 3600);
        X509_set_pubkey(x, pk);
        X509_NAME_add_entry_by_txt(X509_get_subject_name(x), "CN", MBSTRING_ASC, (const unsigned char *)"stranger", -1,
                                   -1, 0);
        X509_set_issuer_name(x, X509_get_subject_name(x));
        ok = X509_sign(x, pk, EVP_sha256()) > 0 && SSL_CTX_use_certificate(ctx, x) == 1 &&
             SSL_CTX_use_PrivateKey(ctx, pk) == 1;
    }
    EVP_PKEY_CTX_free(kc);
    EVP_PKEY_free(pk);
    X509_free(x);
    return ok;
}

/* 1 served, 0 turned away, -1 couldn't tell (setup failed or timed out).
 * Under TLS 1.3 the client's side of the handshake is done before the proxy
 * has seen its certificate: only the PING tells. */
int tls_client_served(const char *host, int port, int cert) {
    int fd = tcp_connect(host, port), r = -1;
    struct timeval tv = {.tv_sec = 5};
    SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
    SSL *ssl = NULL;
    if (fd < 0 || !ctx || (cert == TLS_STRANGER_CERT && !use_stranger_cert(ctx))) goto done;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ssl = SSL_new(ctx);
    SSL_set_fd(ssl, fd);
    char buf[8] = "";
    int rc = SSL_connect(ssl);
    if (rc == 1) {
        SSL_write(ssl, "PING\r\n", 6);
        rc = SSL_read(ssl, buf, sizeof(buf) - 1);
    }
    if (rc > 0)
        r = !strcmp(buf, "+PONG\r\n");
    else if (SSL_get_error(ssl, rc) != SSL_ERROR_WANT_READ)
        r = 0;
done:
    ERR_clear_error();
    SSL_free(ssl);
    SSL_CTX_free(ctx);
    if (fd >= 0) close(fd);
    return r;
}

void tls_client_add_proxy(const char *host, int port) {
    snprintf(g_proxies[g_nproxies].host, sizeof(g_proxies[0].host), "%s", host);
    g_proxies[g_nproxies++].port = port;
}

int tls_client_wanted(const char *host, int port) {
    for (int i = 0; i < g_nproxies; i++)
        if (g_proxies[i].port == port && !strcmp(g_proxies[i].host, host)) return 1;
    return 0;
}

int tls_client_start(int fd, const char *host) {
    if (fd >= MAX_FD) return -1;
    SSL *ssl = SSL_new(g_ctx);
    if (!ssl) return -1;
    SSL_set_fd(ssl, fd);
    X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), host);
    if (SSL_connect(ssl) != 1) {
        ERR_print_errors_fp(stderr);
        SSL_free(ssl);
        return -1;
    }
    g_ssl[fd] = ssl;
    return 0;
}

static SSL *ssl_of(int fd) {
    return fd >= 0 && fd < MAX_FD ? g_ssl[fd] : NULL;
}

static ssize_t io_result(SSL *ssl, int rc) {
    if (rc > 0) return rc;
    int e = SSL_get_error(ssl, rc);
    if (e == SSL_ERROR_ZERO_RETURN) return 0;
    /* SO_RCVTIMEO ran out */
    errno = e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE ? EAGAIN : EIO;
    return -1;
}

ssize_t tls_client_read(int fd, void *buf, size_t len) {
    SSL *ssl = ssl_of(fd);
    if (!ssl) return read(fd, buf, len);
    if (len == 0) return 0;
    ERR_clear_error();
    return io_result(ssl, SSL_read(ssl, buf, (int)len));
}

ssize_t tls_client_write(int fd, const void *buf, size_t len) {
    SSL *ssl = ssl_of(fd);
    if (!ssl) return write(fd, buf, len);
    if (len == 0) return 0;
    ERR_clear_error();
    return io_result(ssl, SSL_write(ssl, buf, (int)len));
}

int tls_client_close(int fd) {
    SSL *ssl = ssl_of(fd);
    if (ssl) {
        g_ssl[fd] = NULL;
        ERR_clear_error();
        SSL_shutdown(ssl);
        ERR_clear_error();
        SSL_free(ssl);
    }
    return close(fd);
}

#else /* !USE_TLS */

int tls_client_init(const char *ca_file, const char *cert, const char *key) {
    (void)ca_file, (void)cert, (void)key;
    fprintf(stderr, "--tls-ca needs a run-test built with make BUILD_TLS=yes test\n");
    return -1;
}
void tls_client_add_proxy(const char *host, int port) {
    (void)host, (void)port;
}
int tls_client_wanted(const char *host, int port) {
    (void)host, (void)port;
    return 0;
}
int tls_client_start(int fd, const char *host) {
    (void)fd, (void)host;
    return -1;
}
int tls_client_served(const char *host, int port, int cert) {
    (void)host, (void)port, (void)cert;
    return -1;
}

#endif
