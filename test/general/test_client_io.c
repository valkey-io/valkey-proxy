/* The proxy's side of a client connection: input it can't take in at once,
 * output the client doesn't read at once, and, with --tls-ca, the TLS
 * handshake. All but the handshake tests run on a plaintext proxy too. */
#include "test_common.h"
#ifdef USE_TLS
#include <openssl/ssl.h>
SSL_CTX *tls_client_ctx(void);
#endif
#include <errno.h>
#include <sys/time.h>
#include <time.h>

static void set_timeout(int fd, int sec) {
    struct timeval tv = {.tv_sec = sec};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
}

static int io_conn(const char *host, int port) {
    int fd = proxy_connect(host, port);
    if (fd >= 0) set_timeout(fd, 10);
    return fd;
}

static int io_send(int fd, const char *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = write(fd, buf + sent, len - sent);
        if (n <= 0) return 0;
        sent += (size_t)n;
    }
    return 1;
}

static int next_is(int fd, const char *want) {
    char r[256];
    return resp_next_str(fd, r, sizeof(r)) && !strcmp(r, want);
}

static int ping_ok(int fd) {
    return fd >= 0 && resp_send(fd, 1, "PING") == 0 && next_is(fd, "+PONG");
}

/* Reads and compares, without keeping it, n bytes of c and a CRLF. */
static int body_is(int fd, char c, int n) {
    static char buf[65536];
    for (int left = n; left > 0;) {
        int want = left < (int)sizeof(buf) ? left : (int)sizeof(buf);
        if (read_exact(fd, buf, want) < 0) return 0;
        for (int i = 0; i < want; i++)
            if (buf[i] != c) return 0;
        left -= want;
    }
    return read_exact(fd, buf, 2) == 2 && buf[0] == '\r' && buf[1] == '\n';
}

/* Commands the proxy runs one at a time, all in one write (one TLS record):
 * it stops reading at each, with the rest already off the socket. */
static int one_write_pipeline(int fd) {
    static char buf[16000];
    int off = 0, rounds = 0;
    const char *round = "*1\r\n$4\r\nPING\r\n"
                        "*3\r\n$3\r\nSET\r\n$8\r\ntc:io:pl\r\n$1\r\nv\r\n"
                        "*3\r\n$5\r\nBLPOP\r\n$10\r\ntc:io:list\r\n$4\r\n0.01\r\n"
                        "*3\r\n$4\r\nEVAL\r\n$8\r\nreturn 7\r\n$1\r\n0\r\n"
                        "*2\r\n$3\r\nGET\r\n$8\r\ntc:io:pl\r\n";
    int rl = (int)strlen(round);
    while (rounds < 20 && off + rl <= (int)sizeof(buf)) {
        memcpy(buf + off, round, (size_t)rl);
        off += rl;
        rounds++;
    }
    if (!io_send(fd, buf, (size_t)off)) return 0;
    for (int i = 0; i < rounds; i++) {
        char l[64];
        if (read_line(fd, l, sizeof(l)) < 0 || strcmp(l, "+PONG")) return 0;
        if (read_line(fd, l, sizeof(l)) < 0 || strcmp(l, "+OK")) return 0;
        if (read_line(fd, l, sizeof(l)) < 0 || (strcmp(l, "*-1") && strcmp(l, "$-1") && strcmp(l, "_"))) return 0;
        if (read_line(fd, l, sizeof(l)) < 0 || strcmp(l, ":7")) return 0;
        if (read_line(fd, l, sizeof(l)) < 0 || strcmp(l, "$1") || !body_is(fd, 'v', 1)) return 0;
    }
    return 1;
}

/* A command bigger than the proxy's input buffer and a PING, in one write:
 * over TLS the last record holds the end of the one and all of the other,
 * and no event announces the PING once the first is read. */
static int big_then_ping(int fd, const char *cmd) {
    enum { SIZE = 20000 };
    static char buf[SIZE + 128];
    int off = snprintf(buf, sizeof(buf), "*3\r\n$%d\r\n%s\r\n$9\r\ntc:io:big\r\n$%d\r\n", (int)strlen(cmd), cmd, SIZE);
    memset(buf + off, 'b', SIZE);
    off += SIZE;
    static const char tail[] = "\r\n*1\r\n$4\r\nPING\r\n";
    memcpy(buf + off, tail, sizeof(tail) - 1);
    off += (int)sizeof(tail) - 1;
    return io_send(fd, buf, (size_t)off) && next_is(fd, "+OK") && next_is(fd, "+PONG");
}

static int big_value(int fd, int size) {
    char hdr[128], l[64];
    char *v = malloc((size_t)size + 2);
    if (!v) return 0;
    memset(v, 'b', (size_t)size);
    memcpy(v + size, "\r\n", 2);
    int n = snprintf(hdr, sizeof(hdr), "*3\r\n$3\r\nSET\r\n$9\r\ntc:io:big\r\n$%d\r\n", size);
    int ok = io_send(fd, hdr, (size_t)n) && io_send(fd, v, (size_t)size + 2) && next_is(fd, "+OK");
    free(v);
    if (!ok || resp_send(fd, 2, "GET", "tc:io:big") < 0) return 0;
    snprintf(hdr, sizeof(hdr), "$%d", size);
    return read_line(fd, l, sizeof(l)) > 0 && !strcmp(l, hdr) && body_is(fd, 'b', size);
}

/* 1MB replies pile up behind a full socket before the first is read. */
static int slow_reader_values(int fd) {
    enum { SIZE = 1 << 20, N = 24 };
    if (!big_value(fd, SIZE)) return 0;
    for (int i = 0; i < N; i++)
        if (resp_send(fd, 2, "GET", "tc:io:big") < 0) return 0;
    struct timespec ts = {.tv_nsec = 500000000};
    nanosleep(&ts, NULL);
    for (int i = 0; i < N; i++) {
        char l[64];
        if (read_line(fd, l, sizeof(l)) < 0 || strcmp(l, "$1048576") || !body_is(fd, 'b', SIZE)) return 0;
    }
    return 1;
}

/* The same with the proxy's own error replies, over 8MB of them. */
static int slow_reader_errors(int fd) {
    enum { N = 300000 };
    static const char want[] = "-ERR unsupport command\r\n";
    enum { WL = sizeof(want) - 1 };
    char *cmds = malloc(N * 3);
    static char buf[WL * 1000];
    if (!cmds) return 0;
    for (int i = 0; i < N; i++) memcpy(cmds + i * 3, "X\r\n", 3);
    int ok = io_send(fd, cmds, N * 3);
    free(cmds);
    struct timespec ts = {.tv_nsec = 500000000};
    nanosleep(&ts, NULL);
    for (int i = 0; ok && i < N / 1000; i++) {
        ok = read_exact(fd, buf, (int)sizeof(buf)) > 0;
        for (int k = 0; ok && k < 1000; k++) ok = !memcmp(buf + k * WL, want, WL);
    }
    return ok;
}

#ifdef USE_TLS
/* The handshake with the client's bytes sent one at a time, then PING. */
static int slow_handshake(const char *host, int port) {
    int fd = tcp_connect(host, port), ok = 0;
    if (fd < 0) return 0;
    set_timeout(fd, 5);
    SSL *ssl = SSL_new(tls_client_ctx());
    BIO *in = BIO_new(BIO_s_mem()), *out = BIO_new(BIO_s_mem());
    SSL_set_bio(ssl, in, out);
    SSL_set_connect_state(ssl);
    int sent_ping = 0;
    char pong[16];
    int got = 0;
    for (int round = 0; round < 100 && got < 7; round++) {
        int rc = SSL_do_handshake(ssl);
        if (rc == 1 && !sent_ping) {
            SSL_write(ssl, "PING\r\n", 6); /* right behind the Finished */
            sent_ping = 1;
        }
        char c;
        while (BIO_read(out, &c, 1) == 1) {
            if (write(fd, &c, 1) != 1) goto done;
            struct timespec ts = {.tv_nsec = 100000};
            nanosleep(&ts, NULL);
        }
        int n = sent_ping ? SSL_read(ssl, pong + got, (int)sizeof(pong) - got) : 0;
        if (n > 0) {
            got += n;
            continue;
        }
        char buf[4096];
        n = (int)read(fd, buf, sizeof(buf));
        if (n <= 0) break;
        BIO_write(in, buf, n);
    }
    ok = got == 7 && !memcmp(pong, "+PONG\r\n", 7);
done:
    SSL_free(ssl);
    close(fd);
    return ok;
}
#endif

static void tls_only_tests(const char *host, int port, int *pass, int *fail) {
#ifdef USE_TLS
    /* As many as there could be workers: each would block one, if a
     * handshake could. */
    int idle[16], ok = 1;
    for (int i = 0; i < 16; i++) idle[i] = tcp_connect(host, port);
    for (int i = 0; i < 16; i++) {
        int fd = io_conn(host, port);
        ok = ok && ping_ok(fd);
        if (fd >= 0) close(fd);
    }
    CHECK(ok, "TLS: clients that never start the handshake hold up nobody", pass, fail);
    for (int i = 0; i < 16; i++)
        if (idle[i] >= 0) close(idle[i]);

    int fd = tcp_connect(host, port);
    char buf[256];
    int closed = 0;
    if (fd >= 0) {
        set_timeout(fd, 5);
        if (write(fd, "*1\r\n$4\r\nPING\r\n", 14) == 14) {
            int pong = 0;
            ssize_t n;
            while ((n = read(fd, buf, sizeof(buf))) > 0) pong |= buf[0] == '+';
            /* EOF, or a reset as the proxy left some of it unread; not the
             * timeout's EAGAIN. */
            closed = !pong && (n == 0 || errno == ECONNRESET);
        }
        close(fd);
    }
    int fd2 = io_conn(host, port);
    CHECK(closed && ping_ok(fd2), "TLS: a plaintext client is disconnected, unanswered", pass, fail);
    if (fd2 >= 0) close(fd2);

    CHECK(slow_handshake(host, port), "TLS: handshake arriving byte by byte, first command right behind it", pass,
          fail);

    /* tls-auth-clients yes, the default */
    CHECK(tls_client_served(host, port, TLS_NO_CERT) == 0, "TLS: a client without a certificate is turned away", pass,
          fail);
    CHECK(tls_client_served(host, port, TLS_STRANGER_CERT) == 0,
          "TLS: a client with a certificate from an unknown CA is turned away", pass, fail);
#else
    (void)host, (void)port, (void)pass, (void)fail;
#endif
}

void run_client_io_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== Client I/O Tests ===\n");
    int fd = io_conn(host, port);
    CHECK(fd >= 0 && one_write_pipeline(fd), "one write: 100 commands, most run one at a time", pass, fail);
    if (fd >= 0) close(fd);
    fd = io_conn(host, port);
    CHECK(fd >= 0 && big_then_ping(fd, "SET"), "one write: 20KB SET (streamed), PING", pass, fail);
    if (fd >= 0) close(fd);
    fd = io_conn(host, port);
    CHECK(fd >= 0 && big_then_ping(fd, "MSET"), "one write: 20KB MSET (buffered), PING", pass, fail);
    if (fd >= 0) close(fd);
    fd = io_conn(host, port);
    CHECK(fd >= 0 && big_value(fd, 20 << 20) && ping_ok(fd), "20MB value: SET, GET", pass, fail);
    if (fd >= 0) close(fd);
    fd = io_conn(host, port);
    CHECK(fd >= 0 && slow_reader_values(fd) && ping_ok(fd), "24MB of replies to a client slow to read", pass, fail);
    if (fd >= 0) close(fd);
    fd = io_conn(host, port);
    CHECK(fd >= 0 && slow_reader_errors(fd) && ping_ok(fd), "300000 error replies to a client slow to read", pass,
          fail);
    if (fd >= 0) {
        resp_send(fd, 4, "DEL", "tc:io:big", "tc:io:pl", "tc:io:list");
        next_is(fd, ":2");
        close(fd);
    }
    if (tls_client_wanted(host, port))
        tls_only_tests(host, port, pass, fail);
    else
        printf("  [SKIP] TLS handshake tests (needs --tls-ca=<file> and a proxy built with BUILD_TLS=yes)\n");
}
