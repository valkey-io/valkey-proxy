#include "test_common.h"
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/time.h>
#include <time.h>

/* Keyless commands whose last bytes arrive late, or never: the proxy must
 * wait for the whole command, and never act on the declared length alone. */

#define BIG_SCRIPT 40000

static int split_conn(const char *host, int port) {
    int fd = proxy_connect(host, port);
    if (fd < 0) return -1;
    struct timeval timeout = {.tv_sec = 3};
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    return fd;
}

static int send_all(int fd, const char *buf, int len) {
    int sent = 0;
    while (sent < len) {
        int n = (int)write(fd, buf + sent, (size_t)(len - sent));
        if (n <= 0) return -1;
        sent += n;
    }
    return 0;
}

/* Sends wire with a pause before byte `at` (at == len: no pause). */
static int send_split(int fd, const char *wire, int len, int at) {
    if (send_all(fd, wire, at) < 0) return -1;
    if (at == len) return 0;
    struct timespec delay = {.tv_nsec = 20000000};
    nanosleep(&delay, NULL);
    return send_all(fd, wire + at, len - at);
}

static int build_wire(char *out, int cap, const char **args) {
    int argc = 0;
    while (args[argc]) argc++;
    int n = snprintf(out, (size_t)cap, "*%d\r\n", argc);
    for (int i = 0; i < argc; i++)
        n += snprintf(out + n, (size_t)(cap - n), "$%zu\r\n%s\r\n", strlen(args[i]), args[i]);
    return n;
}

/* Runs the command split at `at`, keeps its reply's first line, and checks
 * a PING behind it gets the very next reply. */
static int split_run(const char *host, int port, const char *wire, int len, int at, char *first, int firstsz) {
    static char raw[262144];
    int fd = split_conn(host, port);
    if (fd < 0) return 0;
    char pong[64] = "";
    int ok = send_split(fd, wire, len, at) == 0 && resp_send(fd, 1, "PING") == 0;
    int n = ok ? read_raw_reply(fd, raw, (int)sizeof(raw)) : 0;
    ok = n > 0 && resp_next_str(fd, pong, sizeof(pong)) && !strcmp(pong, "+PONG");
    close(fd);
    int i = 0;
    for (; i < n && i < firstsz - 1 && raw[i] != '\r'; i++) first[i] = raw[i];
    first[i] = '\0';
    return ok;
}

static int proxy_alive(const char *host, int port) {
    char r[64] = "";
    int fd = split_conn(host, port);
    if (fd < 0) return 0;
    int ok = resp_send(fd, 1, "PING") == 0 && resp_next_str(fd, r, sizeof(r)) && !strcmp(r, "+PONG");
    close(fd);
    return ok;
}

void run_split_cmd_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== Split Command Tests ===\n");
    void (*old_sigpipe)(int) = signal(SIGPIPE, SIG_IGN);
    static char wire[BIG_SCRIPT + 256];
    char whole[256], split[256], label[128];

    static const char *cmds[][8] = {
        {"SCAN", "0", "MATCH", "tc:split:none*", "COUNT", "1000", NULL},
        {"SLOWLOG", "GET", "10", NULL},
        {"COMMANDLOG", "GET", "0", "slow", NULL},
        {"COMMAND", "INFO", "get", NULL},
        {"COMMAND", "GETKEYS", "SET", "k", "value", NULL},
        {"COMMAND", "NOSUCH", "xxxxxx", NULL},
        {"SCRIPT", "LOAD", "return 12345", NULL},
        {"SCRIPT", "EXISTS", "6b5b72ab6f42e7f9939d3f27ef5f6fb6785a14f6", "xxxxxx", NULL},
        {"SCRIPT", "NOSUCH", "xxxxxx", NULL},
        {"FUNCTION", "DELETE", "tc_split_nolib", NULL},
        {"FUNCTION", "LIST", "LIBRARYNAME", "tc_split_nolib", NULL},
        {"LOLWUT", "VERSION", "5", NULL},
        {"MODULE", "NOSUCH", "xxxxxx", NULL},
        {"MEMORY", "NOSUCH", "xxxxxx", NULL},
        {"ACL", "NOSUCH", "xxxxxx", NULL},
        {"WAIT", "0", "100", NULL},
    };
    for (size_t c = 0; c < sizeof(cmds) / sizeof(cmds[0]); c++) {
        int len = build_wire(wire, sizeof(wire), cmds[c]);
        int ok = split_run(host, port, wire, len, len, whole, sizeof(whole)) &&
                 split_run(host, port, wire, len, len - 4, split, sizeof(split)) && !strcmp(whole, split);
        snprintf(label, sizeof(label), "%s %s: last 4 bytes late, same reply, stays aligned", cmds[c][0], cmds[c][1]);
        CHECK(ok, label, pass, fail);
    }

    int len = build_wire(wire, sizeof(wire), cmds[0]), ok = 1;
    for (int at = 1; at < len && ok; at++)
        ok = split_run(host, port, wire, len, at, split, sizeof(split)) && !strcmp(split, "*2");
    CHECK(ok, "SCAN split at every byte", pass, fail);

    /* Bigger than the proxy's 16KB header buffer. */
    static char script[BIG_SCRIPT + 1];
    memset(script, ' ', BIG_SCRIPT);
    memcpy(script, "return 1 --", 11);
    const char *load[] = {"SCRIPT", "LOAD", script, NULL};
    len = build_wire(wire, sizeof(wire), load);
    ok = split_run(host, port, wire, len, len, whole, sizeof(whole));
    CHECK(ok && !strcmp(whole, "$40"), "SCRIPT LOAD of a 40KB script", pass, fail);
    ok = split_run(host, port, wire, len, 20000, split, sizeof(split));
    CHECK(ok && !strcmp(split, "$40"), "SCRIPT LOAD of a 40KB script, in pieces", pass, fail);

    /* A keyless command too big for hbuf is refused, its body skipped. */
    const char *scan[] = {"SCAN", "0", "MATCH", script, NULL};
    len = build_wire(wire, sizeof(wire), scan);
    ok = split_run(host, port, wire, len, 100, split, sizeof(split));
    CHECK(ok && !strcmp(split, "-ERR command too large"), "SCAN with a 40KB pattern: rejected, stays aligned", pass,
          fail);

    /* Declared lengths that never arrive. The proxy used to copy that much
     * out of a 16KB buffer. */
    static const char *huge[] = {
        "*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nMATCH\r\n$100000000\r\nabc",
        "*3\r\n$7\r\nSLOWLOG\r\n$3\r\nGET\r\n$100000000\r\n1",
        "*3\r\n$7\r\nCOMMAND\r\n$4\r\nINFO\r\n$100000000\r\nget",
        "*3\r\n$6\r\nSCRIPT\r\n$4\r\nLOAD\r\n$100000000\r\nreturn",
        /* These add up to more than an int holds. */
        "*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nMATCH\r\n$2147483647\r\nabc",
        "*2\r\n$3\r\nGET\r\n$2147483647\r\nabc",
    };
    for (size_t i = 0; i < sizeof(huge) / sizeof(huge[0]); i++) {
        char r[256] = "";
        int fd = split_conn(host, port);
        ok = fd >= 0 && send_all(fd, huge[i], (int)strlen(huge[i])) == 0 && resp_next_str(fd, r, sizeof(r)) &&
             r[0] == '-';
        if (fd >= 0) close(fd);
        snprintf(label, sizeof(label), "huge declared argument #%zu: error, proxy survives", i + 1);
        CHECK(ok && proxy_alive(host, port), label, pass, fail);
    }

    signal(SIGPIPE, old_sigpipe);
}
