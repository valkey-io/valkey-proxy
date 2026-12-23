#include "test_common.h"
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <sys/time.h>
#include <time.h>

static int send_bytes(int fd, const char *buf, int len) {
    int sent = 0;
    while (sent < len) {
        int n = (int)write(fd, buf + sent, (size_t)(len - sent));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        sent += n;
    }
    return 0;
}

static int send_split_cmd(int fd, int argc, const char **args) {
    char wire[512];
    int used = snprintf(wire, sizeof(wire), "*%d\r\n", argc);
    for (int i = 0; i < argc; i++) {
        int n = snprintf(wire + used, sizeof(wire) - (size_t)used, "$%zu\r\n%s\r\n", strlen(args[i]), args[i]);
        if (n < 0 || n >= (int)sizeof(wire) - used) return -1;
        used += n;
    }
    if (used <= 3 || send_bytes(fd, wire, used - 3) < 0) return -1;
    struct timespec delay = {.tv_nsec = 50000000};
    nanosleep(&delay, NULL);
    return send_bytes(fd, wire + used - 3, 3);
}

static int make_mset(char *buf, int cap, const char *key, int value_len) {
    int head = snprintf(buf, (size_t)cap, "*3\r\n$4\r\nMSET\r\n$%zu\r\n%s\r\n$%d\r\n", strlen(key), key, value_len);
    if (head < 0 || head + value_len + 2 > cap) return -1;
    memset(buf + head, 'a', (size_t)value_len);
    buf[head + value_len] = '\r';
    buf[head + value_len + 1] = '\n';
    return head + value_len + 2;
}

static int test_conn(const char *host, int port) {
    int fd = proxy_connect(host, port);
    if (fd < 0) return -1;
    struct timeval timeout = {.tv_sec = 3};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    return fd;
}

static int reply_is(int fd, const char *want) {
    char reply[256];
    return resp_next_str(fd, reply, sizeof(reply)) && strcmp(reply, want) == 0;
}

static int no_reply_ready(int fd) {
    /* A read that times out, not poll(): a TLS connection turns readable for
     * records without data too (session tickets). */
    struct timeval brief = {.tv_usec = 100000}, timeout = {.tv_sec = 3};
    char c;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &brief, sizeof(brief));
    int none = read(fd, &c, 1) < 0 && errno == EAGAIN;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    return none;
}

/* Uses the PROXY CONFIG admin connection already prepared by the suite.
 * The limit is restored before the caller continues its other tests. */
void run_multikey_payload_tests(int admin_fd, const char *host, int port, int *pass, int *fail) {
    printf("\n=== Buffered Payload Limit Tests ===\n");
    int original = proxy_config_get_int(admin_fd, "max-multikey-payload");
    CHECK(original > 0, "read original max-multikey-payload", pass, fail);
    if (original <= 0) return;

    char reply[256], original_text[32];
    proxy_cmd(admin_fd, reply, sizeof(reply), 5, "PROXY", "CONFIG", "SET", "max-multikey-payload", "5000");
    CHECK(strcmp(reply, "+OK") == 0, "set max-multikey-payload to 5000", pass, fail);
    if (strcmp(reply, "+OK") != 0) return;
    void (*old_sigpipe)(int) = signal(SIGPIPE, SIG_IGN);

    char wire[20000];
    int fd, len;

    /* The 4,542-byte command used to fail when 4,156-byte capacity doubled
     * to 8,312, even though its actual length stays below 5,000. */
    len = make_mset(wire, sizeof(wire), "vp-audit-key", 4500);
    fd = test_conn(host, port);
    if (fd >= 0 && len > 4160) {
        int sent = send_bytes(fd, wire, 60) == 0 && send_bytes(fd, wire + 60, 4100) == 0;
        CHECK(sent && no_reply_ready(fd), "incomplete command below limit: no early rejection", pass, fail);
        CHECK(sent && send_bytes(fd, wire + 4160, len - 4160) == 0 && reply_is(fd, "+OK"),
              "fragmented command below limit: accepted", pass, fail);
    } else {
        CHECK(0, "fragmented command setup", pass, fail);
    }
    if (fd >= 0) close(fd);

    fd = test_conn(host, port);
    char value[4501];
    CHECK(fd >= 0 && resp_send(fd, 2, "GET", "vp-audit-key") == 0 &&
              resp_next_binary(fd, value, sizeof(value)) == 4500 && value[0] == 'a' && value[4499] == 'a',
          "fragmented command below limit: stored full value", pass, fail);
    if (fd >= 0) close(fd);

    int boundary = -1;
    for (int value_len = 4900; value_len < 5000; value_len++) {
        if (make_mset(wire, sizeof(wire), "vp-audit-boundary", value_len) == 5000) {
            boundary = 5000;
            break;
        }
    }
    fd = test_conn(host, port);
    CHECK(boundary == 5000 && fd >= 0 && send_bytes(fd, wire, boundary) == 0 && reply_is(fd, "+OK"),
          "command exactly at limit: accepted", pass, fail);
    if (fd >= 0) close(fd);

    len = make_mset(wire, sizeof(wire), "vp-audit-too-large", 5100);
    fd = test_conn(host, port);
    if (fd >= 0 && len > 60) {
        int sent = send_bytes(fd, wire, len) == 0 && resp_send(fd, 1, "PING") == 0;
        CHECK(sent && reply_is(fd, "-ERR command too large") && reply_is(fd, "+PONG"),
              "whole oversized command: rejected; next command aligned", pass, fail);
    } else {
        CHECK(0, "whole oversized command setup", pass, fail);
    }
    if (fd >= 0) close(fd);

    fd = test_conn(host, port);
    if (fd >= 0 && len > 60) {
        int sent = send_bytes(fd, wire, 60) == 0;
        CHECK(sent && reply_is(fd, "-ERR command too large"), "oversized header: rejected before body", pass, fail);
        CHECK(sent && send_bytes(fd, wire + 60, len - 60) == 0 && resp_send(fd, 1, "PING") == 0 &&
                  reply_is(fd, "+PONG"),
              "oversized body discarded; following PING survives", pass, fail);
    } else {
        CHECK(0, "fragmented oversized command setup", pass, fail);
    }
    if (fd >= 0) close(fd);

    len = make_mset(wire, sizeof(wire), "vp-audit-huge", 17000);
    fd = test_conn(host, port);
    CHECK(fd >= 0 && len > 16384 && send_bytes(fd, wire, len) == 0 && reply_is(fd, "-ERR command too large") &&
              resp_send(fd, 1, "PING") == 0 && reply_is(fd, "+PONG"),
          "oversized command beyond header buffer: following PING survives", pass, fail);
    if (fd >= 0) close(fd);

    len = make_mset(wire, sizeof(wire), "vp-audit-too-large", 5100);
    for (int split = 0; split < 2; split++) {
        fd = test_conn(host, port);
        if (fd < 0) {
            CHECK(0, "MULTI oversized command setup", pass, fail);
            continue;
        }
        const char *first = "{tc:payload}first", *last = "{tc:payload}last";
        char deleted[256];
        int ok = resp_send(fd, 3, "DEL", first, last) == 0 && resp_next_str(fd, deleted, sizeof(deleted)) &&
                 deleted[0] == ':' && resp_send(fd, 1, "MULTI") == 0 && reply_is(fd, "+OK") &&
                 resp_send(fd, 2, "GET", first) == 0 && reply_is(fd, "+QUEUED") &&
                 resp_send(fd, 3, "SET", first, "before") == 0 && reply_is(fd, "+QUEUED");
        if (ok) {
            ok = send_bytes(fd, wire, split ? 60 : len) == 0 && reply_is(fd, "-ERR command too large");
            if (split && ok) ok = send_bytes(fd, wire + 60, len - 60) == 0;
        }
        if (ok) {
            ok = resp_send(fd, 2, "GET", first) == 0 && reply_is(fd, "+QUEUED") &&
                 resp_send(fd, 3, "SET", last, "after") == 0 && reply_is(fd, "+QUEUED") &&
                 resp_send(fd, 1, "EXEC") == 0 &&
                 reply_is(fd, "-EXECABORT Transaction discarded because of previous errors.") &&
                 resp_send(fd, 2, "GET", first) == 0 && reply_is(fd, "(nil)") && resp_send(fd, 2, "GET", last) == 0 &&
                 reply_is(fd, "(nil)");
        }
        CHECK(ok,
              split ? "fragmented oversized command aborts entire MULTI"
                    : "whole oversized command aborts entire MULTI",
              pass, fail);
        close(fd);
    }

    fd = test_conn(host, port);
    if (fd >= 0) {
        const char *first = "{tc:payload}first", *last = "{tc:payload}last";
        char deleted[256];
        int ok = resp_send(fd, 3, "DEL", first, last) == 0 && resp_next_str(fd, deleted, sizeof(deleted)) &&
                 deleted[0] == ':' && resp_send(fd, 1, "MULTI") == 0 && resp_send(fd, 2, "GET", first) == 0 &&
                 resp_send(fd, 3, "SET", first, "before") == 0 && send_bytes(fd, wire, len) == 0 &&
                 resp_send(fd, 2, "GET", first) == 0 && resp_send(fd, 3, "SET", last, "after") == 0 &&
                 resp_send(fd, 1, "EXEC") == 0;
        ok = ok && reply_is(fd, "+OK") && reply_is(fd, "+QUEUED") && reply_is(fd, "+QUEUED") &&
             reply_is(fd, "-ERR command too large") && reply_is(fd, "+QUEUED") && reply_is(fd, "+QUEUED") &&
             reply_is(fd, "-EXECABORT Transaction discarded because of previous errors.") &&
             resp_send(fd, 2, "GET", first) == 0 && reply_is(fd, "(nil)") && resp_send(fd, 2, "GET", last) == 0 &&
             reply_is(fd, "(nil)");
        CHECK(ok, "pipelined MULTI: no writes before or after oversized command", pass, fail);
        close(fd);
    } else {
        CHECK(0, "pipelined MULTI setup", pass, fail);
    }

    char long_arg[5101];
    memset(long_arg, 'w', 5100);
    long_arg[5100] = '\0';
    const char *watch_args[] = {"WATCH", long_arg};
    int watch_lens[] = {5, 5100};
    fd = test_conn(host, port);
    CHECK(fd >= 0 && resp_send_raw(fd, 2, watch_args, watch_lens) == 0 && reply_is(fd, "-ERR command too large") &&
              resp_send(fd, 1, "PING") == 0 && reply_is(fd, "+PONG"),
          "oversized WATCH rejected; connection remains aligned", pass, fail);
    if (fd >= 0) close(fd);

    const char *pubsub_args[] = {"PUBSUB", "NUMSUB", long_arg};
    int pubsub_lens[] = {6, 6, 5100};
    fd = test_conn(host, port);
    if (fd >= 0) {
        char subscribed[256];
        int ok = resp_send(fd, 2, "SUBSCRIBE", "vp-audit-channel") == 0 && resp_skip_reply(fd) == 0 &&
                 resp_send_raw(fd, 3, pubsub_args, pubsub_lens) == 0 &&
                 resp_next_str(fd, subscribed, sizeof(subscribed)) && strstr(subscribed, "Can't execute 'pubsub");
        CHECK(ok, "RESP2 subscriber keeps PUBSUB-specific error", pass, fail);
        close(fd);
    } else {
        CHECK(0, "RESP2 subscriber setup", pass, fail);
    }

    const char *auth_args[] = {"AUTH", "default", "wrong"};
    const char *blpop_args[] = {"BLPOP", "vp-audit-absent", "1"};
    const char *numsub_args[] = {"PUBSUB", "NUMSUB", "vp-audit-channel"};
    const char **other_args[] = {auth_args, blpop_args, numsub_args};
    const char *other_reply[] = {"+OK", "*-1", "*2"};
    const char *other_label[] = {"fragmented AUTH still works", "fragmented BLPOP still works",
                                 "fragmented PUBSUB still works"};
    for (int i = 0; i < 3; i++) {
        fd = test_conn(host, port);
        CHECK(fd >= 0 && send_split_cmd(fd, 3, other_args[i]) == 0 && reply_is(fd, other_reply[i]), other_label[i],
              pass, fail);
        if (fd >= 0) close(fd);
    }

    snprintf(original_text, sizeof(original_text), "%d", original);
    proxy_cmd(admin_fd, reply, sizeof(reply), 5, "PROXY", "CONFIG", "SET", "max-multikey-payload", original_text);
    CHECK(strcmp(reply, "+OK") == 0 && proxy_config_get_int(admin_fd, "max-multikey-payload") == original,
          "restore max-multikey-payload", pass, fail);
    signal(SIGPIPE, old_sigpipe);
}
