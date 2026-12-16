#include "test_common.h"
#include <sys/time.h>

/*
 * RESP3 support integration tests.
 *
 * Covers the whole feature added on top of main:
 *   - HELLO negotiation (bare / "2" / bad protover / SETNAME / AUTH, incl.
 *     its all-or-nothing semantics / the real "3" probe that flips the
 *     process-wide backend upgrade)
 *   - once RESP3 is active, a RESP3 client gets untouched native replies
 *     (map / set / double / null / nested WITHSCORES pairs / XREAD's map)
 *   - a RESP2 client -- even one that connects *after* some other client
 *     already triggered RESP3, and never itself said "HELLO 3" -- must see
 *     byte-for-byte the same RESP2 shapes it always did (this is the
 *     headline correctness requirement: RESP3 elsewhere in the process must
 *     never leak into an RESP2 client's replies)
 *   - the handful of commands whose RESP3 reply restructures nesting depth
 *     with no distinguishing type marker at all (WITHSCORES/WITHVALUES
 *     family, XREAD/XREADGROUP, GEOPOS's per-slot nil) -- the generic
 *     marker-level downgrade can't fix these on its own, see
 *     cmd_resp3_pair_transform()/cmd_resp2_nil_array_depth() in src/cmd.c
 *   - pub/sub push-type ('>') vs plain array ('*') delivery to a RESP3 vs
 *     RESP2 subscriber
 *
 * IMPORTANT ORDERING NOTE: g_backend_resp3_active (src/valkey-proxy.c) is a
 * process-wide, sticky flag -- once *any* client's "HELLO 3" successfully
 * probes the backend, every connection in the whole proxy process is
 * eligible to lazily upgrade from then on, for the rest of that process's
 * life. This test suite is the one that actually triggers that probe (see
 * "REAL HELLO 3 PROBE" below), so run-test.c runs it *last* among the
 * default suites -- every other suite gets to run under pure, never-
 * triggered RESP2 first. Within this file itself, the "before" checks all
 * happen on a connection opened before the probe.
 */

/* ── a RESP3 subscriber runs any command, as on Valkey ───────────────────
 * Only (P)(UN)SUBSCRIBE and PING go to its subscription connection; every
 * other command is routed like any client's (single-key by slot, multi-key
 * split, fan-out aggregated, answered locally), with replies in command
 * order and pushed messages kept whole between them. */

/* One key per hash tag: slots 15495 / 3300 / 7365, i.e. one per primary
 * of a three-primary cluster, so most can't be on the first one. */
static const char *ANY_KEYS[] = {"tc:resp3:any:{a}", "tc:resp3:any:{b}", "tc:resp3:any:{c}"};
#define ANY_NKEYS 3
#define ANY_CHAN "tc:resp3:any"

/* So a missing reply fails the check instead of hanging the suite. */
static void any_set_timeout(int fd) {
    struct timeval tv = {5, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
}

static int any_write(int fd, const char *s) {
    return fd >= 0 && write(fd, s, strlen(s)) == (ssize_t)strlen(s);
}

/* A RESP3 connection subscribed to ANY_CHAN, or -1. */
static int any_subscriber(const char *host, int port) {
    char raw[4096];
    int fd = proxy_connect(host, port);
    if (fd < 0) return -1;
    any_set_timeout(fd);
    int n = resp_send_raw_reply(fd, raw, sizeof(raw), 2, "HELLO", "3");
    if (n <= 0 || raw[0] != '%') goto bad;
    n = resp_send_raw_reply(fd, raw, sizeof(raw), 2, "SUBSCRIBE", ANY_CHAN);
    if (n <= 0 || raw[0] != '>' || !strstr(raw, "subscribe")) goto bad;
    return fd;
bad:
    close(fd);
    return -1;
}

static void any_publish(const char *host, int port, const char *chan, const char *msg) {
    char r[256];
    int fd = proxy_connect(host, port);
    if (fd < 0) return;
    any_set_timeout(fd);
    proxy_cmd(fd, r, sizeof(r), 3, "PUBLISH", chan, msg);
    close(fd);
}

static void run_resp3_subscriber_any_cmd_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n--- RESP3 subscriber: any command ---\n");
    char raw[65536];
    char r[1024];
    int n;

    int s = any_subscriber(host, port);
    CHECK(s >= 0, "RESP3 subscriber: HELLO 3 + SUBSCRIBE", pass, fail);
    if (s < 0) return;

    /* ── single-key commands go to the key's node, not the subscription
     * connection's: no -MOVED whichever node owns the key ── */
    int ok = 1;
    for (int i = 0; i < ANY_NKEYS; i++) {
        n = resp_send_raw_reply(s, raw, sizeof(raw), 3, "SET", ANY_KEYS[i], ANY_KEYS[i]);
        ok = ok && n > 0 && !strcmp(raw, "+OK\r\n");
    }
    CHECK(ok, "RESP3 subscriber: SET on keys of every primary: +OK", pass, fail);
    ok = 1;
    for (int i = 0; i < ANY_NKEYS; i++) {
        char want[128];
        snprintf(want, sizeof(want), "$%zu\r\n%s\r\n", strlen(ANY_KEYS[i]), ANY_KEYS[i]);
        n = resp_send_raw_reply(s, raw, sizeof(raw), 2, "GET", ANY_KEYS[i]);
        ok = ok && n > 0 && !strcmp(raw, want);
    }
    CHECK(ok, "RESP3 subscriber: GET on keys of every primary: the value, no -MOVED", pass, fail);

    /* ── multi-key commands are split across nodes again ── */
    n = resp_send_raw_reply(s, raw, sizeof(raw), 7, "MSET", ANY_KEYS[0], "m0", ANY_KEYS[1], "m1", ANY_KEYS[2], "m2");
    CHECK(n > 0 && !strcmp(raw, "+OK\r\n"), "RESP3 subscriber: cross-node MSET: +OK", pass, fail);
    n = resp_send_raw_reply(s, raw, sizeof(raw), 4, "MGET", ANY_KEYS[0], ANY_KEYS[1], ANY_KEYS[2]);
    CHECK(n > 0 && !strcmp(raw, "*3\r\n$2\r\nm0\r\n$2\r\nm1\r\n$2\r\nm2\r\n"),
          "RESP3 subscriber: cross-node MGET: every value, in order", pass, fail);
    n = resp_send_raw_reply(s, raw, sizeof(raw), 4, "EXISTS", ANY_KEYS[0], ANY_KEYS[1], ANY_KEYS[2]);
    CHECK(n > 0 && !strcmp(raw, ":3\r\n"), "RESP3 subscriber: cross-node EXISTS: :3", pass, fail);

    /* ── fan-out commands are aggregated over every primary: the same
     * answer a client that isn't subscribed gets ── */
    {
        int plain = proxy_connect(host, port);
        any_set_timeout(plain);
        resp_send_raw_reply(plain, raw, sizeof(raw), 2, "HELLO", "3");
        char want[4096];
        n = resp_send_raw_reply(plain, want, sizeof(want), 3, "PUBSUB", "NUMSUB", ANY_CHAN);
        int got = resp_send_raw_reply(s, raw, sizeof(raw), 3, "PUBSUB", "NUMSUB", ANY_CHAN);
        CHECK(n > 0 && got == n && !memcmp(raw, want, (size_t)n),
              "RESP3 subscriber: PUBSUB NUMSUB is the aggregate a plain client gets", pass, fail);
        n = resp_send_raw_reply(plain, want, sizeof(want), 1, "DBSIZE");
        got = resp_send_raw_reply(s, raw, sizeof(raw), 1, "DBSIZE");
        CHECK(n > 0 && raw[0] == ':' && got == n && !memcmp(raw, want, (size_t)n),
              "RESP3 subscriber: DBSIZE is the cluster-wide sum", pass, fail);
        if (plain >= 0) close(plain);
    }

    /* ── local answers and errors ── */
    n = resp_send_raw_reply(s, raw, sizeof(raw), 2, "CLIENT", "INFO");
    CHECK(n > 0 && (raw[0] == '=' || raw[0] == '$') && strstr(raw, " sub=1 ") && strstr(raw, " resp=3"),
          "RESP3 subscriber: CLIENT INFO answered by the proxy (sub=1, resp=3)", pass, fail);
    n = resp_send_raw_reply(s, raw, sizeof(raw), 1, "TC-NO-SUCH-CMD");
    CHECK(n > 0 && raw[0] == '-', "RESP3 subscriber: unsupported command gets an error", pass, fail);
    n = resp_send_raw_reply(s, raw, sizeof(raw), 1, "PING");
    CHECK(n > 0 && !strcmp(raw, "+PONG\r\n"), "RESP3 subscriber: PING after the error still +PONG", pass, fail);

    /* ── a transaction ── */
    resp_send_raw_reply(s, raw, sizeof(raw), 1, "MULTI");
    resp_send_raw_reply(s, raw, sizeof(raw), 3, "SET", ANY_KEYS[1], "tx");
    resp_send_raw_reply(s, raw, sizeof(raw), 2, "GET", ANY_KEYS[1]);
    n = resp_send_raw_reply(s, raw, sizeof(raw), 1, "EXEC");
    CHECK(n > 0 && !strcmp(raw, "*2\r\n+OK\r\n$2\r\ntx\r\n"), "RESP3 subscriber: MULTI / SET / GET / EXEC", pass, fail);

    /* ── a message pushed while another command is in flight arrives whole,
     * and that command's reply still follows: BLPOP blocks, a message is
     * published, then the list is pushed to ── */
    {
        char list[64];
        snprintf(list, sizeof(list), "%s:list", ANY_KEYS[2]);
        proxy_cmd(s, r, sizeof(r), 2, "DEL", list);
        const char *args[] = {"BLPOP", list, "5"};
        int lens[] = {5, (int)strlen(list), 1};
        ok = resp_send_raw(s, 3, args, lens) == 0;
        usleep(200 * 1000); /* BLPOP is blocked by now */
        any_publish(host, port, ANY_CHAN, "during-blpop");
        usleep(100 * 1000);
        int other = proxy_connect(host, port);
        any_set_timeout(other);
        proxy_cmd(other, r, sizeof(r), 3, "LPUSH", list, "popped");
        n = ok ? read_raw_reply(s, raw, sizeof(raw)) : -1;
        CHECK(n > 0 && raw[0] == '>' && strstr(raw, "$7\r\nmessage\r\n") && strstr(raw, "during-blpop"),
              "RESP3 subscriber: message published during BLPOP is pushed whole", pass, fail);
        n = ok ? read_raw_reply(s, raw, sizeof(raw)) : -1;
        char want[160];
        snprintf(want, sizeof(want), "*2\r\n$%zu\r\n%s\r\n$6\r\npopped\r\n", strlen(list), list);
        CHECK(n > 0 && !strcmp(raw, want), "RESP3 subscriber: then BLPOP's own reply", pass, fail);
        proxy_cmd(other, r, sizeof(r), 2, "DEL", list);
        if (other >= 0) close(other);
    }

    /* ── pipelined: subscription-path and routed commands interleaved,
     * every reply in command order ── */
    {
        char p[1024];
        int len = snprintf(p, sizeof(p),
                           "*1\r\n$4\r\nPING\r\n"
                           "*2\r\n$3\r\nGET\r\n$%zu\r\n%s\r\n"
                           "*2\r\n$9\r\nSUBSCRIBE\r\n$15\r\ntc:resp3:any:p2\r\n"
                           "*2\r\n$3\r\nGET\r\n$%zu\r\n%s\r\n"
                           "*2\r\n$11\r\nUNSUBSCRIBE\r\n$15\r\ntc:resp3:any:p2\r\n"
                           "*3\r\n$4\r\nMGET\r\n$%zu\r\n%s\r\n$%zu\r\n%s\r\n"
                           "*2\r\n$4\r\nPING\r\n$4\r\nlast\r\n",
                           strlen(ANY_KEYS[1]), ANY_KEYS[1], strlen(ANY_KEYS[2]), ANY_KEYS[2], strlen(ANY_KEYS[0]),
                           ANY_KEYS[0], strlen(ANY_KEYS[2]), ANY_KEYS[2]);
        ok = len > 0 && len < (int)sizeof(p) && any_write(s, p);
        const char *want[] = {"+PONG\r\n",
                              "$2\r\ntx\r\n",
                              ">3\r\n$9\r\nsubscribe\r\n$15\r\ntc:resp3:any:p2\r\n:2\r\n",
                              "$2\r\nm2\r\n",
                              ">3\r\n$11\r\nunsubscribe\r\n$15\r\ntc:resp3:any:p2\r\n:1\r\n",
                              "*2\r\n$2\r\nm0\r\n$2\r\nm2\r\n",
                              "$4\r\nlast\r\n"};
        int in_order = ok;
        for (int i = 0; i < 7 && in_order; i++) {
            n = read_raw_reply(s, raw, sizeof(raw));
            if (n <= 0 || strcmp(raw, want[i])) {
                printf("    reply %d: got %.80s\n", i, n > 0 ? raw : "(none)");
                in_order = 0;
            }
        }
        CHECK(in_order, "RESP3 subscriber: pipelined PING/GET/SUBSCRIBE/GET/UNSUBSCRIBE/MGET/PING in order", pass,
              fail);
    }

    /* ── still subscribed after all that ── */
    any_publish(host, port, ANY_CHAN, "after-all");
    n = read_raw_reply(s, raw, sizeof(raw));
    CHECK(n > 0 && raw[0] == '>' && strstr(raw, "after-all"), "RESP3 subscriber: still receives messages afterwards",
          pass, fail);

    /* ── many messages while routed commands run: every one arrives, and
     * every reply is the right one ── */
    {
        const int NMSG = 200;
        int pub = proxy_connect(host, port);
        any_set_timeout(pub);
        char p[256];
        int plen = snprintf(p, sizeof(p), "*3\r\n$7\r\nPUBLISH\r\n$%zu\r\n%s\r\n$5\r\nburst\r\n", strlen(ANY_CHAN),
                            ANY_CHAN);
        int okw = 1;
        for (int i = 0; i < NMSG && okw; i++) okw = write(pub, p, (size_t)plen) == plen;
        char g[128];
        int glen = snprintf(g, sizeof(g), "*2\r\n$3\r\nGET\r\n$%zu\r\n%s\r\n", strlen(ANY_KEYS[0]), ANY_KEYS[0]);
        for (int i = 0; i < 20 && okw; i++) okw = write(s, g, (size_t)glen) == glen;
        int msgs = 0, gets = 0, bad = 0;
        while (okw && (msgs < NMSG || gets < 20)) {
            n = read_raw_reply(s, raw, sizeof(raw));
            if (n <= 0) break;
            if (raw[0] == '>' && strstr(raw, "burst"))
                msgs++;
            else if (!strcmp(raw, "$2\r\nm0\r\n"))
                gets++;
            else
                bad++;
        }
        for (int i = 0; i < NMSG; i++) resp_skip_reply(pub);
        if (pub >= 0) close(pub);
        printf("    messages %d/%d, GET replies %d/20, other %d\n", msgs, NMSG, gets, bad);
        CHECK(okw && msgs == NMSG && gets == 20 && bad == 0,
              "RESP3 subscriber: messages and GET replies interleave whole", pass, fail);
    }

    /* ── once unsubscribed, the same connection works as before ── */
    n = resp_send_raw_reply(s, raw, sizeof(raw), 2, "UNSUBSCRIBE", ANY_CHAN);
    CHECK(n > 0 && raw[0] == '>' && strstr(raw, ":0\r\n"), "RESP3 subscriber: UNSUBSCRIBE to zero", pass, fail);
    n = resp_send_raw_reply(s, raw, sizeof(raw), 4, "DEL", ANY_KEYS[0], ANY_KEYS[1], ANY_KEYS[2]);
    CHECK(n > 0 && !strcmp(raw, ":3\r\n"), "RESP3 client after UNSUBSCRIBE: cross-node DEL :3", pass, fail);
    close(s);
}

void run_resp3_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== RESP3 Support Tests ===\n");

    char raw[65536];
    char r[1024];
    int n;

    /* ── baseline: a connection that never says HELLO behaves exactly like
     * it always did (this is the fd we also use for the "before the probe"
     * HELLO edge cases below, all of which are answered locally without
     * ever touching the backend) ──────────────────────────────────────── */
    printf("\n--- baseline (pre-RESP3) ---\n");
    int fd_before = proxy_connect(host, port);
    if (fd_before < 0) {
        printf("  [FAIL] Cannot connect to proxy at %s:%d\n", host, port);
        (*fail)++;
        return;
    }
    proxy_cmd(fd_before, r, sizeof(r), 1, "PING");
    CHECK(strcmp(r, "+PONG") == 0, "baseline PING: +PONG", pass, fail);
    proxy_cmd(fd_before, r, sizeof(r), 3, "SET", "tc:resp3:k1", "v1");
    CHECK(strcmp(r, "+OK") == 0, "baseline SET: +OK", pass, fail);

    /* ── HELLO edge cases, all answered locally, none of which should ever
     * touch a backend or flip the global flag ──────────────────────────── */
    printf("\n--- HELLO negotiation ---\n");

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 1, "HELLO");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 14, "bare HELLO: returns RESP2 *14 array", pass, fail);
    CHECK(n > 0 && strstr(raw, "proto\r\n:2\r\n") != NULL, "bare HELLO: proto field is 2", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 2, "HELLO", "2");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 14, "HELLO 2: returns RESP2 *14 array", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 2, "HELLO", "99");
    CHECK(n > 0 && raw[0] == '-' && strstr(raw, "NOPROTO") != NULL, "HELLO 99: -NOPROTO unsupported protocol version",
          pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 2, "HELLO", "abc");
    CHECK(n > 0 && strstr(raw, "Protocol version is not an integer or out of range") != NULL,
          "HELLO abc: not-an-integer error, not NOPROTO", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 2, "HELLO", "03");
    CHECK(n > 0 && strstr(raw, "not an integer") != NULL, "HELLO 03: leading zero is not an integer (matches Valkey)",
          pass, fail);

    /* HELLO ... AUTH with bad credentials: the backend's own error is
     * relayed and nothing changes -- in particular a failed "HELLO 3 AUTH"
     * must not count as a successful RESP3 probe (the real probe below
     * still has to be the "first ever"). */
    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 5, "HELLO", "2", "AUTH", "tc-nosuchuser", "badpass");
    CHECK(n > 0 && strncmp(raw, "-WRONGPASS", 10) == 0, "HELLO 2 AUTH bad credentials: backend -WRONGPASS relayed",
          pass, fail);
    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 5, "HELLO", "3", "AUTH", "tc-nosuchuser", "badpass");
    CHECK(n > 0 && strncmp(raw, "-WRONGPASS", 10) == 0, "HELLO 3 AUTH bad credentials: backend -WRONGPASS relayed",
          pass, fail);
    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 1, "HELLO");
    CHECK(n > 0 && strstr(raw, "proto\r\n:2\r\n") != NULL, "failed HELLO 3 AUTH: protocol unchanged (still RESP2)",
          pass, fail);

    /* ── HELLO ... SETNAME: name stored locally, same as CLIENT SETNAME.
     * Only protover 2 (or a HELLO rejected before the protocol switch) is
     * used here, so none of these can trigger the RESP3 probe. */
    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "2", "SETNAME", "tc-hello");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 14, "HELLO 2 SETNAME: returns RESP2 *14 array", pass, fail);
    proxy_cmd(fd_before, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc-hello") == 0, "HELLO 2 SETNAME: CLIENT GETNAME returns the name", pass, fail);

    resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "2", "setname", "tc-hello2");
    proxy_cmd(fd_before, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc-hello2") == 0, "HELLO 2 setname: option is case-insensitive", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "2", "SETNAME", "bad name");
    CHECK(n > 0 && raw[0] == '-', "HELLO 2 SETNAME with a space: rejected", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "2", "SETNAME", "bad\x01name");
    CHECK(n > 0 && raw[0] == '-', "HELLO 2 SETNAME with a control char: rejected", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 3, "CLIENT", "SETNAME", "bad\x7fname");
    CHECK(n > 0 && raw[0] == '-', "CLIENT SETNAME with DEL (0x7f): rejected", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 3, "HELLO", "2", "SETNAME");
    CHECK(n > 0 && strstr(raw, "Syntax error in HELLO option 'SETNAME'") != NULL,
          "HELLO 2 SETNAME without a name: syntax error", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 3, "HELLO", "2", "FOO");
    CHECK(n > 0 && strstr(raw, "Syntax error in HELLO option 'FOO'") != NULL, "HELLO 2 FOO: syntax error", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "99", "SETNAME", "tc-x");
    CHECK(n > 0 && strstr(raw, "NOPROTO") != NULL, "HELLO 99 SETNAME: -NOPROTO", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "abc", "SETNAME", "tc-x");
    CHECK(n > 0 && strstr(raw, "not an integer") != NULL, "HELLO abc SETNAME: not-an-integer error", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 7, "HELLO", "2", "AUTH", "tc-nosuchuser", "badpass", "SETNAME",
                            "tc-x");
    CHECK(n > 0 && strncmp(raw, "-WRONGPASS", 10) == 0, "HELLO 2 AUTH bad credentials SETNAME: -WRONGPASS", pass, fail);

    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "2", "AUTH", "tc-x");
    CHECK(n > 0 && strstr(raw, "Syntax error in HELLO option 'AUTH'") != NULL,
          "HELLO 2 AUTH with only a username: syntax error", pass, fail);

    proxy_cmd(fd_before, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc-hello2") == 0,
          "rejected HELLOs (bad name/syntax/NOPROTO/non-integer/AUTH) leave the name unchanged", pass, fail);
    proxy_cmd(fd_before, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, "default") == 0, "failed HELLO AUTH: identity still default", pass, fail);

    /* AUTH default: like the AUTH command, never checked against the
     * backend -- applied together with SETNAME on success. */
    n = resp_send_raw_reply(fd_before, raw, sizeof(raw), 7, "HELLO", "2", "AUTH", "default", "anything", "SETNAME",
                            "tc-d");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 14, "HELLO 2 AUTH default SETNAME: returns *14", pass, fail);
    proxy_cmd(fd_before, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc-d") == 0, "HELLO 2 AUTH default SETNAME: name applied", pass, fail);
    proxy_cmd(fd_before, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, "default") == 0, "HELLO 2 AUTH default: identity is default", pass, fail);

    /* The name arrives in a separate TCP segment: the proxy must wait for
     * the whole command instead of reading a half-received argument. */
    {
        const char *p1 = "*4\r\n$5\r\nHELLO\r\n$1\r\n2\r\n$7\r\nSETNAME\r\n$8\r\ntc-";
        const char *p2 = "split\r\n";
        ssize_t wr = write(fd_before, p1, strlen(p1));
        usleep(100000);
        wr = write(fd_before, p2, strlen(p2));
        (void)wr;
        n = read_raw_reply(fd_before, raw, sizeof(raw));
        CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 14, "HELLO 2 SETNAME split across writes: returns *14", pass,
              fail);
        proxy_cmd(fd_before, r, sizeof(r), 2, "CLIENT", "GETNAME");
        CHECK(strcmp(r, "tc-split") == 0, "HELLO 2 SETNAME split across writes: full name stored", pass, fail);
    }

    resp_send_raw_reply(fd_before, raw, sizeof(raw), 4, "HELLO", "2", "SETNAME", "");
    proxy_cmd(fd_before, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "") == 0, "HELLO 2 SETNAME \"\": clears the name", pass, fail);
    proxy_cmd(fd_before, r, sizeof(r), 1, "PING");
    CHECK(strcmp(r, "+PONG") == 0, "connection still usable after a rejected HELLO", pass, fail);

    /* ── the real probe: this is the one HELLO 3 in the whole test run that
     * actually asks the backend and flips g_backend_resp3_active ─────────
     * for the rest of this process's life. A fresh connection, so the
     * "before" fd above (fd_before) is untouched by it. */
    printf("\n--- REAL HELLO 3 PROBE (flips process-wide RESP3 state) ---\n");
    int fd3 = proxy_connect(host, port);
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "HELLO", "3");
    CHECK(n > 0 && raw[0] == '%' && atoi(raw + 1) == 7, "HELLO 3 (first plain HELLO 3): returns RESP3 %7 map", pass,
          fail);
    CHECK(n > 0 && strstr(raw, "proto\r\n:3\r\n") != NULL, "HELLO 3: proto field is 3", pass, fail);

    /* A second client asking for HELLO 3 *after* the flag is already active
     * doesn't need to probe again -- still answered correctly. */
    int fd3b = proxy_connect(host, port);
    n = resp_send_raw_reply(fd3b, raw, sizeof(raw), 2, "HELLO", "3");
    CHECK(n > 0 && raw[0] == '%' && atoi(raw + 1) == 7,
          "HELLO 3 (already active): still returns RESP3 %7 map, no re-probe needed", pass, fail);
    proxy_cmd(fd3b, r, sizeof(r), 1, "PING");
    CHECK(strcmp(r, "+PONG") == 0, "HELLO-3 connection: PING still works", pass, fail);

    n = resp_send_raw_reply(fd3b, raw, sizeof(raw), 4, "HELLO", "3", "SETNAME", "tc-hello3");
    CHECK(n > 0 && raw[0] == '%' && atoi(raw + 1) == 7, "HELLO 3 SETNAME: returns RESP3 %7 map", pass, fail);
    proxy_cmd(fd3b, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc-hello3") == 0, "HELLO 3 SETNAME: CLIENT GETNAME returns the name", pass, fail);
    close(fd3b);

    /* ── RESP3 native passthrough: fd3 talks RESP3 now, backend replies
     * relayed verbatim, no downgrade applied ──────────────────────────── */
    printf("\n--- RESP3 client: native passthrough ---\n");

    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "GET", "tc:resp3:nosuchkey");
    CHECK(n > 0 && strcmp(raw, "_\r\n") == 0, "RESP3 GET missing key: native null (_)", pass, fail);

    resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "HSET", "tc:resp3:hash", "f1", "v1");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "HGETALL", "tc:resp3:hash");
    CHECK(n > 0 && raw[0] == '%' && atoi(raw + 1) == 1, "RESP3 HGETALL: native map (%1)", pass, fail);
    resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "DEL", "tc:resp3:ph");
    resp_send_raw_reply(fd3, raw, sizeof(raw), 7, "PHSET", "tc:resp3:ph", "a/b", "FIELDS", "1", "f1", "v1");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 8, "PHSET", "tc:resp3:ph", "a/b", "FNX", "FIELDS", "1", "f1", "x");
    CHECK(n > 0 && strcmp(raw, "_\r\n") == 0, "RESP3 PHSET FNX not applied: native null (_)", pass, fail);
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 3, "PHGETALL", "tc:resp3:ph", "a/b");
    CHECK(n > 0 && strcmp(raw, "%1\r\n$2\r\nf1\r\n$2\r\nv1\r\n") == 0, "RESP3 PHGETALL: native map (%1)", pass, fail);
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "PHGET", "tc:resp3:ph", "a/b", "nof");
    CHECK(n > 0 && strcmp(raw, "*1\r\n_\r\n") == 0, "RESP3 PHGET missing field: native null (_)", pass, fail);

    resp_send_raw_reply(fd3, raw, sizeof(raw), 3, "SADD", "tc:resp3:set", "a");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "SMEMBERS", "tc:resp3:set");
    CHECK(n > 0 && raw[0] == '~' && atoi(raw + 1) == 1, "RESP3 SMEMBERS: native set (~1)", pass, fail);

    resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "ZADD", "tc:resp3:zset", "1", "a");
    resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "ZADD", "tc:resp3:zset", "2", "b");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 3, "ZSCORE", "tc:resp3:zset", "a");
    CHECK(n > 0 && raw[0] == ',', "RESP3 ZSCORE: native double (,)", pass, fail);

    /* INCREX BYFLOAT: both elements are native doubles in RESP3 */
    resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "DEL", "tc:resp3:increx");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "INCREX", "tc:resp3:increx", "BYFLOAT", "1.5");
    CHECK(n > 0 && strcmp(raw, "*2\r\n,1.5\r\n,1.5\r\n") == 0, "RESP3 INCREX BYFLOAT: [1.5, 1.5] as native doubles",
          pass, fail);

    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 5, "ZRANGE", "tc:resp3:zset", "0", "-1", "WITHSCORES");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 2,
          "RESP3 ZRANGE WITHSCORES: NOT flattened -- stays nested *2 [member,score]", pass, fail);
    CHECK(n > 0 && strstr(raw, "*2\r\n$1\r\na\r\n,1\r\n") != NULL,
          "RESP3 ZRANGE WITHSCORES: first pair is a nested *2 with a native double", pass, fail);

    resp_send_raw_reply(fd3, raw, sizeof(raw), 5, "XADD", "tc:resp3:stream", "*", "f1", "v1");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "XREAD", "STREAMS", "tc:resp3:stream", "0");
    CHECK(n > 0 && raw[0] == '%' && atoi(raw + 1) == 1, "RESP3 XREAD: NOT re-nested -- stays native map (%1)", pass,
          fail);

    resp_send_raw_reply(fd3, raw, sizeof(raw), 5, "GEOADD", "tc:resp3:geo", "13.36", "38.11", "Palermo");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "GEOPOS", "tc:resp3:geo", "Palermo", "NoSuchPlace");
    CHECK(n > 0 && strstr(raw, "_\r\n") != NULL, "RESP3 GEOPOS: missing member's slot is native null (_), not *-1",
          pass, fail);

    /* FUNCTION STATS is a fan-out whose per-node entries the proxy builds
     * itself (see fanout_agg_function_stats()), so it must re-encode them
     * as maps for a RESP3 client: *N of %3 {node-ip, running_script,
     * engines}, with engines and each engine's stats also maps. */
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "FUNCTION", "STATS");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) >= 1, "RESP3 FUNCTION STATS: outer array, one entry per master", pass,
          fail);
    CHECK(n > 0 && strstr(raw, "%3\r\n$7\r\nnode-ip\r\n") != NULL && strstr(raw, "*6\r\n") == NULL,
          "RESP3 FUNCTION STATS: per-node entry is a %3 map, not a flat *6", pass, fail);
    CHECK(n > 0 && strstr(raw, "running_script\r\n_\r\n") != NULL,
          "RESP3 FUNCTION STATS: idle running_script is native null (_)", pass, fail);
    CHECK(n > 0 && strstr(raw, "engines\r\n%") != NULL && strstr(raw, "$3\r\nLUA\r\n%2\r\n") != NULL,
          "RESP3 FUNCTION STATS: engines is a map, LUA stats a %2 map", pass, fail);

    /* COMMAND DOCS is filtered by the proxy (see fanout_agg_command_docs()),
     * so it must re-encode the RESP2 reply for a RESP3 client: a map of
     * name -> doc map, history/flags as sets, arguments as arrays of maps. */
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 3, "COMMAND", "DOCS", "SET");
    CHECK(n > 0 && !strncmp(raw, "%1\r\n$3\r\nset\r\n%", 14), "RESP3 COMMAND DOCS: outer map of name -> doc map", pass,
          fail);
    CHECK(n > 0 && strstr(raw, "$7\r\nhistory\r\n~") != NULL, "RESP3 COMMAND DOCS: history is a set", pass, fail);
    CHECK(n > 0 && strstr(raw, "$9\r\narguments\r\n*") != NULL &&
              strstr(raw, "%4\r\n$4\r\nname\r\n$3\r\nkey\r\n") != NULL,
          "RESP3 COMMAND DOCS: arguments is an array of maps", pass, fail);
    CHECK(n > 0 && strstr(raw, "$5\r\nflags\r\n~1\r\n+optional\r\n") != NULL && strstr(raw, "flags\r\n*") == NULL,
          "RESP3 COMMAND DOCS: argument flags is a set", pass, fail);

    /* A container command's "subcommands" is itself a map of subcommand
     * name -> doc map, re-encoded recursively (history/arguments inside
     * each subcommand get the same treatment). */
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 3, "COMMAND", "DOCS", "CLIENT");
    CHECK(n > 0 && !strncmp(raw, "%1\r\n$6\r\nclient\r\n%", 17) && strstr(raw, "$11\r\nsubcommands\r\n%") != NULL,
          "RESP3 COMMAND DOCS: subcommands is a map", pass, fail);
    CHECK(n > 0 && strstr(raw, "$11\r\nclient|kill\r\n%") != NULL, "RESP3 COMMAND DOCS: each subcommand's doc is a map",
          pass, fail);
    CHECK(n > 0 && strstr(raw, "history\r\n~") != NULL && strstr(raw, "history\r\n*") == NULL &&
              strstr(raw, "flags\r\n*") == NULL,
          "RESP3 COMMAND DOCS: subcommand history/flags are sets", pass, fail);

    /* ── the headline requirement: a brand-new RESP2 connection, opened
     * *after* the global flag flipped and that has never itself said
     * "HELLO 3", must still see exactly the pre-RESP3 byte shapes ─────── */
    printf("\n--- RESP2 client after global RESP3 activation: must be byte-identical to before ---\n");
    int fd2 = proxy_connect(host, port);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "GET", "tc:resp3:nosuchkey");
    CHECK(n > 0 && strcmp(raw, "$-1\r\n") == 0, "RESP2 GET missing key: nil bulk ($-1), not native null", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "HGETALL", "tc:resp3:hash");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 2, "RESP2 HGETALL: downgraded to flat *2 array, not a map", pass,
          fail);
    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "PHGETALL", "tc:resp3:ph", "a/b");
    CHECK(n > 0 && strcmp(raw, "*2\r\n$2\r\nf1\r\n$2\r\nv1\r\n") == 0,
          "RESP2 PHGETALL: downgraded to flat *2 array, not a map", pass, fail);
    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "PHGET", "tc:resp3:ph", "a/b", "nof");
    CHECK(n > 0 && strcmp(raw, "*1\r\n$-1\r\n") == 0, "RESP2 PHGET missing field: nil bulk ($-1)", pass, fail);
    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 8, "PHSET", "tc:resp3:ph", "a/b", "FNX", "FIELDS", "1", "f1", "x");
    CHECK(n > 0 && strcmp(raw, "$-1\r\n") == 0, "RESP2 PHSET FNX not applied: nil bulk ($-1)", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "SMEMBERS", "tc:resp3:set");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 1, "RESP2 SMEMBERS: downgraded to flat *1 array, not a set", pass,
          fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "ZSCORE", "tc:resp3:zset", "a");
    CHECK(n > 0 && strcmp(raw, "$1\r\n1\r\n") == 0, "RESP2 ZSCORE: downgraded to bulk string, not a double", pass,
          fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "INCREX", "tc:resp3:increx", "BYFLOAT", "1.5");
    CHECK(n > 0 && strcmp(raw, "*2\r\n$1\r\n3\r\n$3\r\n1.5\r\n") == 0,
          "RESP2 INCREX BYFLOAT: [3, 1.5] downgraded to bulk strings", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 5, "ZRANGE", "tc:resp3:zset", "0", "-1", "WITHSCORES");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 4,
          "RESP2 ZRANGE WITHSCORES: flattened to *4 (2 member+score pairs)", pass, fail);
    CHECK(n > 0 && strstr(raw, "*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n") != NULL,
          "RESP2 ZRANGE WITHSCORES: exact flat byte layout", pass, fail);

    resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "HSET", "tc:resp3:hrand", "f1", "v1");
    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "HRANDFIELD", "tc:resp3:hrand", "1", "WITHVALUES");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 2,
          "RESP2 HRANDFIELD WITHVALUES: flattened to *2, not nested pairs", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "XREAD", "STREAMS", "tc:resp3:stream", "0");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 1,
          "RESP2 XREAD: re-nested to *1 array-of-pairs, not a flattened map", pass, fail);
    CHECK(n > 0 && strstr(raw, "*1\r\n*2\r\n$15\r\n") != NULL,
          "RESP2 XREAD: outer element is a nested *2 [stream, entries] pair", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "GEOPOS", "tc:resp3:geo", "Palermo", "NoSuchPlace");
    CHECK(n > 0 && strstr(raw, "*2\r\n") != NULL && strstr(raw, "*-1\r\n") != NULL,
          "RESP2 GEOPOS: missing member's slot is a nil array (*-1), not nil bulk", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "BLPOP", "tc:resp3:nolist", "0.1");
    CHECK(n > 0 && strcmp(raw, "*-1\r\n") == 0, "RESP2 BLPOP timeout: nil array (*-1)", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "LMPOP", "1", "tc:resp3:nolist", "LEFT");
    CHECK(n > 0 && strcmp(raw, "*-1\r\n") == 0, "RESP2 LMPOP on empty key: nil array (*-1)", pass, fail);

    /* cross-slot fan-out (MGET) must still return a plain RESP2 array */
    resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "SET", "tc:resp3:m1", "v1");
    resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "SET", "tc:resp3:m2", "v2");
    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 4, "MGET", "tc:resp3:m1", "tc:resp3:m2", "tc:resp3:nosuchkey");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 3, "RESP2 cross-slot MGET (fan-out): still a plain *3 array", pass,
          fail);
    CHECK(n > 0 && strstr(raw, "$-1\r\n") != NULL,
          "RESP2 cross-slot MGET: missing key is nil bulk within the aggregated reply", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "FUNCTION", "STATS");
    CHECK(n > 0 && raw[0] == '*' && strstr(raw, "*6\r\n$7\r\nnode-ip\r\n") != NULL && strchr(raw, '%') == NULL,
          "RESP2 FUNCTION STATS: per-node entry stays a flat *6 array, no maps", pass, fail);
    CHECK(n > 0 && strstr(raw, "running_script\r\n$-1\r\n") != NULL && strstr(raw, "$3\r\nLUA\r\n*4\r\n") != NULL,
          "RESP2 FUNCTION STATS: nil bulk running_script, LUA stats a flat *4", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "COMMAND", "DOCS", "SET");
    CHECK(n > 0 && !strncmp(raw, "*2\r\n$3\r\nset\r\n*", 14) && strchr(raw, '%') == NULL && strchr(raw, '~') == NULL,
          "RESP2 COMMAND DOCS: flat arrays, no maps or sets", pass, fail);

    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "COMMAND", "DOCS", "CLIENT");
    CHECK(n > 0 && strstr(raw, "$11\r\nsubcommands\r\n*") != NULL && strstr(raw, "$11\r\nclient|kill\r\n*") != NULL,
          "RESP2 COMMAND DOCS: subcommands stays a flat array", pass, fail);

    /* ── pub/sub: push type ('>') for a RESP3 subscriber, plain array ('*')
     * for a RESP2 one, for both the confirmation and the pushed message ── */
    printf("\n--- pub/sub: push type vs plain array ---\n");

    int sub2 = proxy_connect(host, port);
    n = resp_send_raw_reply(sub2, raw, sizeof(raw), 2, "SUBSCRIBE", "tc:resp3:chan");
    CHECK(n > 0 && raw[0] == '*', "RESP2 subscriber: SUBSCRIBE confirmation is a plain array", pass, fail);

    int sub3 = proxy_connect(host, port);
    resp_send_raw_reply(sub3, raw, sizeof(raw), 2, "HELLO", "3");
    n = resp_send_raw_reply(sub3, raw, sizeof(raw), 2, "SUBSCRIBE", "tc:resp3:chan");
    CHECK(n > 0 && raw[0] == '>', "RESP3 subscriber: SUBSCRIBE confirmation is push type (>)", pass, fail);

    int pub = proxy_connect(host, port);
    proxy_cmd(pub, r, sizeof(r), 3, "PUBLISH", "tc:resp3:chan", "hello-resp3");
    close(pub);

    n = read_raw_reply(sub2, raw, sizeof(raw));
    CHECK(n > 0 && raw[0] == '*' && strstr(raw, "hello-resp3") != NULL,
          "RESP2 subscriber: pushed message delivered as a plain array (*)", pass, fail);

    n = read_raw_reply(sub3, raw, sizeof(raw));
    CHECK(n > 0 && raw[0] == '>' && strstr(raw, "hello-resp3") != NULL,
          "RESP3 subscriber: pushed message delivered as push type (>)", pass, fail);

    close(sub2);
    close(sub3);

    /* With RESP3 sub_conns, a subscribed RESP2 client's CLIENT LIST is still
     * refused rather than answered by the backend, and once it unsubscribes
     * the proxy answers again */
    {
        int s2 = proxy_connect(host, port);
        const char *p = "*2\r\n$9\r\nSUBSCRIBE\r\n$11\r\ntc:resp3:cl\r\n*2\r\n$6\r\nCLIENT\r\n$4\r\nLIST\r\n";
        int ok = s2 >= 0 && write(s2, p, strlen(p)) == (ssize_t)strlen(p);
        n = ok ? read_raw_reply(s2, raw, sizeof(raw)) : -1;
        int sub_ok = n > 0 && raw[0] == '*';
        n = ok ? read_raw_reply(s2, raw, sizeof(raw)) : -1;
        CHECK(sub_ok && n > 0 && !strncmp(raw, "-ERR Can't execute 'client|list'", 32),
              "RESP2 subscriber on a RESP3 sub_conn: CLIENT LIST refused", pass, fail);
        n = ok ? resp_send_raw_reply(s2, raw, sizeof(raw), 2, "UNSUBSCRIBE", "tc:resp3:cl") : -1;
        n = ok ? resp_send_raw_reply(s2, raw, sizeof(raw), 4, "CLIENT", "LIST", "ID", "999999999") : -1;
        CHECK(n > 0 && !strcmp(raw, "$0\r\n\r\n"), "RESP2 client after UNSUBSCRIBE: proxy answers CLIENT LIST again",
              pass, fail);
        if (s2 >= 0) close(s2);

        int s3 = proxy_connect(host, port);
        if (s3 >= 0) {
            any_set_timeout(s3);
            resp_send_raw_reply(s3, raw, sizeof(raw), 2, "HELLO", "3");
            resp_send_raw_reply(s3, raw, sizeof(raw), 2, "SUBSCRIBE", "tc:resp3:cl");
            /* The proxy's own list, not the backend's: it shows this
             * client, under its proxy id, subscribed to one channel. */
            n = resp_send_raw_reply(s3, raw, sizeof(raw), 2, "CLIENT", "ID");
            long long id = (n > 0 && raw[0] == ':') ? atoll(raw + 1) : -1;
            char idbuf[32];
            snprintf(idbuf, sizeof(idbuf), "%lld", id);
            char want[64];
            snprintf(want, sizeof(want), "id=%lld ", id);
            n = resp_send_raw_reply(s3, raw, sizeof(raw), 4, "CLIENT", "LIST", "ID", idbuf);
            CHECK(id > 0 && n > 0 && raw[0] == '=' && strstr(raw, want) && strstr(raw, " sub=1 "),
                  "RESP3 subscriber: CLIENT LIST answered by the proxy", pass, fail);
            n = resp_send_raw_reply(s3, raw, sizeof(raw), 1, "PING");
            CHECK(n > 0 && !strcmp(raw, "+PONG\r\n"), "RESP3 subscriber: PING answers +PONG", pass, fail);
            close(s3);
        }
    }

    /* With RESP3 sub_conns, a subscribed RESP2 client still gets RESP2
     * subscribe-mode semantics: PING answers ["pong", arg], and any command
     * but (P|S)(UN)SUBSCRIBE / PING is refused rather than run by the
     * backend, in order behind the replies before it */
    {
        int s2 = proxy_connect(host, port);
        resp_send_raw_reply(s2, raw, sizeof(raw), 2, "SUBSCRIBE", "tc:resp3:ping");
        n = resp_send_raw_reply(s2, raw, sizeof(raw), 1, "PING");
        CHECK(n > 0 && !strcmp(raw, "*2\r\n$4\r\npong\r\n$0\r\n\r\n"),
              "RESP2 subscriber on a RESP3 sub_conn: PING answers [pong, \"\"]", pass, fail);
        n = resp_send_raw_reply(s2, raw, sizeof(raw), 2, "PING", "hi");
        CHECK(n > 0 && !strcmp(raw, "*2\r\n$4\r\npong\r\n$2\r\nhi\r\n"),
              "RESP2 subscriber on a RESP3 sub_conn: PING hi answers [pong, hi]", pass, fail);
        n = resp_send_raw_reply(s2, raw, sizeof(raw), 2, "GET", "tc:resp3:k1");
        CHECK(n > 0 && !strncmp(raw, "-ERR Can't execute 'get': only (P|S)SUBSCRIBE", 45),
              "RESP2 subscriber on a RESP3 sub_conn: GET refused, not run", pass, fail);
        n = resp_send_raw_reply(s2, raw, sizeof(raw), 2, "CLIENT", "INFO");
        CHECK(n > 0 && !strncmp(raw, "-ERR Can't execute 'client|info'", 32),
              "RESP2 subscriber on a RESP3 sub_conn: CLIENT INFO refused as client|info", pass, fail);
        const char *p = "*2\r\n$9\r\nSUBSCRIBE\r\n$13\r\ntc:resp3:pin2\r\n*1\r\n$6\r\nDBSIZE\r\n*1\r\n$4\r\nPING\r\n";
        int ok = s2 >= 0 && write(s2, p, strlen(p)) == (ssize_t)strlen(p);
        n = ok ? read_raw_reply(s2, raw, sizeof(raw)) : -1;
        int in_order = n > 0 && raw[0] == '*' && strstr(raw, "tc:resp3:pin2");
        n = ok ? read_raw_reply(s2, raw, sizeof(raw)) : -1;
        in_order = in_order && n > 0 && !strncmp(raw, "-ERR Can't execute 'dbsize'", 27);
        n = ok ? read_raw_reply(s2, raw, sizeof(raw)) : -1;
        CHECK(in_order && n > 0 && !strcmp(raw, "*2\r\n$4\r\npong\r\n$0\r\n\r\n"),
              "RESP2 subscriber on a RESP3 sub_conn: pipelined refusal comes in order", pass, fail);
        if (s2 >= 0) close(s2);
    }

    run_resp3_subscriber_any_cmd_tests(host, port, pass, fail);

    /* CLIENT LIST is a verbatim string over RESP3, like Valkey */
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 4, "CLIENT", "LIST", "ID", "999999999");
    CHECK(n > 0 && !strcmp(raw, "=4\r\ntxt:\r\n"), "CLIENT LIST: verbatim string over RESP3", pass, fail);

    /* ── EXEC over a RESP3 backend connection: a RESP2 client gets every
     * element of the reply downgraded as the reply to the command queued in
     * its position (WITHSCORES flattened, the map flattened, LPOP's nil as
     * $-1), a RESP3 client gets the native shapes ───────────────────────── */
    printf("\n--- MULTI / EXEC on RESP3 backend connections ---\n");
    proxy_cmd(fd2, r, sizeof(r), 4, "DEL", "{tc:resp3:tx}z", "{tc:resp3:tx}h", "{tc:resp3:tx}l");
    proxy_cmd(fd2, r, sizeof(r), 6, "ZADD", "{tc:resp3:tx}z", "1", "a", "2", "b");
    proxy_cmd(fd2, r, sizeof(r), 4, "HSET", "{tc:resp3:tx}h", "f", "v");
    resp_send_raw_reply(fd2, raw, sizeof(raw), 1, "MULTI");
    resp_send_raw_reply(fd2, raw, sizeof(raw), 5, "ZRANGE", "{tc:resp3:tx}z", "0", "-1", "WITHSCORES");
    resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "HGETALL", "{tc:resp3:tx}h");
    resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "LPOP", "{tc:resp3:tx}l");
    resp_send_raw_reply(fd2, raw, sizeof(raw), 3, "ZSCORE", "{tc:resp3:tx}z", "a");
    n = resp_send_raw_reply(fd2, raw, sizeof(raw), 1, "EXEC");
    CHECK(n > 0 && !strcmp(raw, "*4\r\n*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"
                                "*2\r\n$1\r\nf\r\n$1\r\nv\r\n$-1\r\n$1\r\n1\r\n"),
          "RESP2 EXEC: each element downgraded like its own command's reply", pass, fail);
    resp_send_raw_reply(fd3, raw, sizeof(raw), 1, "MULTI");
    resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "HGETALL", "{tc:resp3:tx}h");
    resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "LPOP", "{tc:resp3:tx}l");
    n = resp_send_raw_reply(fd3, raw, sizeof(raw), 1, "EXEC");
    CHECK(n > 0 && !strcmp(raw, "*2\r\n%1\r\n$1\r\nf\r\n$1\r\nv\r\n_\r\n"), "RESP3 EXEC: native map and null", pass,
          fail);
    /* A WATCH abort is a nil array for RESP2, a null for RESP3 */
    {
        int other = proxy_connect(host, port);
        resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "WATCH", "{tc:resp3:tx}h");
        if (other >= 0) proxy_cmd(other, r, sizeof(r), 4, "HSET", "{tc:resp3:tx}h", "f", "w");
        resp_send_raw_reply(fd2, raw, sizeof(raw), 1, "MULTI");
        resp_send_raw_reply(fd2, raw, sizeof(raw), 2, "HGETALL", "{tc:resp3:tx}h");
        n = resp_send_raw_reply(fd2, raw, sizeof(raw), 1, "EXEC");
        CHECK(n > 0 && !strcmp(raw, "*-1\r\n"), "RESP2 EXEC after a WATCH abort: *-1", pass, fail);
        resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "WATCH", "{tc:resp3:tx}h");
        if (other >= 0) proxy_cmd(other, r, sizeof(r), 4, "HSET", "{tc:resp3:tx}h", "f", "x");
        resp_send_raw_reply(fd3, raw, sizeof(raw), 1, "MULTI");
        resp_send_raw_reply(fd3, raw, sizeof(raw), 2, "HGETALL", "{tc:resp3:tx}h");
        n = resp_send_raw_reply(fd3, raw, sizeof(raw), 1, "EXEC");
        CHECK(n > 0 && !strcmp(raw, "_\r\n"), "RESP3 EXEC after a WATCH abort: _", pass, fail);
        if (other >= 0) close(other);
    }
    proxy_cmd(fd2, r, sizeof(r), 3, "DEL", "{tc:resp3:tx}z", "{tc:resp3:tx}h");

    /* ── cleanup ──────────────────────────────────────────────────────── */
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:k1");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:hash");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:set");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:zset");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:increx");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:ph");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:hrand");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:stream");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:geo");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:m1");
    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:m2");

    close(fd_before);
    close(fd3);
    close(fd2);
}

/* The RESP3 tests that need run-test's --cluster: HELLO ... AUTH as real
 * ACL users (test/acl/acl_fixture.c), and a subscriber straight on every
 * primary (run-test --group=cluster). Like run_resp3_tests(), best run on a
 * freshly started proxy: the first HELLO 3 below is then the process-wide
 * RESP3 probe. */
void run_resp3_cluster_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== RESP3 Support Tests (--cluster) ===\n");

    if (!g_test_acl_user) {
        SKIP("HELLO 2 AUTH as a real read-only ACL user");
        SKIP("HELLO 3 AUTH as a real ACL user");
        SKIP("RESP3 subscriber: PUBSUB NUMSUB counts subscribers on every primary");
        return;
    }
    char raw[65536];
    char r[1024];
    int n;
    int fd2 = proxy_connect(host, port);
    if (fd2 < 0) {
        printf("  [FAIL] Cannot connect to proxy at %s:%d\n", host, port);
        (*fail)++;
        return;
    }
    proxy_cmd(fd2, r, sizeof(r), 3, "SET", "tc:resp3:k1", "v1");

    /* ── HELLO 2 AUTH as a real, read-only user (still pre-probe, RESP2):
     * a SET coming back -NOPERM proves the client's business traffic moved
     * onto its own ACL connections instead of the shared default-identity
     * pools; a failed re-login must keep it there (atomic HELLO). ─────── */
    int fdr = proxy_connect(host, port);
    n = resp_send_raw_reply(fdr, raw, sizeof(raw), 7, "HELLO", "2", "AUTH", g_test_acl_ro_user, g_test_acl_ro_pass,
                            "SETNAME", "tc-ro");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 14, "HELLO 2 AUTH read-only user SETNAME: returns *14", pass,
          fail);
    proxy_cmd(fdr, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, g_test_acl_ro_user) == 0, "HELLO 2 AUTH read-only user: ACL WHOAMI", pass, fail);
    proxy_cmd(fdr, r, sizeof(r), 2, "GET", "tc:resp3:k1");
    CHECK(strcmp(r, "v1") == 0, "HELLO 2 AUTH read-only user: GET allowed", pass, fail);
    proxy_cmd(fdr, r, sizeof(r), 3, "SET", "tc:resp3:k1", "denied");
    CHECK(strncmp(r, "-NOPERM", 7) == 0, "HELLO 2 AUTH read-only user: SET is -NOPERM (runs as that user)", pass, fail);

    n = resp_send_raw_reply(fdr, raw, sizeof(raw), 7, "HELLO", "2", "AUTH", g_test_acl_user, "tc-wrong-pass", "SETNAME",
                            "tc-other");
    CHECK(n > 0 && strncmp(raw, "-WRONGPASS", 10) == 0, "HELLO 2 AUTH other user, wrong password: -WRONGPASS", pass,
          fail);
    proxy_cmd(fdr, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, g_test_acl_ro_user) == 0, "failed HELLO AUTH: read-only user kept", pass, fail);
    proxy_cmd(fdr, r, sizeof(r), 3, "SET", "tc:resp3:k1", "denied");
    CHECK(strncmp(r, "-NOPERM", 7) == 0, "failed HELLO AUTH: still on the read-only user's connections", pass, fail);
    proxy_cmd(fdr, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc-ro") == 0, "failed HELLO AUTH: name unchanged", pass, fail);

    /* Switching user in place: the old user's pinned conns are replaced. */
    n = resp_send_raw_reply(fdr, raw, sizeof(raw), 5, "HELLO", "2", "AUTH", g_test_acl_user, g_test_acl_pass);
    CHECK(n > 0 && raw[0] == '*', "HELLO 2 AUTH full user while logged in as read-only: *14", pass, fail);
    proxy_cmd(fdr, r, sizeof(r), 3, "SET", "tc:resp3:k1", "v1");
    CHECK(strcmp(r, "+OK") == 0, "after switching to the full user: SET allowed", pass, fail);
    close(fdr);

    printf("\n--- REAL HELLO 3 PROBE (flips process-wide RESP3 state) ---\n");
    /* With a real user available, the first HELLO 3 of this run carries
     * AUTH: on a fresh proxy that exercises the combined path, where the
     * login's own "HELLO 3 AUTH ..." doubles as the process-wide probe. */
    int fdp = proxy_connect(host, port);
    n = resp_send_raw_reply(fdp, raw, sizeof(raw), 5, "HELLO", "3", "AUTH", g_test_acl_user, g_test_acl_pass);
    CHECK(n > 0 && raw[0] == '%' && atoi(raw + 1) == 7 && strstr(raw, "proto\r\n:3\r\n") != NULL,
          "HELLO 3 AUTH as the first HELLO 3: login + RESP3 in one step, %7 map", pass, fail);
    n = resp_send_raw_reply(fdp, raw, sizeof(raw), 2, "HGETALL", "tc:resp3:nosuchhash");
    CHECK(n > 0 && strncmp(raw, "%0", 2) == 0, "HELLO 3 AUTH: replies on the ACL connection are native RESP3", pass,
          fail);
    close(fdp);

    /* ── HELLO 3 AUTH as a real non-default ACL user (see
     * test/acl/acl_fixture.c). ──────────────────────────────────────── */
    const char *acl_user = g_test_acl_user;
    const char *acl_pass = g_test_acl_pass;
    int fda = proxy_connect(host, port);
    n = resp_send_raw_reply(fda, raw, sizeof(raw), 7, "HELLO", "3", "AUTH", acl_user, acl_pass, "SETNAME", "tc-acl");
    CHECK(n > 0 && raw[0] == '%' && atoi(raw + 1) == 7, "HELLO 3 AUTH user pass SETNAME: returns RESP3 %7 map", pass,
          fail);
    proxy_cmd(fda, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, acl_user) == 0, "HELLO 3 AUTH: ACL WHOAMI reports the new user", pass, fail);
    n = resp_send_raw_reply(fda, raw, sizeof(raw), 2, "CLIENT", "INFO");
    {
        char want[128];
        snprintf(want, sizeof(want), "user=%s ", acl_user);
        CHECK(n > 0 && strstr(raw, want) != NULL && strstr(raw, "name=tc-acl ") != NULL &&
                  strstr(raw, "resp=3") != NULL,
              "HELLO 3 AUTH: CLIENT INFO shows user, name and resp=3", pass, fail);
    }
    proxy_cmd(fda, r, sizeof(r), 3, "SET", "tc:resp3:acl", "v-acl");
    CHECK(strcmp(r, "+OK") == 0, "HELLO 3 AUTH: SET via the ACL connection", pass, fail);
    proxy_cmd(fda, r, sizeof(r), 2, "GET", "tc:resp3:acl");
    CHECK(strcmp(r, "v-acl") == 0, "HELLO 3 AUTH: GET via the ACL connection", pass, fail);

    /* Atomicity: a failed re-login keeps the current identity, name
     * and protocol -- unlike a failed AUTH command. */
    n = resp_send_raw_reply(fda, raw, sizeof(raw), 7, "HELLO", "2", "AUTH", acl_user, "tc-wrong-pass", "SETNAME",
                            "tc-other");
    CHECK(n > 0 && strncmp(raw, "-WRONGPASS", 10) == 0, "HELLO 2 AUTH wrong password while logged in: -WRONGPASS", pass,
          fail);
    proxy_cmd(fda, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, acl_user) == 0, "failed HELLO AUTH: previous user kept", pass, fail);
    proxy_cmd(fda, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc-acl") == 0, "failed HELLO AUTH: name unchanged", pass, fail);
    proxy_cmd(fda, r, sizeof(r), 2, "GET", "tc:resp3:acl");
    CHECK(strcmp(r, "v-acl") == 0, "failed HELLO AUTH: ACL connection still usable", pass, fail);

    n = resp_send_raw_reply(fda, raw, sizeof(raw), 5, "HELLO", "2", "AUTH", "default", "x");
    CHECK(n > 0 && raw[0] == '*' && atoi(raw + 1) == 14, "HELLO 2 AUTH default: back to RESP2 *14", pass, fail);
    proxy_cmd(fda, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, "default") == 0, "HELLO 2 AUTH default: identity back to default", pass, fail);
    proxy_cmd(fda, r, sizeof(r), 2, "DEL", "tc:resp3:acl");
    close(fda);

    /* ── a RESP3 subscriber's PUBSUB NUMSUB is aggregated over every
     * primary: one more subscriber on each, straight to the node, and only
     * the sum over all of them counts them all ── */
    {
        int s = any_subscriber(host, port);
        int direct[16], ndirect = 0;
        for (int i = 0; i < test_cluster_node_count() && ndirect < 16; i++) {
            int nport, replica;
            const char *nh = test_cluster_node(i, &nport, &replica);
            if (replica) continue;
            int fd = proxy_connect(nh, nport);
            if (fd < 0) continue;
            any_set_timeout(fd);
            n = resp_send_raw_reply(fd, raw, sizeof(raw), 2, "SUBSCRIBE", ANY_CHAN);
            if (n > 0)
                direct[ndirect++] = fd;
            else
                close(fd);
        }
        if (s < 0 || ndirect == 0) {
            SKIP("RESP3 subscriber: PUBSUB NUMSUB counts subscribers on every primary");
        } else {
            char cnt[32];
            snprintf(cnt, sizeof(cnt), ":%d\r\n", ndirect + 1);
            int got = resp_send_raw_reply(s, raw, sizeof(raw), 3, "PUBSUB", "NUMSUB", ANY_CHAN);
            CHECK(got > 0 && strstr(raw, cnt), "RESP3 subscriber: PUBSUB NUMSUB counts subscribers on every primary",
                  pass, fail);
        }
        for (int i = 0; i < ndirect; i++) close(direct[i]);
        if (s >= 0) close(s);
    }

    proxy_cmd(fd2, r, sizeof(r), 2, "DEL", "tc:resp3:k1");
    close(fd2);
}
