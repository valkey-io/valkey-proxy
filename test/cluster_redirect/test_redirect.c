#include "test_common.h"
#include <sys/time.h>

/*
 * -MOVED / -ASK redirects (see src/redirect.c): a client of the proxy never
 * sees either, while a slot is migrated under it.
 *
 * Needs --cluster=<host:port> and at least two primaries: the test migrates
 * the slot of "{rdr}" from its owner to another primary by talking to the
 * nodes directly (SETSLOT IMPORTING / MIGRATING, MIGRATE, SETSLOT NODE),
 * checks commands through the proxy in both phases, then migrates it back.
 *
 * Periodic topology refresh is turned off for the duration (PROXY CONFIG
 * SET cluster-refresh-interval-ms 0, as the ACL test user: start the proxy
 * with "proxy-config-admin-users tc-proxy-acl") so the proxy's slot map is
 * stale and the backend really answers with -MOVED; the old value is
 * restored. Without that a refresh may beat some MOVED checks to it.
 *
 * Covered: single-key commands (GET, SET, LPUSH) and pipelines, fan-out
 * sub-requests (MGET, DEL, EXISTS), an ACL user's commands (GET, SET,
 * EVAL), a blocking command (BLPOP) whose slot moves while it waits, a
 * single-key command that is never multiplexed (OBJECT ENCODING), and one
 * too large for the proxy to hold whole (a SET over 16KB: +OK or TRYAGAIN,
 * never a redirect). Run it against a proxy with backend-multiplexing yes
 * and again with no: the two take different paths for most of these.
 */

#define RDR_KEY   "{rdr}k"
#define RDR_KEY2  "{rdr}a"
#define RDR_NEW   "{rdr}new"
#define RDR_LIST  "{rdr}l"
#define RDR_QUEUE "{rdr}q"
#define RDR_OTHER "rdr-other" /* another slot */

typedef struct {
    char host[64];
    int port;
    int fd;
    char id[64];
} RdrNode;

static RdrNode g_nodes[16];
static int g_nnodes;

static void rdr_set_timeout(int fd) {
    struct timeval tv = {5, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
}

static int is_redirect(const char *r) {
    return !strncmp(r, "-MOVED", 6) || !strncmp(r, "-ASK", 4);
}

/* One command straight to a node; raw reply in out. */
#define NODE_CMD(n, out, argc, ...) resp_send_raw_reply((n)->fd, (out), (int)sizeof(out), (argc), __VA_ARGS__)

/* The node that owns key: the one that doesn't redirect a GET. */
static int rdr_owner(const char *key) {
    char r[512];
    for (int i = 0; i < g_nnodes; i++) {
        if (NODE_CMD(&g_nodes[i], r, 2, "GET", key) > 0 && !is_redirect(r)) return i;
    }
    return -1;
}

/* The port MIGRATE from another node reaches dst on. A node with
 * tls-cluster yes opens MIGRATE's connection over TLS, so that's dst's
 * tls-port then (CI's TLS=1 cluster, see tools/ci/integration.sh), not the
 * plain port this test talks to it on. */
static void rdr_migrate_port(RdrNode *dst, char *out, size_t cap) {
    char r[512];
    snprintf(out, cap, "%d", dst->port);
    if (NODE_CMD(dst, r, 3, "CONFIG", "GET", "tls-cluster") <= 0 || !strstr(r, "\r\nyes\r\n")) return;
    if (NODE_CMD(dst, r, 3, "CONFIG", "GET", "tls-port") <= 0 || r[0] != '*') return;
    /* *2 $8 tls-port $<n> <port>: the last line before the final CRLF. */
    size_t len = strlen(r);
    if (len < 3) return;
    r[len - 2] = '\0';
    const char *v = strrchr(r, '\n');
    if (v && atoi(v + 1) > 0) snprintf(out, cap, "%d", atoi(v + 1));
}

/* Moves every key of slot from src to dst. */
static int rdr_migrate_keys(RdrNode *src, RdrNode *dst, const char *slot) {
    char r[8192], port[16];
    rdr_migrate_port(dst, port, sizeof(port));
    for (int round = 0; round < 10; round++) {
        int n = NODE_CMD(src, r, 4, "CLUSTER", "GETKEYSINSLOT", slot, "100");
        if (n <= 0 || r[0] != '*') return -1;
        int cnt = atoi(r + 1);
        if (cnt == 0) return 0;
        const char *args[110];
        int arglens[110], argc = 0;
        static char keys[100][128];
        args[argc++] = "MIGRATE";
        args[argc++] = dst->host;
        args[argc++] = port;
        args[argc++] = "";
        args[argc++] = "0";
        args[argc++] = "5000";
        args[argc++] = "KEYS";
        const char *p = strstr(r, "\r\n") + 2;
        for (int i = 0; i < cnt && i < 100; i++) {
            int len = atoi(p + 1);
            p = strstr(p, "\r\n") + 2;
            snprintf(keys[i], sizeof(keys[i]), "%.*s", len, p);
            p += len + 2;
            args[argc++] = keys[i];
        }
        for (int i = 0; i < argc; i++) arglens[i] = (int)strlen(args[i]);
        if (resp_send_raw(src->fd, argc, args, arglens) < 0) return -1;
        if (read_raw_reply(src->fd, r, sizeof(r)) <= 0 || r[0] == '-') return -1;
    }
    return -1;
}

static void rdr_start_migration(RdrNode *src, RdrNode *dst, const char *slot) {
    char r[512];
    NODE_CMD(dst, r, 5, "CLUSTER", "SETSLOT", slot, "IMPORTING", src->id);
    NODE_CMD(src, r, 5, "CLUSTER", "SETSLOT", slot, "MIGRATING", dst->id);
}

/* Gives slot to dst on every primary: dst first, then everyone else.
 * dst also takes a new config epoch, the highest in the cluster: when a
 * slot moves back and forth this fast, gossip the old owner sent before it
 * gave the slot up could otherwise win (a higher epoch claiming the slot)
 * and leave the two nodes each pointing at the other for good. */
static void rdr_claim(RdrNode *dst, const char *slot) {
    char r[512];
    NODE_CMD(dst, r, 5, "CLUSTER", "SETSLOT", slot, "NODE", dst->id);
    NODE_CMD(dst, r, 2, "CLUSTER", "BUMPEPOCH");
    for (int i = 0; i < g_nnodes; i++)
        if (&g_nodes[i] != dst) NODE_CMD(&g_nodes[i], r, 5, "CLUSTER", "SETSLOT", slot, "NODE", dst->id);
}

/* The highest config epoch n has heard of, -1 if it can't be read. */
static long long rdr_current_epoch(RdrNode *n) {
    static const char field[] = "cluster_current_epoch:";
    char r[4096];
    if (NODE_CMD(n, r, 2, "CLUSTER", "INFO") <= 0) return -1;
    const char *p = strstr(r, field);
    return p ? atoll(p + sizeof(field) - 1) : -1;
}

/* Waits until every primary agrees dst owns slot: dst answers a GET of a
 * key in it, everyone else redirects there. They must also have heard of
 * dst's config epoch: the next owner only takes a higher one if it knows
 * this one, and would otherwise lose the slot, and its keys, back to dst
 * (issue #91). Claims the slot again every second it takes (see
 * rdr_claim()). */
static void rdr_wait_owner(RdrNode *dst, const char *slot) {
    char r[512], want[160];
    snprintf(want, sizeof(want), "-MOVED %s %s:%d\r\n", slot, dst->host, dst->port);
    for (int tries = 1; tries <= 100; tries++) {
        int agreed = 1;
        for (int i = 0; i < g_nnodes && agreed; i++) {
            if (NODE_CMD(&g_nodes[i], r, 2, "GET", RDR_KEY) <= 0)
                agreed = 0;
            else if (&g_nodes[i] == dst ? is_redirect(r) : strcmp(r, want) != 0)
                agreed = 0;
        }
        long long epoch = agreed ? rdr_current_epoch(dst) : -1;
        if (epoch < 0) agreed = 0;
        for (int i = 0; i < g_nnodes && agreed; i++)
            if (rdr_current_epoch(&g_nodes[i]) < epoch) agreed = 0;
        if (agreed) return;
        usleep(50000);
        if (tries % 20 == 0) rdr_claim(dst, slot);
    }
    printf("  [NOTE] primaries still disagree on who owns slot %s, or on its config epoch\n", slot);
}

static void rdr_finish_migration(RdrNode *src, RdrNode *dst, const char *slot) {
    rdr_migrate_keys(src, dst, slot);
    rdr_claim(dst, slot);
    rdr_wait_owner(dst, slot);
}

/* PROXY CONFIG SET cluster-refresh-interval-ms value, as the ACL test
 * user. Returns the old value, -1 if it couldn't be set. */
static int rdr_set_refresh(const char *host, int port, int value) {
    if (!g_test_acl_user) return -1;
    int fd = proxy_connect(host, port);
    if (fd < 0) return -1;
    rdr_set_timeout(fd);
    char r[512], v[16];
    int old = -1;
    resp_send_raw_reply(fd, r, sizeof(r), 3, "AUTH", g_test_acl_user, g_test_acl_pass);
    if (!strcmp(r, "+OK\r\n")) {
        old = proxy_config_get_int(fd, "cluster-refresh-interval-ms");
        snprintf(v, sizeof(v), "%d", value);
        resp_send_raw_reply(fd, r, sizeof(r), 5, "PROXY", "CONFIG", "SET", "cluster-refresh-interval-ms", v);
        if (strcmp(r, "+OK\r\n")) old = -1;
    }
    close(fd);
    return old;
}

/* GET through the proxy: the raw reply. */
static void rdr_get(int fd, const char *key, char *out, int outsz) {
    if (resp_send_raw_reply(fd, out, outsz, 2, "GET", key) <= 0) snprintf(out, (size_t)outsz, "(no reply)");
}

static int rdr_bulk_is(const char *r, const char *val) {
    char want[256];
    snprintf(want, sizeof(want), "$%d\r\n%s\r\n", (int)strlen(val), val);
    return !strcmp(r, want);
}

/* Commands checked in both phases. acl_fd may be -1 (no ACL fixture). */
/* Lets an on-demand topology refresh still pending from an earlier -MOVED
 * finish (it may wait REFRESH_ON_DEMAND_MIN_GAP_MS) before the next move,
 * so the proxy's slot map is surely stale right after it. */
static void rdr_settle(void) {
    usleep(300000);
}

static void rdr_check_phase(const char *phase, int fd, int acl_fd, int *pass, int *fail) {
    char r[4096], label[160];

    rdr_get(fd, RDR_KEY, r, sizeof(r));
    snprintf(label, sizeof(label), "%s: GET of a migrated key returns its value", phase);
    CHECK(rdr_bulk_is(r, "v0"), label, pass, fail);

    resp_send_raw_reply(fd, r, sizeof(r), 3, "OBJECT", "ENCODING", RDR_KEY);
    snprintf(label, sizeof(label), "%s: OBJECT ENCODING (never multiplexed) of a migrated key", phase);
    CHECK(!strcmp(r, "$6\r\nembstr\r\n"), label, pass, fail);

    /* Streamed to the backend as it arrives (over HDR_BUF_SIZE): the proxy
     * can't resend it, so a redirect becomes TRYAGAIN. */
    {
        enum { BIG = 20000 };
        char *big = malloc(BIG + 1);
        memset(big, 'b', BIG);
        big[BIG] = '\0';
        resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY2, big);
        free(big);
        snprintf(label, sizeof(label), "%s: SET over 16KB: +OK or TRYAGAIN, no redirect", phase);
        CHECK(!strcmp(r, "+OK\r\n") || !strncmp(r, "-TRYAGAIN", 9), label, pass, fail);
    }

    resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_NEW, phase);
    snprintf(label, sizeof(label), "%s: SET of a new key in the slot: +OK", phase);
    CHECK(!strcmp(r, "+OK\r\n"), label, pass, fail);
    rdr_get(fd, RDR_NEW, r, sizeof(r));
    snprintf(label, sizeof(label), "%s: the new key reads back", phase);
    CHECK(rdr_bulk_is(r, phase), label, pass, fail);

    resp_send_raw_reply(fd, r, sizeof(r), 3, "MGET", RDR_KEY, RDR_OTHER);
    snprintf(label, sizeof(label), "%s: MGET across slots: every value, none nil", phase);
    CHECK(!strcmp(r, "*2\r\n$2\r\nv0\r\n$2\r\no0\r\n"), label, pass, fail);

    resp_send_raw_reply(fd, r, sizeof(r), 3, "EXISTS", RDR_KEY, RDR_OTHER);
    snprintf(label, sizeof(label), "%s: EXISTS across slots counts both", phase);
    CHECK(!strcmp(r, ":2\r\n"), label, pass, fail);

    /* A pipeline: every reply in order, none a redirect. */
    {
        enum { N = 30 };
        char buf[N * 64];
        int off = 0;
        for (int i = 0; i < N; i++)
            off += snprintf(buf + off, sizeof(buf) - (size_t)off, "*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n",
                            (int)strlen(i % 2 ? RDR_KEY : RDR_OTHER), i % 2 ? RDR_KEY : RDR_OTHER);
        int ok = write(fd, buf, (size_t)off) == off;
        for (int i = 0; i < N && ok; i++) {
            if (read_raw_reply(fd, r, sizeof(r)) <= 0 || !rdr_bulk_is(r, i % 2 ? "v0" : "o0")) ok = 0;
        }
        snprintf(label, sizeof(label), "%s: pipelined GETs: every reply right and in order", phase);
        CHECK(ok, label, pass, fail);
    }

    if (acl_fd < 0) {
        snprintf(label, sizeof(label), "%s: ACL user commands", phase);
        SKIP(label);
        return;
    }
    rdr_get(acl_fd, RDR_KEY, r, sizeof(r));
    snprintf(label, sizeof(label), "%s: ACL user: GET of a migrated key returns its value", phase);
    CHECK(rdr_bulk_is(r, "v0"), label, pass, fail);
    resp_send_raw_reply(acl_fd, r, sizeof(r), 3, "SET", RDR_KEY2, "acl");
    snprintf(label, sizeof(label), "%s: ACL user: SET in the slot: +OK", phase);
    CHECK(!strcmp(r, "+OK\r\n"), label, pass, fail);
    resp_send_raw_reply(acl_fd, r, sizeof(r), 5, "EVAL", "return redis.call('GET', KEYS[1])", "1", RDR_KEY);
    snprintf(label, sizeof(label), "%s: ACL user: EVAL on a migrated key", phase);
    CHECK(rdr_bulk_is(r, "v0"), label, pass, fail);
}

void run_redirect_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== MOVED / ASK redirects ===\n");

    g_nnodes = 0;
    for (int i = 0; i < test_cluster_node_count() && g_nnodes < 16; i++) {
        int nport, replica;
        const char *nh = test_cluster_node(i, &nport, &replica);
        if (replica) continue;
        RdrNode *n = &g_nodes[g_nnodes];
        snprintf(n->host, sizeof(n->host), "%s", nh);
        n->port = nport;
        n->fd = proxy_connect(nh, nport);
        if (n->fd < 0) continue;
        rdr_set_timeout(n->fd);
        char r[256];
        if (NODE_CMD(n, r, 2, "CLUSTER", "MYID") <= 0 || r[0] != '$') {
            close(n->fd);
            continue;
        }
        snprintf(n->id, sizeof(n->id), "%.40s", strstr(r, "\r\n") + 2);
        g_nnodes++;
    }
    if (g_nnodes < 2) {
        SKIP("MOVED / ASK redirects (with two primaries or more)");
        for (int i = 0; i < g_nnodes; i++) close(g_nodes[i].fd);
        return;
    }

    int fd = proxy_connect(host, port);
    if (fd < 0) {
        printf("  [FAIL] Cannot connect to proxy at %s:%d\n", host, port);
        (*fail)++;
        return;
    }
    rdr_set_timeout(fd);
    char r[4096], slot[16];

    int old_refresh = rdr_set_refresh(host, port, 0);
    if (old_refresh < 0)
        printf("  [NOTE] cluster-refresh-interval-ms left as is (start the proxy with \"proxy-config-admin-users "
               "tc-proxy-acl\" to turn it off for this suite): a refresh may beat some -MOVED to it\n");

    resp_send_raw_reply(fd, r, sizeof(r), 7, "DEL", RDR_KEY, RDR_KEY2, RDR_NEW, RDR_LIST, RDR_QUEUE, RDR_OTHER);
    resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY, "v0");
    resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY2, "a0");
    resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_OTHER, "o0");

    NODE_CMD(&g_nodes[0], r, 3, "CLUSTER", "KEYSLOT", RDR_KEY);
    snprintf(slot, sizeof(slot), "%d", atoi(r + 1));
    int si = rdr_owner(RDR_KEY);
    if (si < 0) {
        CHECK(0, "found the node that owns the test slot", pass, fail);
        close(fd);
        return;
    }
    RdrNode *src = &g_nodes[si], *dst = &g_nodes[(si + 1) % g_nnodes];
    printf("  slot %s: %s:%d -> %s:%d\n", slot, src->host, src->port, dst->host, dst->port);

    int acl_fd = -1;
    if (g_test_acl_user) {
        acl_fd = proxy_connect(host, port);
        if (acl_fd >= 0) {
            rdr_set_timeout(acl_fd);
            resp_send_raw_reply(acl_fd, r, sizeof(r), 3, "AUTH", g_test_acl_user, g_test_acl_pass);
            if (strcmp(r, "+OK\r\n")) {
                close(acl_fd);
                acl_fd = -1;
            } else {
                /* Its connection to the old owner is up before the move. */
                rdr_get(acl_fd, RDR_KEY, r, sizeof(r));
            }
        }
    }

    /* ── ASK: the slot is migrating, RDR_KEY already moved ── */
    printf("\n--- ASK (slot migrating) ---\n");
    rdr_start_migration(src, dst, slot);
    {
        char port_s[16];
        rdr_migrate_port(dst, port_s, sizeof(port_s));
        NODE_CMD(src, r, 8, "MIGRATE", dst->host, port_s, "", "0", "5000", "KEYS", RDR_KEY);
        CHECK(!strcmp(r, "+OK\r\n"), "ASK: MIGRATE of the test key", pass, fail);
    }
    rdr_check_phase("ASK", fd, acl_fd, pass, fail);
    resp_send_raw_reply(fd, r, sizeof(r), 3, "LPUSH", RDR_LIST, "x");
    CHECK(!strcmp(r, ":1\r\n"), "ASK: LPUSH creating a key in the slot", pass, fail);
    resp_send_raw_reply(fd, r, sizeof(r), 2, "DEL", RDR_NEW);
    CHECK(!strcmp(r, ":1\r\n"), "ASK: DEL of a key on the importing node", pass, fail);

    /* ── MOVED: the migration is over, the proxy's slot map still says
     * otherwise (refresh is off until the first -MOVED asks for one) ── */
    printf("\n--- MOVED (slot moved) ---\n");
    rdr_finish_migration(src, dst, slot);
    rdr_check_phase("MOVED", fd, acl_fd, pass, fail);
    resp_send_raw_reply(fd, r, sizeof(r), 4, "DEL", RDR_NEW, RDR_LIST, RDR_OTHER);
    CHECK(!strcmp(r, ":3\r\n"), "MOVED: DEL across slots counts every key", pass, fail);

    /* ── a BLPOP waiting on the slot while it moves back ── */
    printf("\n--- blocking command while its slot moves ---\n");
    int bfd = proxy_connect(host, port);
    rdr_set_timeout(bfd);
    resp_send(bfd, 3, "BLPOP", RDR_QUEUE, "5");
    usleep(200000);
    rdr_start_migration(dst, src, slot);
    rdr_finish_migration(dst, src, slot);
    usleep(300000);
    resp_send_raw_reply(fd, r, sizeof(r), 3, "LPUSH", RDR_QUEUE, "hello");
    CHECK(!strcmp(r, ":1\r\n") || !strcmp(r, ":0\r\n"), "BLPOP: LPUSH to its key on the new owner", pass, fail);
    {
        int n = read_raw_reply(bfd, r, sizeof(r));
        char want[64];
        snprintf(want, sizeof(want), "*2\r\n$%d\r\n%s\r\n$5\r\nhello\r\n", (int)strlen(RDR_QUEUE), RDR_QUEUE);
        CHECK(n > 0 && !strcmp(r, want), "BLPOP: waiting while its slot moved, gets the value", pass, fail);
    }
    close(bfd);
    rdr_get(fd, RDR_KEY, r, sizeof(r));
    CHECK(rdr_bulk_is(r, "v0"), "slot moved back: GET still returns the value", pass, fail);

    /* ── the first -MOVED after a move also refreshes every worker's slot
     * map, so only the first command sees one: move the slot once more for
     * each kind of command that must get there first ── */
    printf("\n--- first command after a move ---\n");
    resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_OTHER, "o0");
    {
        RdrNode *from = src, *to = dst;
        rdr_start_migration(from, to, slot);
        rdr_finish_migration(from, to, slot);
        resp_send_raw_reply(fd, r, sizeof(r), 3, "MGET", RDR_KEY, RDR_OTHER);
        CHECK(!strcmp(r, "*2\r\n$2\r\nv0\r\n$2\r\no0\r\n"), "MOVED first hit by a fan-out sub-request (MGET)", pass,
              fail);
        if (acl_fd >= 0) {
            from = dst;
            to = src;
            rdr_start_migration(from, to, slot);
            rdr_finish_migration(from, to, slot);
            rdr_get(acl_fd, RDR_KEY, r, sizeof(r));
            CHECK(rdr_bulk_is(r, "v0"), "MOVED first hit by an ACL user's GET", pass, fail);
        } else {
            SKIP("MOVED first hit by an ACL user's GET");
        }
        from = to;
        to = from == src ? dst : src;
        rdr_start_migration(from, to, slot);
        rdr_finish_migration(from, to, slot);
        resp_send_raw_reply(fd, r, sizeof(r), 3, "OBJECT", "ENCODING", RDR_KEY);
        CHECK(!strcmp(r, "$6\r\nembstr\r\n"), "MOVED first hit by a command never multiplexed (OBJECT ENCODING)", pass,
              fail);
        /* Back on src, where it started. */
        if (to != src) {
            rdr_start_migration(to, src, slot);
            rdr_finish_migration(to, src, slot);
        }
        rdr_get(fd, RDR_KEY, r, sizeof(r));
        CHECK(rdr_bulk_is(r, "v0"), "slot back on its first owner: GET returns the value", pass, fail);
    }

    /* ── transactions after a move (issue #90): a first WATCH follows the
     * -MOVED, a queued command without WATCH is replayed, and a WATCH taken
     * before the move makes EXEC answer nil ── */
    printf("\n--- transactions after a move ---\n");
    {
        RdrNode *from = src, *to = dst;
        rdr_settle();
        rdr_start_migration(from, to, slot);
        rdr_finish_migration(from, to, slot);
        resp_send_raw_reply(fd, r, sizeof(r), 2, "WATCH", RDR_KEY);
        CHECK(!strcmp(r, "+OK\r\n"), "MOVED first hit by WATCH: +OK, not -MOVED", pass, fail);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "MULTI");
        resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY2, "w1");
        resp_send_raw_reply(fd, r, sizeof(r), 1, "EXEC");
        CHECK(!strcmp(r, "*1\r\n+OK\r\n"), "WATCH followed the move: MULTI / SET / EXEC succeeds", pass, fail);
        resp_send_raw_reply(fd, r, sizeof(r), 2, "WATCH", RDR_KEY);
        CHECK(!strcmp(r, "+OK\r\n"), "WATCH again after the move: +OK", pass, fail);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "UNWATCH");

        from = dst;
        to = src;
        rdr_settle();
        rdr_start_migration(from, to, slot);
        rdr_finish_migration(from, to, slot);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "MULTI");
        resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY2, "w2");
        resp_send_raw_reply(fd, r, sizeof(r), 2, "GET", RDR_KEY2);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "EXEC");
        CHECK(!strcmp(r, "*2\r\n+OK\r\n$2\r\nw2\r\n"), "MOVED first hit by a transaction without WATCH: replayed", pass,
              fail);

        /* keyless commands kept back before the first key (issue #55) are
         * replayed on the new owner along with it */
        rdr_settle();
        rdr_start_migration(src, dst, slot);
        rdr_finish_migration(src, dst, slot);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "MULTI");
        resp_send_raw_reply(fd, r, sizeof(r), 1, "PING");
        resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY2, "w5");
        CHECK(!strcmp(r, "+QUEUED\r\n"), "MOVED first hit by the first key after a keyless command: +QUEUED", pass,
              fail);
        resp_send_raw_reply(fd, r, sizeof(r), 2, "GET", RDR_KEY2);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "EXEC");
        CHECK(!strcmp(r, "*3\r\n+PONG\r\n+OK\r\n$2\r\nw5\r\n"), "... the keyless command was replayed with it", pass,
              fail);
        rdr_settle();
        rdr_start_migration(dst, src, slot);
        rdr_finish_migration(dst, src, slot);

        resp_send_raw_reply(fd, r, sizeof(r), 2, "WATCH", RDR_KEY);
        from = src;
        to = dst;
        rdr_settle();
        rdr_start_migration(from, to, slot);
        rdr_finish_migration(from, to, slot);
        resp_send_raw_reply(fd, r, sizeof(r), 2, "WATCH", RDR_KEY2);
        CHECK(!strcmp(r, "+OK\r\n"), "second WATCH after the slot moved: +OK", pass, fail);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "MULTI");
        resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY2, "w3");
        resp_send_raw_reply(fd, r, sizeof(r), 1, "EXEC");
        CHECK(!strcmp(r, "*-1\r\n"), "WATCH taken before the move: EXEC answers nil", pass, fail);
        resp_send_raw_reply(fd, r, sizeof(r), 2, "WATCH", RDR_KEY);
        resp_send_raw_reply(fd, r, sizeof(r), 1, "MULTI");
        resp_send_raw_reply(fd, r, sizeof(r), 3, "SET", RDR_KEY2, "w3");
        resp_send_raw_reply(fd, r, sizeof(r), 1, "EXEC");
        CHECK(!strcmp(r, "*1\r\n+OK\r\n"), "the client's retry goes through", pass, fail);

        if (acl_fd >= 0) {
            from = dst;
            to = src;
            rdr_settle();
            rdr_start_migration(from, to, slot);
            rdr_finish_migration(from, to, slot);
            resp_send_raw_reply(acl_fd, r, sizeof(r), 2, "WATCH", RDR_KEY);
            CHECK(!strcmp(r, "+OK\r\n"), "MOVED first hit by an ACL user's WATCH: +OK", pass, fail);
            resp_send_raw_reply(acl_fd, r, sizeof(r), 1, "MULTI");
            resp_send_raw_reply(acl_fd, r, sizeof(r), 3, "SET", RDR_KEY2, "w4");
            resp_send_raw_reply(acl_fd, r, sizeof(r), 1, "EXEC");
            CHECK(!strcmp(r, "*1\r\n+OK\r\n"), "ACL user: WATCH followed the move, EXEC succeeds", pass, fail);
        } else {
            SKIP("MOVED first hit by an ACL user's WATCH");
        }
        /* Back on src, where it started. */
        if (to != src) {
            rdr_start_migration(to, src, slot);
            rdr_finish_migration(to, src, slot);
        }
        rdr_get(fd, RDR_KEY, r, sizeof(r));
        CHECK(rdr_bulk_is(r, "v0"), "slot back on its first owner after the transactions", pass, fail);
    }

    resp_send_raw_reply(fd, r, sizeof(r), 7, "DEL", RDR_KEY, RDR_KEY2, RDR_NEW, RDR_LIST, RDR_QUEUE, RDR_OTHER);
    if (old_refresh >= 0) rdr_set_refresh(host, port, old_refresh);
    if (acl_fd >= 0) close(acl_fd);
    close(fd);
    for (int i = 0; i < g_nnodes; i++) close(g_nodes[i].fd);
}
