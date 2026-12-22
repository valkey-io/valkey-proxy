#include "proxy.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Global definitions normally supplied by src/valkey-proxy.c (lines 10-32). */
int g_pool_min[POOL_TYPE_COUNT] = {2, 2, 0, 0, 0, 4};
int g_pool_max[POOL_TYPE_COUNT] = {20, 10, 10, 10, 10, 4};
atomic_int g_pool_config_version;

Config g_config;
ClusterNode g_nodes[MAX_NODES];
int g_node_count = 0;
int g_slot_map[CLUSTER_SLOTS];
int g_node_gen[MAX_NODES];
int g_node_has_slots[MAX_NODES];
ReplicaNode g_replicas[MAX_REPLICAS];
int g_replica_gen[MAX_REPLICAS];
int g_replica_alive[MAX_REPLICAS];
int g_replica_count = 0;
atomic_int g_topology_version = 0;
atomic_int g_backend_resp3_active = 0;
atomic_llong g_next_client_id = 0;
pthread_rwlock_t g_topology_lock = PTHREAD_RWLOCK_INITIALIZER;
Worker g_workers[MAX_WORKERS];
int g_tcp_fd = -1, g_unix_fd = -1;
#ifdef USE_TLS
SSL_CTX *g_ssl_ctx = NULL;
#endif

/* Always-active check that still executes and fails under -DNDEBUG. */
#define TEST_CHECK(cond, msg)                                                                  \
    do {                                                                                       \
        if (!(cond)) {                                                                         \
            fprintf(stderr, "FAIL %s:%d: %s (%s)\n", __FILE__, __LINE__, (msg), #cond);        \
            exit(1);                                                                           \
        }                                                                                      \
    } while (0)

typedef struct {
    int error;
    const char *reply; /* NULL => sub->rbuf = NULL */
    int reply_len;     /* -1 => strlen(reply) */
} SubSpec;

static Worker g_test_worker;
static ClientConn g_test_client;
static int g_sockpair[2] = {-1, -1};

static void setup_env(void) {
    int rc = socketpair(AF_UNIX, SOCK_STREAM, 0, g_sockpair);
    TEST_CHECK(rc == 0 && g_sockpair[0] >= 0 && g_sockpair[1] >= 0, "socketpair");

    memset(&g_config, 0, sizeof(g_config));
    g_config.max_connection = g_sockpair[0] + 64;
    if (g_config.max_connection < 256) g_config.max_connection = 256;
    g_config.max_pipeline_inflight = 1024;

    memset(&g_test_worker, 0, sizeof(g_test_worker));
    g_test_worker.el = el_create(g_config.max_connection);
    TEST_CHECK(g_test_worker.el != NULL, "el_create");
    g_test_worker.client_map = calloc((size_t)g_config.max_connection, sizeof(ClientConn *));
    g_test_worker.backend_map = calloc((size_t)g_config.max_connection, sizeof(PoolConn *));
    g_test_worker.fd_mask = calloc((size_t)g_config.max_connection, sizeof(int));
    TEST_CHECK(g_test_worker.client_map && g_test_worker.backend_map && g_test_worker.fd_mask, "worker maps");

    memset(&g_test_client, 0, sizeof(g_test_client));
    g_test_client.fd = g_sockpair[0];
    g_test_client.resp = 2;
    g_test_worker.client_map[g_test_client.fd] = &g_test_client;
}

static void teardown_env(void) {
    TEST_CHECK(g_test_client.req_head == NULL && g_test_client.req_count == 0, "no leaked mux reqs");
    TEST_CHECK(g_test_client.fanout_ctx == NULL, "no leaked fanout_ctx");
    fd_unwatch(&g_test_worker, g_test_client.fd, EL_READABLE | EL_WRITABLE);
    free(g_test_client.wbuf);
    g_test_client.wbuf = NULL;
    g_test_client.wbuf_cap = g_test_client.wbuf_len = g_test_client.wbuf_off = 0;
    if (g_sockpair[0] >= 0) close(g_sockpair[0]);
    if (g_sockpair[1] >= 0) close(g_sockpair[1]);
    el_destroy(g_test_worker.el);
    free(g_test_worker.client_map);
    free(g_test_worker.backend_map);
    free(g_test_worker.fd_mask);
}

static FanoutCtx *make_ctx(const char *cmd, const SubSpec *specs, int nsubs, int mux) {
    FanoutCtx *ctx = calloc(1, sizeof(FanoutCtx));
    TEST_CHECK(ctx != NULL, "alloc FanoutCtx");
    ctx->client = &g_test_client;
    snprintf(ctx->cmd, sizeof(ctx->cmd), "%s", cmd);
    ctx->nsubs = nsubs;
    ctx->ndone = nsubs;
    if (nsubs > 0) {
        ctx->subs = calloc((size_t)nsubs, sizeof(FanoutSub));
        TEST_CHECK(ctx->subs != NULL, "alloc FanoutSub[]");
        for (int i = 0; i < nsubs; i++) {
            FanoutSub *s = &ctx->subs[i];
            s->ctx = ctx;
            s->sub_idx = i;
            s->done = 1;
            s->error = specs[i].error;
            if (s->error) ctx->had_error = 1;
            if (specs[i].reply) {
                int len = specs[i].reply_len >= 0 ? specs[i].reply_len : (int)strlen(specs[i].reply);
                /* Allocate exact size without trailing NUL to catch over-reads under ASan. */
                s->rbuf = malloc((size_t)(len > 0 ? len : 1));
                TEST_CHECK(s->rbuf != NULL, "alloc sub rbuf");
                if (len > 0) memcpy(s->rbuf, specs[i].reply, (size_t)len);
                s->rbuf_len = len;
                s->rbuf_cap = len > 0 ? len : 1;
            }
        }
    }
    if (mux) {
        Req *req = mux_req_new(&g_test_client);
        TEST_CHECK(req != NULL, "mux_req_new");
        req->fanout = ctx;
        ctx->req = req;
    } else {
        g_test_client.fanout_ctx = ctx;
    }
    return ctx;
}

static void check_reply(const char *cmd, int mux, const char *expected) {
    int elen = (int)strlen(expected);
    if (g_test_client.wbuf_len != elen || memcmp(g_test_client.wbuf, expected, (size_t)elen) != 0) {
        fprintf(stderr, "FAIL cmd=%s mux=%d: got '%.*s' (%d), expected '%s' (%d)\n", cmd, mux,
                g_test_client.wbuf_len, g_test_client.wbuf ? g_test_client.wbuf : "(null)", g_test_client.wbuf_len,
                expected, elen);
        exit(1);
    }
    TEST_CHECK(g_test_client.fanout_ctx == NULL, "fanout_ctx cleared");
    TEST_CHECK(g_test_client.req_head == NULL && g_test_client.req_count == 0, "mux req completed");
}

static void assert_sum_reply(const char *cmd, const SubSpec *specs, int nsubs, int mux, const char *expected) {
    g_test_client.wbuf_len = 0;
    g_test_client.wbuf_off = 0;
    g_test_client.state = CS_READING_HDR;
    FanoutCtx *ctx = make_ctx(cmd, specs, nsubs, mux);
    fanout_aggregate_and_reply(&g_test_worker, ctx);
    check_reply(cmd, mux, expected);
}

int main(void) {
    setup_env();

    const char *all_sum_cmds[] = {"DBSIZE", "LEN", "NUMPAT", "DEL", "EXISTS", "TOUCH", "UNLINK"};
    const int ncmds = (int)(sizeof(all_sum_cmds) / sizeof(all_sum_cmds[0]));

    for (int mux = 0; mux <= 1; mux++) {
        for (int ci = 0; ci < ncmds; ci++) {
            const char *cmd = all_sum_cmds[ci];

            /* Normal sum across all nodes */
            SubSpec ok_specs[] = {
                {0, ":10\r\n", -1},
                {0, ":0\r\n", -1},
                {0, ":25\r\n", -1},
            };
            assert_sum_reply(cmd, ok_specs, 3, mux, ":35\r\n");

            /* Legitimate all-zero sum must still return :0 */
            SubSpec zero_specs[] = {
                {0, ":0\r\n", -1},
                {0, ":0\r\n", -1},
            };
            assert_sum_reply(cmd, zero_specs, 2, mux, ":0\r\n");

            /* Partial transport failure (error=1, rbuf=NULL) must error, not skip */
            SubSpec partial_fail[] = {
                {0, ":10\r\n", -1},
                {1, NULL, 0},
                {0, ":25\r\n", -1},
            };
            assert_sum_reply(cmd, partial_fail, 3, mux, "-ERR fan-out backend error\r\n");

            /* Partial transport failure with stale partial rbuf must still error */
            SubSpec partial_stale[] = {
                {0, ":7\r\n", -1},
                {1, ":99", -1},
            };
            assert_sum_reply(cmd, partial_stale, 2, mux, "-ERR fan-out backend error\r\n");

            /* Missing reply (error=0, rbuf=NULL) and empty reply (rbuf_len=0) */
            SubSpec null_rbuf[] = {
                {0, ":4\r\n", -1},
                {0, NULL, 0},
            };
            assert_sum_reply(cmd, null_rbuf, 2, mux, "-ERR fan-out backend error\r\n");

            SubSpec empty_rbuf[] = {
                {0, ":4\r\n", -1},
                {0, "", 0},
            };
            assert_sum_reply(cmd, empty_rbuf, 2, mux, "-ERR fan-out backend error\r\n");

            /* All subs failing must return error, never :0 */
            SubSpec all_fail[] = {
                {1, NULL, 0},
                {1, NULL, 0},
            };
            assert_sum_reply(cmd, all_fail, 2, mux, "-ERR fan-out backend error\r\n");

            /* Zero subs must return error, never :0 */
            assert_sum_reply(cmd, NULL, 0, mux, "-ERR fan-out backend error\r\n");

            /* Backend RESP error must be propagated verbatim */
            SubSpec backend_err[] = {
                {0, ":5\r\n", -1},
                {0, "-NOPERM this user has no permissions\r\n", -1},
                {0, ":3\r\n", -1},
            };
            assert_sum_reply(cmd, backend_err, 3, mux, "-NOPERM this user has no permissions\r\n");
        }

        /* Valid RESP integer variants: explicit '+', negative, LF-only, leading zeros, LLONG_MAX/MIN */
        {
            SubSpec plus_specs[] = {
                {0, ":+5\r\n", -1},
                {0, ":+0\r\n", -1},
                {0, ":10\r\n", -1},
            };
            assert_sum_reply("DBSIZE", plus_specs, 3, mux, ":15\r\n");

            SubSpec neg_specs[] = {
                {0, ":-3\r\n", -1},
                {0, ":10\r\n", -1},
            };
            assert_sum_reply("DBSIZE", neg_specs, 2, mux, ":7\r\n");

            SubSpec lf_specs[] = {
                {0, ":5\n", -1},
                {0, ":6\r\n", -1},
            };
            assert_sum_reply("DBSIZE", lf_specs, 2, mux, ":11\r\n");

            SubSpec max_specs[] = {
                {0, ":9223372036854775800\r\n", -1},
                {0, ":000000000000000000000007\r\n", -1},
            };
            assert_sum_reply("DBSIZE", max_specs, 2, mux, ":9223372036854775807\r\n");

            SubSpec min_specs[] = {
                {0, ":-9223372036854775808\r\n", -1},
                {0, ":0\r\n", -1},
            };
            assert_sum_reply("DBSIZE", min_specs, 2, mux, ":-9223372036854775808\r\n");
        }

        /* Unexpected / malformed non-integer replies must fail instead of being ignored as 0 */
        const char *bad_replies[] = {
            "+OK\r\n",
            "$3\r\nfoo\r\n",
            "*0\r\n",
            ":\r\n",
            ":-\r\n",
            ":+\r\n",
            ":12abc\r\n",
            ":42",
            ":1\r\n:2\r\n",
            ":9223372036854775808\r\n",
            ":-9223372036854775809\r\n",
        };
        for (size_t i = 0; i < sizeof(bad_replies) / sizeof(bad_replies[0]); i++) {
            SubSpec specs[] = {
                {0, ":10\r\n", -1},
                {0, bad_replies[i], -1},
            };
            assert_sum_reply("DBSIZE", specs, 2, mux, "-ERR fan-out backend error\r\n");
        }

        /* Error precedence: first failed sub wins between transport error and backend -ERR */
        {
            SubSpec transport_first[] = {
                {1, NULL, 0},
                {0, "-ERR later backend error\r\n", -1},
            };
            assert_sum_reply("DBSIZE", transport_first, 2, mux, "-ERR fan-out backend error\r\n");

            SubSpec backend_first[] = {
                {0, "-ERR earlier backend error\r\n", -1},
                {1, NULL, 0},
            };
            assert_sum_reply("DBSIZE", backend_first, 2, mux, "-ERR earlier backend error\r\n");

            /* Backend error beats malformed reply on another sub */
            SubSpec malformed_then_err[] = {
                {0, "+OK\r\n", -1},
                {0, "-ERR custom backend failure\r\n", -1},
            };
            assert_sum_reply("DBSIZE", malformed_then_err, 2, mux, "-ERR custom backend failure\r\n");
        }

        /* Both positive and negative sum overflow must fail instead of wrapping */
        {
            SubSpec pos_overflow[] = {
                {0, ":9223372036854775807\r\n", -1},
                {0, ":1\r\n", -1},
            };
            assert_sum_reply("DBSIZE", pos_overflow, 2, mux, "-ERR fan-out backend error\r\n");

            SubSpec neg_overflow[] = {
                {0, ":-9223372036854775808\r\n", -1},
                {0, ":-1\r\n", -1},
            };
            assert_sum_reply("DBSIZE", neg_overflow, 2, mux, "-ERR fan-out backend error\r\n");
        }

        /* fanout_first_error empty-buffer protection also covers MGET */
        {
            SubSpec mget_empty[] = {
                {0, "*1\r\n$1\r\na\r\n", -1},
                {0, "", 0},
            };
            g_test_client.wbuf_len = 0;
            g_test_client.wbuf_off = 0;
            g_test_client.state = CS_READING_HDR;
            FanoutCtx *ctx = make_ctx("MGET", mget_empty, 2, mux);
            ctx->total_keys = 2;
            ctx->mget_sub = calloc(2, sizeof(int));
            ctx->mget_pos = calloc(2, sizeof(int));
            TEST_CHECK(ctx->mget_sub && ctx->mget_pos, "alloc mget maps");
            ctx->mget_sub[0] = 0;
            ctx->mget_sub[1] = 1;
            fanout_aggregate_and_reply(&g_test_worker, ctx);
            check_reply("MGET", mux, "-ERR fan-out backend error\r\n");
        }
    }

    teardown_env();
    puts("Fan-out sum aggregation tests passed");
    return 0;
}
