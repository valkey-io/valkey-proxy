#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void run_bitmap_tests(const char *host, int port, int *pass, int *fail);
void run_blocking_tests(const char *host, int port, int *pass, int *fail);
void run_general_tests(const char *host, int port, int *pass, int *fail);
void run_client_io_tests(const char *host, int port, int *pass, int *fail);
void run_split_cmd_tests(const char *host, int port, int *pass, int *fail);
void run_script_tests(const char *host, int port, int *pass, int *fail);
void run_function_tests(const char *host, int port, int *pass, int *fail);
void run_string_tests(const char *host, int port, int *pass, int *fail);
void run_geospatial_tests(const char *host, int port, int *pass, int *fail);
void run_hash_tests(const char *host, int port, int *pass, int *fail);
void run_hyperloglog_tests(const char *host, int port, int *pass, int *fail);
void run_list_tests(const char *host, int port, int *pass, int *fail);
void run_set_tests(const char *host, int port, int *pass, int *fail);
void run_stream_tests(const char *host, int port, int *pass, int *fail);
void run_zset_tests(const char *host, int port, int *pass, int *fail);
void run_bloomfilter_tests(const char *host, int port, int *pass, int *fail);
void run_json_tests(const char *host, int port, int *pass, int *fail);
void run_pubsub_tests(const char *host, int port, int *pass, int *fail);
void run_transaction_tests(const char *host, int port, int *pass, int *fail);
void run_acl_tests(const char *host, int port, int *pass, int *fail);
void run_proxy_config_tests(const char *host, int port, int *pass, int *fail);
void run_resp3_tests(const char *host, int port, int *pass, int *fail);
void run_redirect_tests(const char *host, int port, int *pass, int *fail);
void run_search_tests(const char *host, int port, int *pass, int *fail);
void run_reported_tests(const char *host, int port, int *pass, int *fail);
void run_acl_cluster_tests(const char *host, int port, int *pass, int *fail);
void run_transaction_cluster_tests(const char *host, int port, int *pass, int *fail);
void run_resp3_cluster_tests(const char *host, int port, int *pass, int *fail);
void run_script_replica_tests(const char *host, int port, int *pass, int *fail);
void run_proxy_config_replica_tests(const char *host, int port, int *pass, int *fail);
void run_proxy_config_admin_tests(const char *host, int port, int *pass, int *fail);
int test_acl_fixture_setup(const char *seed);
void test_acl_fixture_teardown(void);
extern const char *g_test_acl_user;
int tls_client_init(const char *ca_file, const char *cert, const char *key);
void tls_client_add_proxy(const char *host, int port);

/* The default run's test groups, for --group (CI runs one group per step):
 *   base          everything that needs nothing but the proxy
 *   cluster       needs --cluster: real ACL users, direct node access, MOVED / ASK
 *   reported      needs --reported: the second proxy's reported_* overrides
 *   replica       needs --cluster and a cluster with replicas
 *   proxy-config  needs --cluster and a proxy whose proxy-config-admin-users /
 *                 proxy-config-readonly-users list the test users */
enum { TG_BASE = 1, TG_CLUSTER = 2, TG_REPORTED = 4, TG_REPLICA = 8, TG_PROXY_CONFIG = 16, TG_ALL = 31 };

static const struct {
    const char *name;
    int bit;
} test_groups[] = {{"base", TG_BASE},
                   {"cluster", TG_CLUSTER},
                   {"reported", TG_REPORTED},
                   {"replica", TG_REPLICA},
                   {"proxy-config", TG_PROXY_CONFIG}};

/* "base,cluster" -> TG_BASE | TG_CLUSTER; -1 for an unknown name. */
static int parse_groups(const char *list) {
    int mask = 0;
    char buf[128];
    snprintf(buf, sizeof(buf), "%s", list);
    for (char *save = NULL, *g = strtok_r(buf, ",", &save); g; g = strtok_r(NULL, ",", &save)) {
        size_t i;
        for (i = 0; i < sizeof(test_groups) / sizeof(test_groups[0]); i++)
            if (!strcmp(g, test_groups[i].name)) break;
        if (i == sizeof(test_groups) / sizeof(test_groups[0])) {
            fprintf(stderr, "Unknown test group: %s\n", g);
            return -1;
        }
        mask |= test_groups[i].bit;
    }
    return mask ? mask : -1;
}

static void usage(const char *prog) {
    fprintf(stderr,
            "Usage: %s [--bloomfilter] [--json] [--search] [--string] [--pubsub] [--transaction] [--proxy-config] "
            "[--redirect] "
            "[-h=<host>] [-p=<port>] [--cluster=<host:port>] [--reported=<host:port>] [--tls-ca=<file>] "
            "[--group=<group>[,...]]\n",
            prog);
    fprintf(stderr, "  -h=<host>      proxy IP address (default: 127.0.0.1)\n");
    fprintf(stderr, "  -p=<port>      proxy port      (default: 7777)\n");
    fprintf(stderr, "  --cluster=<host:port>  a backend cluster node: creates temporary ACL users\n"
                    "                 on every node for the AUTH / HELLO AUTH tests, deletes\n"
                    "                 them afterwards (without it those tests SKIP)\n");
    fprintf(stderr, "  --reported=<host:port>  a second proxy whose config sets reported-version 8.0.2,\n"
                    "                 reported-role replica and reported-modules search:10002,json:\n"
                    "                 checks HELLO and INFO report the overrides (without it they SKIP)\n");
    fprintf(stderr, "  --tls-ca=<file>  connect to the proxies (not to --cluster's nodes) over TLS and\n"
                    "                 check their certificate against this CA; needs run-test and\n"
                    "                 the proxies built with BUILD_TLS=yes\n"
                    "  --tls-cert=<file> --tls-key=<file>  client certificate to show the proxies;\n"
                    "                 needed unless they run with tls-auth-clients no or optional\n"
                    "                 (the tests expect yes, and optional on the --reported one)\n");
    fprintf(stderr, "  --group=<group>[,<group>...]  run only these groups of the default suites\n"
                    "                 (default: all of them):\n"
                    "                   base          needs nothing but the proxy\n"
                    "                   cluster       needs --cluster (ACL users, direct node access,\n"
                    "                                 MOVED / ASK)\n"
                    "                   reported      needs --reported\n"
                    "                   replica       needs --cluster and a cluster with replicas\n"
                    "                   proxy-config  needs --cluster and a proxy started with\n"
                    "                                 proxy-config-admin-users tc-proxy-acl and\n"
                    "                                 proxy-config-readonly-users tc-proxy-acl-ro\n");
    fprintf(stderr, "  --bloomfilter  run Bloom Filter module tests only\n");
    fprintf(stderr, "  --json         run JSON module tests only\n");
    fprintf(stderr, "  --search       run Search (FT.*) module tests only\n");
    fprintf(stderr, "  --string       run String tests only\n");
    fprintf(stderr, "  --pubsub       run Pub/Sub tests only\n");
    fprintf(stderr, "  --transaction  run transaction (MULTI / EXEC / WATCH) tests only\n");
    fprintf(stderr, "  --proxy-config run PROXY CONFIG (GET / SET / SAVE / HELP) tests only\n");
    fprintf(stderr, "  --redirect     run MOVED / ASK tests only (migrates a slot: needs --cluster;\n"
                    "                 also part of the default suites)\n");
    fprintf(stderr, "  (any of the suite options above runs only the selected suites, not the defaults)\n");
}

int main(int argc, char *argv[]) {
    char host[64] = "127.0.0.1";
    int port = 7777;
    int run_bloomfilter = 0;
    int run_json = 0;
    int run_search = 0;
    int run_string = 0;
    int run_pubsub = 0;
    int run_transaction = 0;
    int run_proxy_config = 0;
    int run_redirect = 0;
    int run_defaults = 1;
    char cluster_seed[128] = "";
    char reported_host[64] = "";
    char tls_ca[256] = "", tls_cert[256] = "", tls_key[256] = "";
    int reported_port = 0;
    int groups = TG_ALL;

    for (int i = 1; i < argc; i++) {
        if (sscanf(argv[i], "-h=%63s", host) == 1) continue;
        if (sscanf(argv[i], "-p=%d", &port) == 1) continue;
        if (sscanf(argv[i], "--cluster=%127s", cluster_seed) == 1) continue;
        if (sscanf(argv[i], "--reported=%63[^:]:%d", reported_host, &reported_port) == 2) continue;
        if (sscanf(argv[i], "--tls-ca=%255s", tls_ca) == 1) continue;
        if (sscanf(argv[i], "--tls-cert=%255s", tls_cert) == 1) continue;
        if (sscanf(argv[i], "--tls-key=%255s", tls_key) == 1) continue;
        if (!strncmp(argv[i], "--group=", 8)) {
            groups = parse_groups(argv[i] + 8);
            if (groups < 0) {
                usage(argv[0]);
                return 1;
            }
            continue;
        }
        if (strcmp(argv[i], "--bloomfilter") == 0) {
            run_bloomfilter = 1;
            run_defaults = 0;
            continue;
        }
        if (strcmp(argv[i], "--json") == 0) {
            run_json = 1;
            run_defaults = 0;
            continue;
        }
        if (strcmp(argv[i], "--search") == 0) {
            run_search = 1;
            run_defaults = 0;
            continue;
        }
        if (strcmp(argv[i], "--string") == 0) {
            run_string = 1;
            run_defaults = 0;
            continue;
        }
        if (strcmp(argv[i], "--pubsub") == 0) {
            run_pubsub = 1;
            run_defaults = 0;
            continue;
        }
        if (strcmp(argv[i], "--transaction") == 0) {
            run_transaction = 1;
            run_defaults = 0;
            continue;
        }
        if (strcmp(argv[i], "--proxy-config") == 0) {
            run_proxy_config = 1;
            run_defaults = 0;
            continue;
        }
        if (strcmp(argv[i], "--redirect") == 0) {
            run_redirect = 1;
            run_defaults = 0;
            continue;
        }
        fprintf(stderr, "Unknown argument: %s\n", argv[i]);
        usage(argv[0]);
        return 1;
    }

    if (tls_ca[0]) {
        if (tls_client_init(tls_ca, tls_cert, tls_key) < 0) return 1;
        tls_client_add_proxy(host, port);
        if (reported_port) tls_client_add_proxy(reported_host, reported_port);
    }

    printf("Running integration tests against proxy %s:%d%s\n", host, port, tls_ca[0] ? " (TLS)" : "");

    if (cluster_seed[0] && test_acl_fixture_setup(cluster_seed) < 0)
        fprintf(stderr, "warning: ACL fixture unavailable, AUTH-as-real-user tests will SKIP\n");

    int pass = 0, fail = 0;
    int p0, f0;

#define RUN_SUITE(name, fn)                                                  \
    do {                                                                     \
        p0 = pass;                                                           \
        f0 = fail;                                                           \
        fn(host, port, &pass, &fail);                                        \
        printf("  Summary: Passed: %d, Failed: %d\n", pass - p0, fail - f0); \
    } while (0)

    if (run_defaults) {
        if (groups & TG_BASE) {
            RUN_SUITE("bitmap", run_bitmap_tests);
            RUN_SUITE("hash", run_hash_tests);
            RUN_SUITE("string", run_string_tests);
            RUN_SUITE("general", run_general_tests);
            RUN_SUITE("split_cmd", run_split_cmd_tests);
            RUN_SUITE("client_io", run_client_io_tests);
            RUN_SUITE("proxy_config", run_proxy_config_tests);
            RUN_SUITE("script", run_script_tests);
            RUN_SUITE("function", run_function_tests);
            RUN_SUITE("geospatial", run_geospatial_tests);
            RUN_SUITE("hyperloglog", run_hyperloglog_tests);
            RUN_SUITE("list", run_list_tests);
            RUN_SUITE("set", run_set_tests);
            RUN_SUITE("stream", run_stream_tests);
            RUN_SUITE("zset", run_zset_tests);
            RUN_SUITE("blocking", run_blocking_tests);
            RUN_SUITE("pubsub", run_pubsub_tests);
            RUN_SUITE("transaction", run_transaction_tests);
            RUN_SUITE("acl", run_acl_tests);
        }
        if (groups & TG_CLUSTER) {
            RUN_SUITE("acl_cluster", run_acl_cluster_tests);
            RUN_SUITE("transaction_cluster", run_transaction_cluster_tests);
            /* Migrates a slot back and forth under the proxy (SKIPs without
             * --cluster); puts it back where it was. */
            RUN_SUITE("redirect", run_redirect_tests);
        }
        if (groups & TG_REPORTED) {
            if (reported_port) {
                p0 = pass;
                f0 = fail;
                run_reported_tests(reported_host, reported_port, &pass, &fail);
                printf("  Summary: Passed: %d, Failed: %d\n", pass - p0, fail - f0);
            } else
                printf("\n=== Reported Identity Tests ===\n  [SKIP] reported_* overrides (needs "
                       "--reported=<host:port>)\n");
        }
        if (groups & TG_REPLICA) {
            RUN_SUITE("script_replica", run_script_replica_tests);
            RUN_SUITE("proxy_config_replica", run_proxy_config_replica_tests);
        }
        if (groups & TG_PROXY_CONFIG) RUN_SUITE("proxy_config_admin", run_proxy_config_admin_tests);
        /* Must run last: these are the suites that actually trigger the
         * real "HELLO 3" backend probe, which flips a process-wide sticky
         * flag (g_backend_resp3_active) for the rest of the proxy's life --
         * every suite above gets to run against a proxy that has never seen
         * RESP3 at all, exactly like before this feature existed (but the
         * proxy-config group's CONFIG over RESP3, when it runs). */
        if (groups & TG_CLUSTER) RUN_SUITE("resp3_cluster", run_resp3_cluster_tests);
        if (groups & TG_BASE) RUN_SUITE("resp3", run_resp3_tests);
    }

    if (run_bloomfilter) {
        RUN_SUITE("bloomfilter", run_bloomfilter_tests);
    }

    if (run_json) {
        RUN_SUITE("json", run_json_tests);
    }

    if (run_search) {
        RUN_SUITE("search", run_search_tests);
    }

    if (run_string) {
        RUN_SUITE("string", run_string_tests);
    }

    if (run_pubsub) {
        RUN_SUITE("pubsub", run_pubsub_tests);
    }

    if (run_transaction) {
        RUN_SUITE("transaction", run_transaction_tests);
        RUN_SUITE("transaction_cluster", run_transaction_cluster_tests);
    }

    if (run_proxy_config) {
        RUN_SUITE("proxy_config", run_proxy_config_tests);
        RUN_SUITE("proxy_config_replica", run_proxy_config_replica_tests);
        RUN_SUITE("proxy_config_admin", run_proxy_config_admin_tests);
    }

    if (run_redirect) {
        RUN_SUITE("redirect", run_redirect_tests);
    }

    if (g_test_acl_user) test_acl_fixture_teardown();

    printf("\n========================================\n");
    printf("Total: Passed: %d, Failed: %d\n", pass, fail);
    printf("========================================\n");

    return (fail > 0) ? 1 : 0;
}
