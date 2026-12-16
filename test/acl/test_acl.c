#include "test_common.h"

#define SPREAD_KEYS 24

/* Sends "<cmd> <prefix>{t0}[ v0] ... <prefix>{t<n-1>}[ v<n-1>]": n keys in n
 * different slots, so several of them land on each node. last, if set,
 * replaces the final key. */
static int send_spread(int fd, const char *cmd, const char *prefix, int n, int with_vals, const char *last) {
    static char keys[SPREAD_KEYS][64], vals[SPREAD_KEYS][32];
    const char *args[1 + 2 * SPREAD_KEYS];
    int lens[1 + 2 * SPREAD_KEYS], argc = 0;
    args[argc] = cmd;
    lens[argc++] = (int)strlen(cmd);
    for (int i = 0; i < n; i++) {
        if (i == n - 1 && last)
            snprintf(keys[i], sizeof(keys[i]), "%s", last);
        else
            snprintf(keys[i], sizeof(keys[i]), "%s{t%d}", prefix, i);
        args[argc] = keys[i];
        lens[argc++] = (int)strlen(keys[i]);
        if (with_vals) {
            snprintf(vals[i], sizeof(vals[i]), "v%d", i);
            args[argc] = vals[i];
            lens[argc++] = (int)strlen(vals[i]);
        }
    }
    return resp_send_raw(fd, argc, args, lens);
}

/* The rest of an n-element MGET reply: 1 if element i is "v<i>". */
static int mget_values_ok(int fd, int n) {
    int ok = 1;
    char r[64], want[32];
    for (int i = 0; i < n; i++) {
        snprintf(want, sizeof(want), "v%d", i);
        if (!resp_next_str(fd, r, sizeof(r)) || strcmp(r, want) != 0) ok = 0;
    }
    return ok;
}

void run_acl_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== ACL Tests ===\n");

    int fd = proxy_connect(host, port);
    if (fd < 0) {
        printf("  [FAIL] Cannot connect to proxy at %s:%d\n", host, port);
        (*fail)++;
        return;
    }

    char r[1024];

    /* ── ACL HELP (forwarded to a backend node; on success the proxy
     * substitutes its own fixed 16-line help array) ────────────────────── */
    static const char *help_lines[] = {
        "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CAT [<category>]",
        "    List all commands that belong to <category>, or all command categories",
        "    when no category is specified.",
        "DRYRUN <username> <command> [<arg> ...]",
        "    Returns whether the user can execute the given command without executing the command.",
        "GETUSER <username>",
        "    Get the user's details.",
        "LIST",
        "    Show users details in config file format.",
        "USERS",
        "    List all the registered usernames.",
        "WHOAMI",
        "    Return the current connection username.",
        "HELP",
        "    Print this help.",
    };
    proxy_cmd(fd, r, sizeof(r), 2, "ACL", "HELP");
    CHECK(strcmp(r, "*16") == 0, "ACL HELP: returns the 16-line help array", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        int matched = 1;
        for (int i = 0; i < n; i++) {
            resp_next_str(fd, r, sizeof(r));
            if (i >= (int)(sizeof(help_lines) / sizeof(help_lines[0])) || strcmp(r, help_lines[i]) != 0) matched = 0;
        }
        CHECK(matched, "ACL HELP: help text matches the expected fixed lines", pass, fail);
    }

    /* ── ACL LIST — forwarded verbatim, one entry per configured user ───── */
    proxy_cmd(fd, r, sizeof(r), 2, "ACL", "LIST");
    CHECK(r[0] == '*', "ACL LIST: returns an array", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── ACL USERS — forwarded verbatim, list of usernames ───────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "ACL", "USERS");
    CHECK(r[0] == '*', "ACL USERS: returns an array", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── ACL WHOAMI — forwarded verbatim; proxy's backend connections use
     * the default identity, so this must read back "default". ──────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, "default") == 0, "ACL WHOAMI: reports the default identity", pass, fail);

    /* ── ACL GETUSER default — forwarded verbatim ────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "ACL", "GETUSER", "default");
    CHECK(r[0] == '*', "ACL GETUSER default: returns the user's details as an array", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── ACL DRYRUN default GET <key> — forwarded verbatim; the default
     * user can run any command, so this must succeed. ──────────────────── */
    proxy_cmd(fd, r, sizeof(r), 5, "ACL", "DRYRUN", "default", "GET", "tc:acl:dryrun");
    CHECK(strcmp(r, "+OK") == 0, "ACL DRYRUN default GET: reports the command is allowed", pass, fail);

    /* ── ACL CAT [category] — answered by the proxy from its built-in table
     * (src/acl_cat_data.h), listing only commands the proxy supports. ──── */
    proxy_cmd(fd, r, sizeof(r), 2, "ACL", "CAT");
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "ACL CAT: returns the category list", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1), has_string = 0, has_connection = 0;
        for (int i = 0; i < n; i++) {
            resp_next_str(fd, r, sizeof(r));
            if (!strcmp(r, "string")) has_string = 1;
            if (!strcmp(r, "connection")) has_connection = 1;
        }
        CHECK(has_string && has_connection, "ACL CAT: lists the string and connection categories", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 3, "ACL", "CAT", "StrInG");
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "ACL CAT StrInG: category name is case-insensitive", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1), has_get = 0, has_set = 0;
        for (int i = 0; i < n; i++) {
            resp_next_str(fd, r, sizeof(r));
            if (!strcmp(r, "get")) has_get = 1;
            if (!strcmp(r, "set")) has_set = 1;
        }
        CHECK(has_get && has_set, "ACL CAT string: lists get and set", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 3, "ACL", "CAT", "pathhash");
    CHECK(r[0] == '*' && atoi(r + 1) == 12, "ACL CAT pathhash: all 12 PH* commands", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1), has_phget = 0, has_phset = 0;
        for (int i = 0; i < n; i++) {
            resp_next_str(fd, r, sizeof(r));
            if (!strcmp(r, "phget")) has_phget = 1;
            if (!strcmp(r, "phset")) has_phset = 1;
        }
        CHECK(has_phget && has_phset, "ACL CAT pathhash: lists phget and phset", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 3, "ACL", "CAT", "search");
    CHECK(r[0] == '*' && atoi(r + 1) == 8, "ACL CAT search: all 8 supported FT.* commands", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1), has_hybrid = 0, has_cursor = 0;
        for (int i = 0; i < n; i++) {
            resp_next_str(fd, r, sizeof(r));
            if (!strcmp(r, "FT.HYBRID")) has_hybrid = 1;
            if (!strcmp(r, "FT.CURSOR")) has_cursor = 1;
        }
        CHECK(has_hybrid && has_cursor, "ACL CAT search: lists FT.HYBRID and FT.CURSOR", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 3, "ACL", "CAT", "admin");
    CHECK(r[0] == '*', "ACL CAT admin: returns an array", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1), has_unsupported = 0, has_supported = 0;
        for (int i = 0; i < n; i++) {
            resp_next_str(fd, r, sizeof(r));
            if (!strcmp(r, "acl|setuser") || !strcmp(r, "client|kill")) has_unsupported = 1;
            if (!strcmp(r, "acl|list")) has_supported = 1;
        }
        CHECK(has_supported && !has_unsupported,
              "ACL CAT admin: lists acl|list but not unsupported acl|setuser / client|kill", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 3, "ACL", "CAT", "tc-nosuchcat");
    CHECK(strcmp(r, "-ERR Unknown category 'tc-nosuchcat'") == 0, "ACL CAT unknown category: -ERR Unknown category",
          pass, fail);
    proxy_cmd(fd, r, sizeof(r), 4, "ACL", "CAT", "string", "extra");
    CHECK(r[0] == '-' && strstr(r, "wrong number of arguments") != NULL, "ACL CAT with 2 arguments: rejected", pass,
          fail);
    proxy_cmd(fd, r, sizeof(r), 2, "PING", "tc-after-acl-cat");
    CHECK(strcmp(r, "tc-after-acl-cat") == 0, "ACL CAT: connection still in sync afterwards", pass, fail);

    /* ── unsupported ACL subcommand — must be rejected locally by the
     * proxy, without ever reaching a backend node. ─────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "ACL", "SETUSER");
    CHECK(r[0] == '-' && strstr(r, "unknown ACL subcommand") != NULL,
          "ACL SETUSER: unsupported subcommand rejected locally", pass, fail);

    /* ── bare ACL (no subcommand) — must be rejected with an error ───────── */
    proxy_cmd(fd, r, sizeof(r), 1, "ACL");
    CHECK(r[0] == '-', "ACL: missing subcommand is rejected", pass, fail);

    /* ── AUTH: argument handling and the default identity (never checked
     * against the backend, which is assumed nopass) ────────────────────── */
    int fa = proxy_connect(host, port);
    proxy_cmd(fa, r, sizeof(r), 3, "AUTH", "tc-nosuchuser", "badpass");
    CHECK(strncmp(r, "-WRONGPASS", 10) == 0, "AUTH bad credentials: backend -WRONGPASS relayed", pass, fail);
    proxy_cmd(fa, r, sizeof(r), 4, "AUTH", "a", "b", "c");
    CHECK(r[0] == '-' && strstr(r, "wrong number of arguments") != NULL,
          "AUTH with 3 arguments: wrong number of arguments", pass, fail);
    proxy_cmd(fa, r, sizeof(r), 2, "AUTH", "anything");
    CHECK(strcmp(r, "+OK") == 0, "AUTH <password>: accepted as the default user", pass, fail);
    proxy_cmd(fa, r, sizeof(r), 3, "AUTH", "default", "anything");
    CHECK(strcmp(r, "+OK") == 0, "AUTH default <password>: accepted", pass, fail);
    proxy_cmd(fa, r, sizeof(r), 2, "ACL", "WHOAMI");
    CHECK(strcmp(r, "default") == 0, "AUTH default: ACL WHOAMI is default", pass, fail);
    close(fa);
}

/* The ACL tests that need run-test's --cluster: real non-default users,
 * created on the backend by test/acl/acl_fixture.c (run-test --group=cluster). */
void run_acl_cluster_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== ACL Tests (--cluster) ===\n");

    int fa = proxy_connect(host, port);
    if (fa < 0) {
        printf("  [FAIL] Cannot connect to proxy at %s:%d\n", host, port);
        (*fail)++;
        return;
    }
    char r[1024];
    char big[4096];
    /* A failed AUTH with a longer user name first, as run_acl_tests() leaves
     * behind: the CLIENT INFO check below guards against it leaking into
     * the new name. */
    proxy_cmd(fa, r, sizeof(r), 3, "AUTH", "tc-nosuchuser", "badpass");

    /* ── AUTH as a real non-default user: business commands must run as
     * that user on its own ACL connections, not on the shared pools. ──── */
    if (g_test_acl_user) {
        proxy_cmd(fa, r, sizeof(r), 3, "AUTH", g_test_acl_user, g_test_acl_pass);
        CHECK(strcmp(r, "+OK") == 0, "AUTH user pass: +OK", pass, fail);
        proxy_cmd(fa, r, sizeof(r), 2, "ACL", "WHOAMI");
        CHECK(strcmp(r, g_test_acl_user) == 0, "AUTH user pass: ACL WHOAMI reports the user", pass, fail);
        proxy_cmd(fa, big, sizeof(big), 2, "CLIENT", "INFO");
        {
            char want[128];
            snprintf(want, sizeof(want), "user=%s ", g_test_acl_user);
            /* The earlier failed "AUTH tc-nosuchuser ..." left a longer name
             * behind in the proxy's buffer: this also guards against it
             * leaking into the new one (e.g. "user=tc-proxy-aclr"). */
            CHECK(strstr(big, want) != NULL, "AUTH user pass: CLIENT INFO shows exactly the user", pass, fail);
        }
        proxy_cmd(fa, r, sizeof(r), 3, "SET", "tc:acl:auth", "v-auth");
        CHECK(strcmp(r, "+OK") == 0, "AUTH user pass: SET as the user", pass, fail);
        proxy_cmd(fa, r, sizeof(r), 2, "GET", "tc:acl:auth");
        CHECK(strcmp(r, "v-auth") == 0, "AUTH user pass: GET as the user", pass, fail);

        /* Existing AUTH semantics: a failed AUTH drops the client back to
         * the default identity (HELLO ... AUTH instead keeps the current
         * user -- see the resp3 suite). */
        proxy_cmd(fa, r, sizeof(r), 3, "AUTH", g_test_acl_user, "tc-wrong-pass");
        CHECK(strncmp(r, "-WRONGPASS", 10) == 0, "AUTH wrong password: -WRONGPASS", pass, fail);
        proxy_cmd(fa, r, sizeof(r), 2, "ACL", "WHOAMI");
        CHECK(strcmp(r, "default") == 0, "failed AUTH: back to the default identity", pass, fail);

        proxy_cmd(fa, r, sizeof(r), 3, "AUTH", g_test_acl_ro_user, g_test_acl_ro_pass);
        CHECK(strcmp(r, "+OK") == 0, "AUTH read-only user: +OK", pass, fail);
        proxy_cmd(fa, r, sizeof(r), 2, "GET", "tc:acl:auth");
        CHECK(strcmp(r, "v-auth") == 0, "AUTH read-only user: GET allowed", pass, fail);
        proxy_cmd(fa, r, sizeof(r), 3, "SET", "tc:acl:auth", "v-denied");
        CHECK(strncmp(r, "-NOPERM", 7) == 0, "AUTH read-only user: SET is -NOPERM (runs as that user, not default)",
              pass, fail);
        /* ACL CAT never reaches a backend, so even a restricted user gets it. */
        proxy_cmd(fa, r, sizeof(r), 3, "ACL", "CAT", "string");
        CHECK(r[0] == '*' && atoi(r + 1) > 0, "AUTH read-only user: ACL CAT answered by the proxy", pass, fail);
        if (r[0] == '*') {
            int n = atoi(r + 1);
            for (int i = 0; i < n; i++) resp_skip_reply(fa);
        }

        proxy_cmd(fa, r, sizeof(r), 3, "AUTH", "default", "x");
        CHECK(strcmp(r, "+OK") == 0, "AUTH default after a real user: +OK", pass, fail);
        proxy_cmd(fa, r, sizeof(r), 2, "DEL", "tc:acl:auth");
        CHECK(strcmp(r, ":1") == 0, "AUTH default: write allowed again on the shared pools", pass, fail);
    } else {
        SKIP("AUTH as a real ACL user");
    }
    close(fa);

    /* ── CLIENT LIST needs its own permission, which Valkey decides for a
     * logged-in user, as on Valkey. PROXY POOLS, PROXY INFO and INFO aren't
     * @admin, so they aren't checked. ──────────────────────────────────── */
    if (g_test_acl_user) {
        const int cap = 1 << 20;
        char *big2 = malloc((size_t)cap);
        int fn = proxy_connect(host, port);
        proxy_cmd(fn, r, sizeof(r), 3, "AUTH", g_test_acl_noadmin_user, g_test_acl_noadmin_pass);
        CHECK(strcmp(r, "+OK") == 0, "admin check: AUTH user without @admin", pass, fail);
        proxy_cmd(fn, r, sizeof(r), 2, "CLIENT", "LIST");
        CHECK(strncmp(r, "-NOPERM", 7) == 0 && strstr(r, "'client|list'"),
              "admin check: CLIENT LIST without @admin is -NOPERM", pass, fail);
        /* The probe's reply was used up. ACL WHOAMI goes on the probe's own
         * connection (the first master's), so a leftover reply would show. */
        proxy_cmd(fn, r, sizeof(r), 2, "ACL", "WHOAMI");
        CHECK(strcmp(r, g_test_acl_noadmin_user) == 0, "admin check: ACL WHOAMI in step after -NOPERM", pass, fail);
        proxy_cmd(fn, r, sizeof(r), 3, "SET", "tc:acl:admin", "v-admin");
        CHECK(strcmp(r, "+OK") == 0, "admin check: SET as the user after -NOPERM", pass, fail);
        proxy_cmd(fn, r, sizeof(r), 2, "GET", "tc:acl:admin");
        CHECK(strcmp(r, "v-admin") == 0, "admin check: GET as the user after -NOPERM", pass, fail);
        /* CLIENT KILL is checked on its own, refused the same way. */
        proxy_cmd(fn, r, sizeof(r), 4, "CLIENT", "KILL", "ID", "1");
        CHECK(strncmp(r, "-NOPERM", 7) == 0 && strstr(r, "'client|kill'"),
              "admin check: CLIENT KILL without @admin is -NOPERM", pass, fail);
        proxy_cmd(fn, r, sizeof(r), 2, "ACL", "WHOAMI");
        CHECK(strcmp(r, g_test_acl_noadmin_user) == 0, "admin check: ACL WHOAMI in step after CLIENT KILL -NOPERM",
              pass, fail);
        /* From the cache this time. */
        proxy_cmd(fn, r, sizeof(r), 2, "CLIENT", "LIST");
        CHECK(strncmp(r, "-NOPERM", 7) == 0 && strstr(r, "'client|list'"),
              "admin check: CLIENT LIST without @admin is -NOPERM again", pass, fail);
        int n = big2 ? resp_send_raw_reply(fn, big2, cap, 2, "PROXY", "POOLS") : -1;
        CHECK(n > 0 && big2[0] != '-' && strstr(big2, "# Pools"), "admin check: PROXY POOLS isn't checked", pass, fail);
        n = big2 ? resp_send_raw_reply(fn, big2, cap, 3, "PROXY", "INFO", "server") : -1;
        CHECK(n > 0 && big2[0] != '-' && strstr(big2, "# Server"), "admin check: PROXY INFO isn't checked", pass, fail);
        n = big2 ? resp_send_raw_reply(fn, big2, cap, 2, "INFO", "pools") : -1;
        CHECK(n > 0 && big2[0] == '$' && strstr(big2, "# Pools"), "admin check: INFO pools isn't checked", pass, fail);
        proxy_cmd(fn, r, sizeof(r), 2, "DEL", "tc:acl:admin");
        CHECK(strcmp(r, ":1") == 0, "admin check: DEL as the user", pass, fail);
        /* AUTH default goes back to the default identity, which isn't checked. */
        proxy_cmd(fn, r, sizeof(r), 3, "AUTH", "default", "x");
        n = big2 ? resp_send_raw_reply(fn, big2, cap, 2, "CLIENT", "LIST") : -1;
        CHECK(n > 0 && big2[0] == '$' && strstr(big2, "user=default"), "admin check: default identity isn't checked",
              pass, fail);
        close(fn);

        const char *ok_users[2][2] = {{g_test_acl_user, g_test_acl_pass}, {g_test_acl_cl_user, g_test_acl_cl_pass}};
        const char *ok_labels[2] = {"+@all", "only +client|list"};
        for (int u = 0; u < 2; u++) {
            char label[128], want[128];
            snprintf(want, sizeof(want), "user=%s ", ok_users[u][0]);
            int fo = proxy_connect(host, port);
            proxy_cmd(fo, r, sizeof(r), 3, "AUTH", ok_users[u][0], ok_users[u][1]);
            snprintf(label, sizeof(label), "admin check: AUTH user with %s", ok_labels[u]);
            CHECK(strcmp(r, "+OK") == 0, label, pass, fail);
            n = big2 ? resp_send_raw_reply(fo, big2, cap, 2, "CLIENT", "LIST") : -1;
            snprintf(label, sizeof(label), "admin check: CLIENT LIST allowed with %s", ok_labels[u]);
            CHECK(n > 0 && big2[0] == '$' && strstr(big2, want), label, pass, fail);
            /* ACL WHOAMI right after, on the probe's own connection: the
             * probe's reply didn't leak into it. The CLIENT LIST-only user
             * gets Valkey's own -NOPERM. */
            proxy_cmd(fo, r, sizeof(r), 2, "ACL", "WHOAMI");
            snprintf(label, sizeof(label), "admin check: ACL WHOAMI in step after the probe, with %s", ok_labels[u]);
            CHECK(u == 0 ? strcmp(r, ok_users[u][0]) == 0
                         : strncmp(r, "-NOPERM", 7) == 0 && strstr(r, "'acl|whoami'") != NULL,
                  label, pass, fail);
            /* Pipelined, from the cache, so a reply out of order would show. */
            const char *pipe2 = "*2\r\n$6\r\nCLIENT\r\n$4\r\nLIST\r\n*2\r\n$3\r\nACL\r\n$6\r\nWHOAMI\r\n";
            ssize_t wr = write(fo, pipe2, strlen(pipe2));
            (void)wr;
            int got = big2 ? resp_next_str(fo, big2, cap) != NULL : 0;
            snprintf(label, sizeof(label), "admin check: pipelined CLIENT LIST allowed with %s", ok_labels[u]);
            CHECK(got && strstr(big2, want), label, pass, fail);
            got = resp_next_str(fo, r, sizeof(r)) != NULL;
            snprintf(label, sizeof(label), "admin check: a pipelined ACL WHOAMI after it, with %s", ok_labels[u]);
            CHECK(got && (u == 0 ? strcmp(r, ok_users[u][0]) == 0 : strstr(r, "'acl|whoami'") != NULL), label, pass,
                  fail);
            /* CLIENT KILL: the +@all user may run it, the CLIENT LIST-only
             * user may not (each subcommand is probed on its own). */
            proxy_cmd(fo, r, sizeof(r), 4, "CLIENT", "KILL", "ID", "9223372036854775807");
            snprintf(label, sizeof(label), "admin check: CLIENT KILL with %s", ok_labels[u]);
            CHECK(u == 0 ? strcmp(r, ":0") == 0 : strncmp(r, "-NOPERM", 7) == 0 && strstr(r, "'client|kill'") != NULL,
                  label, pass, fail);
            if (u == 0) {
                /* ... and it kills another client of the proxy. */
                int fv = proxy_connect(host, port);
                proxy_cmd(fv, r, sizeof(r), 2, "CLIENT", "ID");
                char vid[32];
                snprintf(vid, sizeof(vid), "%s", r + 1);
                proxy_cmd(fo, r, sizeof(r), 4, "CLIENT", "KILL", "ID", vid);
                CHECK(strcmp(r, ":1") == 0, "admin check: CLIENT KILL ID kills a client, with +@all", pass, fail);
                close(fv);
            }
            /* The CLIENT LIST-only user still lists, from the cache. */
            n = big2 ? resp_send_raw_reply(fo, big2, cap, 2, "CLIENT", "LIST") : -1;
            snprintf(label, sizeof(label), "admin check: CLIENT LIST still allowed after CLIENT KILL, with %s",
                     ok_labels[u]);
            CHECK(n > 0 && big2[0] == '$' && strstr(big2, want), label, pass, fail);
            close(fo);
        }

        /* The backend closes the user's idle connection (timeout, restart):
         * the probe finds it closed. CLIENT LIST fails, nothing is cached,
         * and the next probe opens a new connection. */
        int fk = proxy_connect(host, port);
        proxy_cmd(fk, r, sizeof(r), 3, "AUTH", g_test_acl_kill_user, g_test_acl_kill_pass);
        CHECK(strcmp(r, "+OK") == 0, "admin check: AUTH user whose connection gets closed", pass, fail);
        test_acl_fixture_kill_user(g_test_acl_kill_user);
        proxy_cmd(fk, r, sizeof(r), 2, "CLIENT", "LIST");
        CHECK(strncmp(r, "-ERR backend connection", 23) == 0,
              "admin check: CLIENT LIST on a closed connection fails just the command", pass, fail);
        /* Pipelined with an ACL WHOAMI on the same connection, so input
         * buffered during the probe is read once it's done, and a reply out
         * of order would show. */
        const char *pipe3 = "*2\r\n$6\r\nCLIENT\r\n$4\r\nLIST\r\n*2\r\n$3\r\nACL\r\n$6\r\nWHOAMI\r\n";
        int okw = write(fk, pipe3, strlen(pipe3)) == (ssize_t)strlen(pipe3);
        int got = okw && big2 && resp_next_str(fk, big2, cap) != NULL;
        CHECK(got && strstr(big2, "user=tc-proxy-acl-kill "),
              "admin check: the next CLIENT LIST probes on a new connection", pass, fail);
        got = okw && resp_next_str(fk, r, sizeof(r)) != NULL;
        CHECK(got && strcmp(r, g_test_acl_kill_user) == 0, "admin check: a pipelined ACL WHOAMI after that probe", pass,
              fail);
        close(fk);
        free(big2);
    } else {
        SKIP("admin check for CLIENT LIST");
    }

    /* ── Every command a logged-in user sends to a backend runs as that user,
     * as on Valkey: cross-slot fan-outs (pipelined on the user's one
     * connection per node), every-primary fan-outs, keyless commands and
     * subscriptions included. ──────────────────────────────────────────── */
    if (g_test_acl_scope_user) {
        const int n = SPREAD_KEYS;
        int fs = proxy_connect(host, port);
        proxy_cmd(fs, r, sizeof(r), 3, "AUTH", g_test_acl_scope_user, g_test_acl_scope_pass);
        CHECK(strcmp(r, "+OK") == 0, "ACL scope: AUTH user limited to allow:*", pass, fail);

        int sent = send_spread(fs, "MSET", "allow:", n, 1, NULL) == 0;
        CHECK(sent && resp_next_str(fs, r, sizeof(r)) && strcmp(r, "+OK") == 0,
              "ACL scope: cross-slot MSET of allowed keys", pass, fail);
        sent = send_spread(fs, "MGET", "allow:", n, 0, NULL) == 0;
        int got = sent && resp_next_str(fs, r, sizeof(r)) && r[0] == '*' && atoi(r + 1) == n;
        CHECK(got && mget_values_ok(fs, n), "ACL scope: cross-slot MGET of allowed keys, replies in order", pass, fail);
        sent = send_spread(fs, "MGET", "allow:", n, 0, "deny:{t0}") == 0;
        got = sent && resp_next_str(fs, r, sizeof(r)) != NULL;
        CHECK(got && strncmp(r, "-NOPERM", 7) == 0, "ACL scope: cross-slot MGET with one denied key is -NOPERM", pass,
              fail);
        if (got && r[0] == '*') /* not refused: read the values, to stay in step */
            for (int i = 0; i < n; i++) resp_skip_reply(fs);
        proxy_cmd(fs, r, sizeof(r), 2, "ACL", "WHOAMI");
        CHECK(strcmp(r, g_test_acl_scope_user) == 0, "ACL scope: in step after the -NOPERM fan-out", pass, fail);

        proxy_cmd(fs, r, sizeof(r), 2, "KEYS", "allow:*");
        CHECK(strncmp(r, "-NOPERM", 7) == 0, "ACL scope: KEYS (every primary) is -NOPERM", pass, fail);
        if (r[0] == '*')
            for (int i = atoi(r + 1); i > 0; i--) resp_skip_reply(fs);
        proxy_cmd(fs, r, sizeof(r), 1, "DBSIZE");
        CHECK(r[0] == ':' && atoi(r + 1) >= n, "ACL scope: DBSIZE (every primary) allowed", pass, fail);
        proxy_cmd(fs, r, sizeof(r), 6, "SCAN", "0", "MATCH", "allow:*", "COUNT", "1000");
        CHECK(strcmp(r, "*2") == 0, "ACL scope: SCAN (every primary) allowed", pass, fail);
        if (r[0] == '*') {
            resp_skip_reply(fs);
            resp_skip_reply(fs);
        }
        proxy_cmd(fs, r, sizeof(r), 3, "CONFIG", "GET", "maxmemory");
        if (strstr(r, "disabled") || strstr(r, "config-command-enable")) {
            printf("  [SKIP] ACL scope: CONFIG GET (CONFIG is disabled on this proxy)\n");
        } else {
            CHECK(strncmp(r, "-NOPERM", 7) == 0, "ACL scope: CONFIG GET (primaries and replicas) is -NOPERM", pass,
                  fail);
            if (r[0] == '*')
                for (int i = atoi(r + 1); i > 0; i--) resp_skip_reply(fs);
        }
        proxy_cmd(fs, r, sizeof(r), 3, "PUBLISH", "deny:ch", "x");
        CHECK(strncmp(r, "-NOPERM", 7) == 0, "ACL scope: PUBLISH to a denied channel is -NOPERM", pass, fail);
        proxy_cmd(fs, r, sizeof(r), 3, "PUBLISH", "allow:ch", "x");
        CHECK(r[0] == ':', "ACL scope: PUBLISH to an allowed channel", pass, fail);

        sent = send_spread(fs, "DEL", "allow:", n, 0, NULL) == 0;
        got = sent && resp_next_str(fs, r, sizeof(r)) != NULL;
        CHECK(got && strcmp(r, ":24") == 0, "ACL scope: cross-slot DEL of allowed keys", pass, fail);

        /* Subscriptions: the subscription connection logs in as the user. */
        int fsub = proxy_connect(host, port);
        proxy_cmd(fsub, r, sizeof(r), 3, "AUTH", g_test_acl_scope_user, g_test_acl_scope_pass);
        proxy_cmd(fsub, r, sizeof(r), 2, "SUBSCRIBE", "deny:ch");
        CHECK(strncmp(r, "-NOPERM", 7) == 0, "ACL scope: SUBSCRIBE to a denied channel is -NOPERM", pass, fail);
        if (r[0] == '*') /* subscribed after all: read the rest of the confirmation */
            for (int i = 0; i < 3; i++) resp_skip_reply(fsub);
        proxy_cmd(fsub, r, sizeof(r), 2, "SUBSCRIBE", "allow:ch");
        got = r[0] == '*';
        char kind[64] = "", chan[64] = "";
        if (got) {
            resp_next_str(fsub, kind, sizeof(kind));
            resp_next_str(fsub, chan, sizeof(chan));
            resp_next_str(fsub, r, sizeof(r));
        }
        CHECK(got && strcmp(kind, "subscribe") == 0 && strcmp(chan, "allow:ch") == 0,
              "ACL scope: SUBSCRIBE to an allowed channel", pass, fail);
        /* In a cluster PUBLISH counts only the receiving node's own
         * subscribers, which needn't include this one: just an integer. */
        proxy_cmd(fs, r, sizeof(r), 3, "PUBLISH", "allow:ch", "hello");
        CHECK(r[0] == ':', "ACL scope: PUBLISH to the user's subscribed channel", pass, fail);
        got = resp_next_str(fsub, r, sizeof(r)) && r[0] == '*';
        if (got) {
            resp_next_str(fsub, kind, sizeof(kind));
            resp_next_str(fsub, chan, sizeof(chan));
            resp_next_str(fsub, r, sizeof(r));
        }
        CHECK(got && strcmp(kind, "message") == 0 && strcmp(r, "hello") == 0,
              "ACL scope: the subscriber gets the message", pass, fail);
        close(fsub);

        /* The read-only user: fan-out writes are refused, reads aren't. */
        proxy_cmd(fs, r, sizeof(r), 3, "AUTH", g_test_acl_ro_user, g_test_acl_ro_pass);
        CHECK(strcmp(r, "+OK") == 0, "ACL scope: AUTH read-only user", pass, fail);
        sent = send_spread(fs, "MSET", "allow:", n, 1, NULL) == 0;
        got = sent && resp_next_str(fs, r, sizeof(r)) != NULL;
        CHECK(got && strncmp(r, "-NOPERM", 7) == 0, "ACL scope: read-only user's cross-slot MSET is -NOPERM", pass,
              fail);
        sent = send_spread(fs, "MGET", "allow:", n, 0, NULL) == 0;
        got = sent && resp_next_str(fs, r, sizeof(r)) && r[0] == '*' && atoi(r + 1) == n;
        if (got)
            for (int i = 0; i < n; i++) resp_next_str(fs, r, sizeof(r));
        CHECK(got, "ACL scope: read-only user's cross-slot MGET allowed", pass, fail);

        /* Back to the default user: KEYS works again. */
        proxy_cmd(fs, r, sizeof(r), 3, "AUTH", "default", "x");
        proxy_cmd(fs, r, sizeof(r), 2, "KEYS", "tc:acl:nothing:*");
        CHECK(strcmp(r, "*0") == 0, "ACL scope: AUTH default, KEYS runs as the default user again", pass, fail);

        /* A fan-out in flight when the client goes away. */
        int fg = proxy_connect(host, port);
        proxy_cmd(fg, r, sizeof(r), 3, "AUTH", g_test_acl_scope_user, g_test_acl_scope_pass);
        send_spread(fg, "MGET", "allow:", n, 0, NULL);
        close(fg);
        proxy_cmd(fs, r, sizeof(r), 1, "PING");
        CHECK(strcmp(r, "+PONG") == 0, "ACL scope: proxy fine after a client left mid fan-out", pass, fail);
        close(fs);
    } else {
        SKIP("every command of a logged-in user runs as that user");
    }
}
