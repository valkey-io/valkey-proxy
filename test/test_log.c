/* Unit tests of src/log.c: make test-log */
#include "log.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <regex.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int failures;
#define CHECK(cond, what)                                              \
    do {                                                               \
        if (cond) {                                                    \
            printf("  [PASS] %s\n", what);                             \
        } else {                                                       \
            printf("  [FAIL] %s (%s:%d)\n", what, __FILE__, __LINE__); \
            failures++;                                                \
        }                                                              \
    } while (0)

/* ── capturing fd 2 ── */
static char cap_path[] = "/tmp/valkey-proxy-log-XXXXXX";
static int saved_stderr = -1;

static void capture_start(void) {
    int fd = mkstemp(cap_path);
    assert(fd >= 0);
    saved_stderr = dup(STDERR_FILENO);
    assert(dup2(fd, STDERR_FILENO) >= 0);
    close(fd);
}

/* Restores fd 2 and returns what was written (malloc'd). */
static char *capture_end(void) {
    assert(dup2(saved_stderr, STDERR_FILENO) >= 0);
    close(saved_stderr);
    FILE *f = fopen(cap_path, "r");
    assert(f);
    fseek(f, 0, SEEK_END);
    long n = ftell(f);
    rewind(f);
    char *buf = malloc((size_t)n + 1);
    assert(buf && fread(buf, 1, (size_t)n, f) == (size_t)n);
    buf[n] = '\0';
    fclose(f);
    unlink(cap_path);
    strcpy(cap_path, "/tmp/valkey-proxy-log-XXXXXX");
    return buf;
}

static int count_lines(const char *s) {
    int n = 0;
    for (; *s; s++) n += *s == '\n';
    return n;
}

static int matches(const char *re, const char *s) {
    regex_t r;
    assert(regcomp(&r, re, REG_EXTENDED | REG_NEWLINE | REG_NOSUB) == 0);
    int ok = regexec(&r, s, 0, NULL, 0) == 0;
    regfree(&r);
    return ok;
}

static void reset_levels(void) {
    log_set_level(LOG_LVL_INFO);
    for (int c = 0; c < LC_COUNT; c++) g_log_comp_level[c] = -1;
}

static const char ENVOY_LINE[] = "^\\[[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{3}\\]"
                                 "\\[[0-9]+\\]\\[info\\]\\[redis\\] \\[[^]]*test_log\\.c:[0-9]+\\] hello 42$";

static void test_parse(void) {
    printf("\n=== parsing ===\n");
    CHECK(log_parse_level("info", -1) == LOG_LVL_INFO, "level: info");
    CHECK(log_parse_level("WARN", -1) == LOG_LVL_WARN, "level: WARN, any case");
    CHECK(log_parse_level("warning", -1) == LOG_LVL_WARN, "level: warning is an alias of warn");
    CHECK(log_parse_level("off", -1) == LOG_LVL_OFF, "level: off");
    CHECK(log_parse_level("debugx", 5) == LOG_LVL_DEBUG, "level: length-bounded");
    CHECK(log_parse_level("verbose", -1) == -1, "level: unknown is -1");
    CHECK(log_parse_level("", -1) == -1, "level: empty is -1");
    CHECK(!strcmp(log_level_name(LOG_LVL_WARN), "warning"), "level name as logged: warning (Envoy)");
    CHECK(!strcmp(log_level_conf_name(LOG_LVL_WARN), "warn"), "level name as configured: warn");

    char err[160];
    reset_levels();
    CHECK(log_parse_components("redis:debug,pool:trace", err, sizeof(err)) == 0 &&
              g_log_comp_level[LC_REDIS] == LOG_LVL_DEBUG && g_log_comp_level[LC_POOL] == LOG_LVL_TRACE &&
              g_log_comp_level[LC_MAIN] == -1,
          "components: two set, the rest untouched");
    CHECK(log_parse_components("redis:info,bogus:debug", err, sizeof(err)) < 0 && strstr(err, "bogus") &&
              g_log_comp_level[LC_REDIS] == LOG_LVL_DEBUG,
          "components: unknown component rejected, nothing changed");
    CHECK(log_parse_components("redis:", err, sizeof(err)) < 0, "components: missing level rejected");
    CHECK(log_parse_components("redis", err, sizeof(err)) < 0, "components: missing colon rejected");
    CHECK(log_parse_components("redis:debug,", err, sizeof(err)) < 0, "components: trailing comma rejected");
    CHECK(log_parse_components("", err, sizeof(err)) < 0, "components: empty rejected");
    CHECK(log_parse_format("envoy") == LOG_FMT_ENVOY && log_parse_format("JSON") == LOG_FMT_JSON &&
              log_parse_format("text") == -1,
          "format: envoy / json / unknown");
    reset_levels();
}

static void test_filtering_and_format(void) {
    printf("\n=== levels and line format ===\n");
    reset_levels();
    assert(log_init(LOG_FMT_ENVOY, "") == 0);

    capture_start();
    LOG_INFO(LC_REDIS, "hello %d", 42);
    char *out = capture_end();
    CHECK(count_lines(out) == 1 && matches(ENVOY_LINE, out), "envoy format matches the Envoy default pattern");
    free(out);

    int evaluated = 0;
    log_set_level(LOG_LVL_WARN);
    capture_start();
    LOG_INFO(LC_REDIS, "hidden %d", ++evaluated);
    LOG_WARN(LC_REDIS, "shown");
    out = capture_end();
    CHECK(count_lines(out) == 1 && strstr(out, "[warning][redis]") && strstr(out, "shown"),
          "log-level warn: info filtered out, warn logged as [warning]");
    CHECK(evaluated == 0, "filtered-out call doesn't evaluate its arguments");
    free(out);

    assert(log_parse_components("redis:debug", NULL, 0) == 0);
    capture_start();
    LOG_DEBUG(LC_REDIS, "redis debug");
    LOG_DEBUG(LC_POOL, "pool debug");
    out = capture_end();
    CHECK(strstr(out, "redis debug") && !strstr(out, "pool debug"),
          "component-log-level redis:debug overrides log-level for redis only");
    free(out);

    log_set_level(LOG_LVL_TRACE);
    assert(log_parse_components("pool:off", NULL, 0) == 0);
    capture_start();
    LOG_CRITICAL(LC_POOL, "nope");
    out = capture_end();
    CHECK(out[0] == '\0', "component at off logs nothing, not even critical");
    free(out);
    reset_levels();

    capture_start();
    LOG_INFO(LC_REDIS, "a\nb\r\x01z");
    out = capture_end();
    CHECK(count_lines(out) == 1 && strstr(out, "a\\nb\\r\\x01z"), "newlines and control characters are escaped");
    free(out);

    char *big = malloc(20000);
    memset(big, 'x', 19999);
    big[19999] = '\0';
    capture_start();
    LOG_INFO(LC_REDIS, "%s", big);
    out = capture_end();
    size_t n = strlen(out);
    CHECK(count_lines(out) == 1 && n < 8300 && n > 14 && !strcmp(out + n - 15, "...(truncated)\n"),
          "an over-long message is cut, marked, and still ends the line");
    free(out);
    free(big);

    errno = EPIPE;
    capture_start();
    LOG_INFO(LC_REDIS, "keeps errno");
    out = capture_end();
    CHECK(errno == EPIPE, "logging leaves errno as it was");
    free(out);
}

static void test_json(void) {
    printf("\n=== json format ===\n");
    reset_levels();
    assert(log_init(LOG_FMT_JSON, "") == 0);
    capture_start();
    LOG_ERROR(LC_POOL, "say \"hi\"\\ \n\x02");
    char *out = capture_end();
    CHECK(count_lines(out) == 1 && out[0] == '{' && strstr(out, "\"}\n"), "one JSON object per line");
    CHECK(matches("\"time\":\"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}\\.[0-9]{3}[+-][0-9]{2}:[0-9]{2}\"", out) &&
              matches("\"thread\":[0-9]+,", out) && strstr(out, "\"level\":\"error\"") &&
              strstr(out, "\"component\":\"pool\"") && matches("\"source\":\"[^\"]*test_log\\.c:[0-9]+\"", out),
          "time / thread / level / component / source fields");
    CHECK(strstr(out, "\"msg\":\"say \\\"hi\\\"\\\\ \\n\\u0002\""), "quotes, backslashes and controls escaped");
    free(out);
    assert(log_init(LOG_FMT_ENVOY, "") == 0);
}

static char *slurp(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) return NULL;
    char *buf = calloc(1, 65536);
    size_t n = fread(buf, 1, 65535, f);
    buf[n] = '\0';
    fclose(f);
    return buf;
}

static void test_file_and_sighup(void) {
    printf("\n=== log-dir and SIGHUP reopen ===\n");
    reset_levels();
    char dir[] = "/tmp/valkey-proxy-logdir-XXXXXX";
    assert(mkdtemp(dir));
    char path[256], rotated[256];
    snprintf(path, sizeof(path), "%s/valkey-proxy.log", dir);
    snprintf(rotated, sizeof(rotated), "%s/valkey-proxy.log.1", dir);

    int save1 = dup(STDOUT_FILENO), save2 = dup(STDERR_FILENO);
    fflush(stdout);
    int rc = log_init(LOG_FMT_ENVOY, dir);
    LOG_INFO(LC_MAIN, "first line");
    printf("plain printf\n");
    fflush(stdout);
    rename(path, rotated);
    raise(SIGHUP);
    int err = -1;
    int took = log_take_reopened(&err);
    LOG_INFO(LC_MAIN, "second line");
    fflush(stdout);
    dup2(save1, STDOUT_FILENO);
    dup2(save2, STDERR_FILENO);
    close(save1);
    close(save2);

    CHECK(rc == 0, "log_init opens <log-dir>/valkey-proxy.log");
    char desc[512];
    log_describe(desc, sizeof(desc));
    CHECK(strstr(desc, "output=") && strstr(desc, "/valkey-proxy.log"), "log_describe names the file");
    char *old = slurp(rotated), *cur = slurp(path);
    CHECK(old && strstr(old, "first line") && strstr(old, "plain printf") && !strstr(old, "second line"),
          "before SIGHUP: log lines and plain stdout go to the file");
    CHECK(cur && strstr(cur, "second line") && !strstr(cur, "first line"), "after SIGHUP: a new file is written");
    CHECK(took == 1 && err == 0 && log_take_reopened(NULL) == 0, "log_take_reopened reports the reopen once");
    free(old);
    free(cur);
    unlink(path);
    unlink(rotated);
    rmdir(dir);

    CHECK(log_init(LOG_FMT_ENVOY, "/nonexistent-dir/for/valkey-proxy") < 0 && errno == ENOENT,
          "an unwritable log-dir fails with errno");
    assert(log_init(LOG_FMT_ENVOY, "") == 0);
    raise(SIGHUP); /* stderr mode: caught, harmless */
    CHECK(log_take_reopened(NULL) == 0, "SIGHUP while logging to stderr is ignored, not fatal");
}

#define NTHREADS 4
#define NLINES   1000
static void *writer(void *arg) {
    (void)arg;
    for (int i = 0; i < NLINES; i++) LOG_INFO(LC_REDIS, "hello %d", 42);
    return NULL;
}

static void test_threads(void) {
    printf("\n=== concurrent writers ===\n");
    reset_levels();
    capture_start();
    pthread_t t[NTHREADS];
    for (long i = 0; i < NTHREADS; i++) pthread_create(&t[i], NULL, writer, (void *)i);
    for (int i = 0; i < NTHREADS; i++) pthread_join(t[i], NULL);
    char *out = capture_end();
    int lines = 0, good = 0;
    for (char *p = out; *p;) {
        char *nl = strchr(p, '\n');
        if (!nl) break;
        *nl = '\0';
        lines++;
        good += matches(ENVOY_LINE, p);
        p = nl + 1;
    }
    CHECK(lines == NTHREADS * NLINES && good == lines, "4 threads x 1000 lines: every line whole");
    free(out);
}

static int secret(int argc, const char *const *args, int i) {
    int lens[16];
    for (int k = 0; k < argc; k++) lens[k] = (int)strlen(args[k]);
    return log_arg_is_secret(argc, args, lens, i);
}

static void test_redaction(void) {
    printf("\n=== redaction ===\n");
    CHECK(log_secret_config_param("requirepass", 11) && log_secret_config_param("MasterAuth", 10) &&
              log_secret_config_param("masteruser", 10) && log_secret_config_param("primaryauth", 11) &&
              log_secret_config_param("foo-password", 12),
          "password-like CONFIG parameters are secret");
    CHECK(!log_secret_config_param("maxmemory", 9) && !log_secret_config_param("password-x", 10),
          "other parameters aren't");

    const char *auth1[] = {"AUTH", "pw"};
    const char *auth2[] = {"auth", "user", "pw"};
    CHECK(!secret(2, auth1, 0) && secret(2, auth1, 1) && secret(3, auth2, 1) && secret(3, auth2, 2),
          "AUTH: every argument, never the command name");
    const char *hello[] = {"HELLO", "3", "AUTH", "user", "pw", "SETNAME", "app"};
    CHECK(!secret(7, hello, 1) && !secret(7, hello, 2) && secret(7, hello, 3) && secret(7, hello, 4) &&
              !secret(7, hello, 6),
          "HELLO 3 AUTH user pass SETNAME: only user and pass");
    const char *cfg[] = {"CONFIG", "SET", "maxmemory", "1gb", "requirepass", "s3cret"};
    CHECK(!secret(6, cfg, 3) && !secret(6, cfg, 4) && secret(6, cfg, 5),
          "CONFIG SET: only the value of a secret parameter");
    const char *cfgget[] = {"CONFIG", "GET", "requirepass"};
    CHECK(!secret(3, cfgget, 2), "CONFIG GET requirepass: nothing secret");
    const char *mig[] = {"MIGRATE", "h", "6379", "", "0", "5000", "AUTH2", "u", "pw", "KEYS", "k"};
    CHECK(secret(11, mig, 7) && secret(11, mig, 8) && !secret(11, mig, 10), "MIGRATE AUTH2 user pass");
    const char *acl[] = {"ACL", "SETUSER", "bob", "on", ">pw", "#abc", "~*"};
    CHECK(!secret(7, acl, 2) && !secret(7, acl, 3) && secret(7, acl, 4) && secret(7, acl, 5) && !secret(7, acl, 6),
          "ACL SETUSER: password and hash rules");
    const char *get[] = {"GET", "k"};
    CHECK(!secret(2, get, 1), "ordinary commands: nothing secret");
}

int main(void) {
    setvbuf(stdout, NULL, _IOLBF, 0);
    test_parse();
    test_filtering_and_format();
    test_json();
    test_file_and_sighup();
    test_threads();
    test_redaction();
    printf("\n%s: %d failure(s)\n", failures ? "FAILED" : "Logging tests passed", failures);
    return failures ? 1 : 0;
}
