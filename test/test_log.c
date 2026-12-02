/* Unit tests of src/log.c: make test-log */
#include "log.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <regex.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <time.h>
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
}

/* [%Y-%m-%d %T.%e][%t][%l][%n] [%g:%#] %v */
static const char LINE_RE[] = "^\\[[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{3}\\]"
                              "\\[[0-9]+\\]\\[info\\]\\[valkey-proxy\\] \\[[^]]*test_log\\.c:[0-9]+\\] hello 42$";

static void test_parse(void) {
    printf("\n=== parsing ===\n");
    CHECK(log_parse_level("info", -1) == LOG_LVL_INFO, "level: info");
    CHECK(log_parse_level("WARN", -1) == LOG_LVL_WARN, "level: WARN, any case");
    CHECK(log_parse_level("warning", -1) == LOG_LVL_WARN, "level: warning is an alias of warn");
    CHECK(log_parse_level("trace", -1) == LOG_LVL_TRACE && log_parse_level("critical", -1) == LOG_LVL_CRITICAL,
          "level: trace, critical");
    CHECK(log_parse_level("off", -1) == LOG_LVL_OFF, "level: off");
    CHECK(log_parse_level("debugx", 5) == LOG_LVL_DEBUG, "level: length-bounded");
    CHECK(log_parse_level("verbose", -1) == -1, "level: unknown is -1");
    CHECK(log_parse_level("", -1) == -1, "level: empty is -1");
    CHECK(!strcmp(log_level_name(LOG_LVL_WARN), "warning"), "level name as logged: warning");
    CHECK(!strcmp(log_level_conf_name(LOG_LVL_WARN), "warn"), "level name as configured: warn");
    CHECK(g_log_level == LOG_LVL_INFO, "default level: info");
}

static void test_filtering_and_format(void) {
    printf("\n=== levels and line format ===\n");
    reset_levels();
    assert(log_init("") == 0);

    capture_start();
    LOG_INFO(LC_PROXY, "hello %d", 42);
    char *out = capture_end();
    CHECK(count_lines(out) == 1 && matches(LINE_RE, out),
          "line format: [time.ms][thread][level][logger] [file:line] msg");
    free(out);

    int evaluated = 0;
    log_set_level(LOG_LVL_WARN);
    capture_start();
    LOG_INFO(LC_PROXY, "hidden %d", ++evaluated);
    LOG_WARN(LC_PROXY, "shown");
    out = capture_end();
    CHECK(count_lines(out) == 1 && strstr(out, "[warning][valkey-proxy]") && strstr(out, "shown"),
          "log-level warn: info filtered out, warn logged as [warning]");
    CHECK(evaluated == 0, "filtered-out call doesn't evaluate its arguments");
    free(out);

    log_set_level(LOG_LVL_OFF);
    capture_start();
    LOG_CRITICAL(LC_POOL, "nope");
    out = capture_end();
    CHECK(out[0] == '\0', "log-level off logs nothing, not even critical");
    free(out);

    log_set_level(LOG_LVL_TRACE);
    capture_start();
    LOG_TRACE(LC_POOL, "fine");
    out = capture_end();
    CHECK(strstr(out, "[trace][pool]") != NULL, "log-level trace logs trace");
    free(out);
    reset_levels();

    capture_start();
    LOG_INFO(LC_PROXY, "a\nb\r\x01z");
    out = capture_end();
    CHECK(count_lines(out) == 1 && strstr(out, "a\\nb\\r\\x01z"), "newlines and control characters are escaped");
    free(out);

    char *big = malloc(20000);
    memset(big, 'x', 19999);
    big[19999] = '\0';
    capture_start();
    LOG_INFO(LC_PROXY, "%s", big);
    out = capture_end();
    size_t n = strlen(out);
    CHECK(count_lines(out) == 1 && n < 8300 && n > 14 && !strcmp(out + n - 15, "...(truncated)\n"),
          "an over-long message is cut, marked, and still ends the line");
    free(out);
    free(big);

    errno = EPIPE;
    capture_start();
    LOG_INFO(LC_PROXY, "keeps errno");
    out = capture_end();
    CHECK(errno == EPIPE, "logging leaves errno as it was");
    free(out);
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

static time_t g_fake_now;
static time_t fake_clock(void) {
    return g_fake_now;
}

/* Local noon of the day `days` from today. */
static time_t noon(int days) {
    time_t t = time(NULL);
    struct tm tm;
    localtime_r(&t, &tm);
    tm.tm_mday += days;
    tm.tm_hour = 12;
    tm.tm_min = tm.tm_sec = 0;
    tm.tm_isdst = -1;
    return mktime(&tm);
}

static void day_name(const char *base, time_t t, char *out, size_t cap) {
    struct tm tm;
    localtime_r(&t, &tm);
    snprintf(out, cap, "%s.%04d-%02d-%02d", base, tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
}

static int saved1 = -1, saved2 = -1;
static void std_save(void) {
    fflush(stdout);
    saved1 = dup(STDOUT_FILENO);
    saved2 = dup(STDERR_FILENO);
}
static void std_restore(void) {
    fflush(stdout);
    dup2(saved1, STDOUT_FILENO);
    dup2(saved2, STDERR_FILENO);
    close(saved1);
    close(saved2);
}

static void test_file_and_rotate(void) {
    printf("\n=== log-path and daily rotation ===\n");
    reset_levels();
    char dir[] = "/tmp/valkey-proxy-logpath-XXXXXX";
    assert(mkdtemp(dir));
    char path[256], custom[256], arch[300], arch1[310], old[300];
    snprintf(path, sizeof(path), "%s/valkey-proxy.log", dir);
    snprintf(custom, sizeof(custom), "%s/custom.log", dir);

    /* A directory: <dir>/valkey-proxy.log, plain stdout too. */
    std_save();
    int rc = log_init(dir);
    LOG_INFO(LC_MAIN, "into the dir");
    printf("plain printf\n");
    char desc[512];
    log_describe(desc, sizeof(desc));
    std_restore();
    char *cur = slurp(path);
    CHECK(rc == 0 && cur && strstr(cur, "into the dir") && strstr(cur, "plain printf"),
          "log-path <dir>: <dir>/valkey-proxy.log gets log lines and plain stdout");
    CHECK(strstr(desc, "level=info") && strstr(desc, "output=") && strstr(desc, "/valkey-proxy.log"),
          "log_describe names level and file");
    free(cur);
    unlink(path);

    /* A file path. */
    std_save();
    rc = log_init(custom);
    LOG_INFO(LC_MAIN, "into the file");
    std_restore();
    cur = slurp(custom);
    CHECK(rc == 0 && cur && strstr(cur, "into the file"), "log-path <file>: that file");
    free(cur);
    unlink(custom);

    /* A file left from an earlier day is archived under that day at startup. */
    FILE *f = fopen(path, "w");
    fputs("yesterday's line\n", f);
    fclose(f);
    time_t yesterday = noon(-1);
    struct timeval tv[2] = {{yesterday, 0}, {yesterday, 0}};
    utimes(path, tv);
    day_name(path, yesterday, old, sizeof(old));
    std_save();
    rc = log_init(dir);
    LOG_INFO(LC_MAIN, "today's line");
    std_restore();
    char *a = slurp(old);
    cur = slurp(path);
    CHECK(rc == 0 && a && strstr(a, "yesterday's line") && cur && strstr(cur, "today's line") &&
              !strstr(cur, "yesterday's line"),
          "startup: an earlier day's file is archived as <file>.YYYY-MM-DD");
    free(a);
    free(cur);
    unlink(old);
    unlink(path);

    /* Crossing midnight: the first write of the new day rotates. */
    g_fake_now = noon(0);
    log_set_clock_for_test(fake_clock);
    std_save();
    rc = log_init(dir);
    LOG_INFO(LC_MAIN, "day one");
    g_fake_now = noon(1);
    LOG_INFO(LC_MAIN, "day two");
    std_restore();
    day_name(path, noon(0), arch, sizeof(arch));
    a = slurp(arch);
    cur = slurp(path);
    CHECK(rc == 0 && a && strstr(a, "day one") && !strstr(a, "day two") && cur && strstr(cur, "day two") &&
              !strstr(cur, "day one"),
          "new day: the file is renamed to <file>.YYYY-MM-DD and a new one started");
    free(a);
    free(cur);

    /* Archive name taken: .1; and log_rotate_check() rotates with nothing logged. */
    g_fake_now = noon(0);
    std_save();
    rc = log_init(dir); /* today's file again; the archive above still exists */
    printf("day one again\n");
    g_fake_now = noon(1);
    log_rotate_check();
    printf("after the check\n");
    std_restore();
    snprintf(arch1, sizeof(arch1), "%s.1", arch);
    a = slurp(arch1);
    cur = slurp(path);
    CHECK(a && strstr(a, "day one again") && cur && strstr(cur, "after the check"),
          "log_rotate_check rotates on time; a taken archive name gets .1");
    free(a);
    free(cur);
    unlink(arch);
    unlink(arch1);
    unlink(path);
    log_set_clock_for_test(NULL);

    int ms = log_ms_until_midnight();
    CHECK(ms > 0 && ms <= 25 * 3600 * 1000, "ms until midnight: within a day");
    rmdir(dir);

    CHECK(log_init("/nonexistent-dir/for/valkey-proxy.log") < 0 && errno == ENOENT,
          "an unwritable log-path fails with errno");
    assert(log_init("") == 0);
}

#define NTHREADS 4
#define NLINES   1000
static void *writer(void *arg) {
    (void)arg;
    for (int i = 0; i < NLINES; i++) LOG_INFO(LC_PROXY, "hello %d", 42);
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
        good += matches(LINE_RE, p);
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


static void test_format_args(void) {
    printf("\n=== trace argument formatting ===\n");
    char out[512];
    const char *auth[] = {"AUTH", "user", "s3cret"};
    int al[] = {4, 4, 6};
    log_format_args(out, sizeof(out), 3, 3, auth, al);
    CHECK(!strcmp(out, "AUTH *** ***"), "AUTH: arguments are ***");
    const char *cfg[] = {"CONFIG", "SET", "requirepass", "pw1", "maxmemory", "1gb", "tls-password", "pw2"};
    int cl[] = {6, 3, 11, 3, 9, 3, 12, 3};
    log_format_args(out, sizeof(out), 8, 8, cfg, cl);
    CHECK(!strcmp(out, "CONFIG SET requirepass *** maxmemory 1gb tls-password ***"),
          "CONFIG SET: secret values are ***, the rest as is");
    const char *mu[] = {"CONFIG", "SET", "masteruser", "bob", "masterauth", "pw"};
    int ml[] = {6, 3, 10, 3, 10, 2};
    log_format_args(out, sizeof(out), 6, 6, mu, ml);
    CHECK(!strstr(out, "bob") && !strstr(out, "pw"), "CONFIG SET masteruser / masterauth: ***");
    char longv[200];
    memset(longv, 'v', sizeof(longv));
    const char *set[] = {"SET", "k", longv};
    int sl[] = {3, 1, 200};
    log_format_args(out, sizeof(out), 3, 3, set, sl);
    CHECK(strstr(out, "SET k vvvv") && strstr(out, "...(200 bytes)") && strlen(out) < 100,
          "a long argument is cut with its size");
    log_format_args(out, sizeof(out), 5, 2, set, sl);
    CHECK(!strcmp(out, "SET k ... (5 args)"), "arguments not read yet: ... (N args)");
    char small[24];
    log_format_args(small, sizeof(small), 3, 3, set, sl);
    CHECK(strlen(small) < sizeof(small) && strstr(small, "(3 args)"), "a small buffer never overflows");
}

int main(void) {
    setvbuf(stdout, NULL, _IOLBF, 0);
    test_parse();
    test_filtering_and_format();
    test_file_and_rotate();
    test_threads();
    test_redaction();
    test_format_args();
    printf("\n%s: %d failure(s)\n", failures ? "FAILED" : "Logging tests passed", failures);
    return failures ? 1 : 0;
}
