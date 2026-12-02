#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif

const char *const LOG_COMP_NAME[LC_COUNT] = {"main", "config", "cluster", "pool", "valkey-proxy"};

int g_log_level = LOG_LVL_INFO;

/* The log file, or "" for stderr. Set once by log_init() before any other
 * thread starts. */
static char g_log_path[4096];
/* Local day the current file was opened on: year * 1000 + day of year.
 * Read lock-free by every writer; changed under g_rotate_lock. */
static int g_log_day;
static struct tm g_log_day_tm; /* that day, for the archive's name */
static pthread_mutex_t g_rotate_lock = PTHREAD_MUTEX_INITIALIZER;
static time_t (*g_clock)(void);

/* Level names as they appear in a log line. */
static const char *const LEVEL_NAME[LOG_LVL_COUNT] = {"trace", "debug", "info", "warning", "error", "critical", "off"};
/* As written in proxy.conf and answered by PROXY CONFIG GET. */
static const char *const LEVEL_CONF_NAME[LOG_LVL_COUNT] = {"trace", "debug",    "info", "warn",
                                                           "error", "critical", "off"};

#define LOG_LINE_MAX 8192
#define TRUNC_MARK   "...(truncated)"

int log_parse_level(const char *s, int len) {
    if (len < 0) len = (int)strlen(s);
    for (int i = 0; i < LOG_LVL_COUNT; i++)
        if ((int)strlen(LEVEL_CONF_NAME[i]) == len && !strncasecmp(s, LEVEL_CONF_NAME[i], (size_t)len)) return i;
    if (len == 7 && !strncasecmp(s, "warning", 7)) return LOG_LVL_WARN;
    return -1;
}

const char *log_level_name(int l) {
    return l >= 0 && l < LOG_LVL_COUNT ? LEVEL_NAME[l] : "?";
}

const char *log_level_conf_name(int l) {
    return l >= 0 && l < LOG_LVL_COUNT ? LEVEL_CONF_NAME[l] : "?";
}

void log_set_level(int l) {
    __atomic_store_n(&g_log_level, l, __ATOMIC_RELAXED);
}

void log_set_clock_for_test(time_t (*now)(void)) {
    g_clock = now;
}

static void now_ts(struct timespec *ts) {
    if (g_clock) {
        ts->tv_sec = g_clock();
        ts->tv_nsec = 0;
    } else {
        clock_gettime(CLOCK_REALTIME, ts);
    }
}

/* ── output ── */
static long thread_id(void) {
    static __thread long tid;
    if (!tid) {
#ifdef __linux__
        tid = (long)syscall(SYS_gettid);
#elif defined(__APPLE__)
        uint64_t t;
        pthread_threadid_np(NULL, &t);
        tid = (long)t;
#else
        tid = (long)(uintptr_t)pthread_self();
#endif
    }
    return tid;
}

/* Bounded appender: once full, further appends are dropped and *trunc set. */
typedef struct {
    char *buf;
    int len, cap, trunc;
} Out;

static void out_ch(Out *o, char c) {
    if (o->len < o->cap)
        o->buf[o->len++] = c;
    else
        o->trunc = 1;
}

static void out_str(Out *o, const char *s) {
    while (*s) out_ch(o, *s++);
}

static void out_fmt(Out *o, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void out_fmt(Out *o, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    int room = o->cap - o->len;
    int n = vsnprintf(o->buf + o->len, (size_t)room + 1, fmt, ap);
    va_end(ap);
    if (n < 0) return;
    if (n > room) {
        o->len = o->cap;
        o->trunc = 1;
    } else {
        o->len += n;
    }
}

/* Writes s[0..len) with control characters escaped, so a message can never
 * break the one-line-per-entry rule. */
static void out_escaped(Out *o, const char *s, int len) {
    static const char hex[] = "0123456789abcdef";
    for (int i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c == '\n') {
            out_str(o, "\\n");
        } else if (c == '\r') {
            out_str(o, "\\r");
        } else if (c == '\t') {
            out_str(o, "\\t");
        } else if (c < 0x20 || c == 0x7f) {
            out_str(o, "\\x");
            out_ch(o, hex[c >> 4]);
            out_ch(o, hex[c & 15]);
        } else {
            out_ch(o, (char)c);
        }
    }
}

static void write_all(int fd, const char *p, int len) {
    while (len > 0) {
        ssize_t n = write(fd, p, (size_t)len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return; /* nowhere left to report it */
        }
        p += n;
        len -= (int)n;
    }
}

/* ── file output and daily rotation ── */
static int day_key(const struct tm *tm) {
    return (tm->tm_year + 1900) * 1000 + tm->tm_yday;
}

/* Points fd 1 and 2 at the log file. 0 or an errno. */
static int open_onto_std(void) {
    int fd = open(g_log_path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return errno ? errno : EIO;
    int rc = 0;
    if (dup2(fd, STDOUT_FILENO) < 0 || dup2(fd, STDERR_FILENO) < 0) rc = errno ? errno : EIO;
    if (fd != STDOUT_FILENO && fd != STDERR_FILENO) close(fd);
    return rc;
}

/* Renames the log file to <file>.YYYY-MM-DD for day (adding .1, .2, ... if
 * that is taken). 0 or an errno. */
static int archive(const struct tm *day) {
    char base[sizeof(g_log_path) + 64], name[sizeof(base) + 16];
    snprintf(base, sizeof(base), "%s.%04d-%02d-%02d", g_log_path, day->tm_year + 1900, day->tm_mon + 1, day->tm_mday);
    snprintf(name, sizeof(name), "%s", base);
    struct stat st;
    for (int i = 1; lstat(name, &st) == 0; i++) snprintf(name, sizeof(name), "%s.%d", base, i);
    return rename(g_log_path, name) < 0 ? errno : 0;
}

/* The file is for today: archive it and start a new one if not. Returns 0,
 * or an errno to report once the line at hand has been written. */
static int rotate_if_needed(const struct tm *now) {
    int key = day_key(now);
    if (!g_log_path[0] || __atomic_load_n(&g_log_day, __ATOMIC_ACQUIRE) == key) return 0;
    int err = 0;
    pthread_mutex_lock(&g_rotate_lock);
    if (g_log_day != key) {
        /* dup2() swaps fd 1/2 atomically: a concurrent write lands in
         * either the old file or the new one. On failure the old file is
         * kept, and the day still moves on, so it's tried once a day. */
        err = archive(&g_log_day_tm);
        if (!err) err = open_onto_std();
        g_log_day_tm = *now;
        __atomic_store_n(&g_log_day, key, __ATOMIC_RELEASE);
    }
    pthread_mutex_unlock(&g_rotate_lock);
    return err;
}

static void report_rotate_error(int err) {
    if (err) LOG_ERROR(LC_MAIN, "rotating the log file %s failed: %s", g_log_path, strerror(err));
}

void log_rotate_check(void) {
    struct timespec ts;
    now_ts(&ts);
    struct tm tm;
    localtime_r(&ts.tv_sec, &tm);
    report_rotate_error(rotate_if_needed(&tm));
}

int log_ms_until_midnight(void) {
    struct timespec ts;
    now_ts(&ts);
    struct tm tm;
    localtime_r(&ts.tv_sec, &tm);
    tm.tm_mday++;
    tm.tm_hour = tm.tm_min = tm.tm_sec = 0;
    tm.tm_isdst = -1;
    time_t next = mktime(&tm);
    long long ms = ((long long)next - ts.tv_sec) * 1000 - ts.tv_nsec / 1000000;
    if (ms < 1) ms = 1;
    if (ms > 86400000LL + 3600000LL) ms = 86400000LL; /* DST oddities: never wait past a day */
    return (int)ms;
}

void log_write(LogComponent c, LogLevel l, const char *file, int line, const char *fmt, ...) {
    int saved_errno = errno; /* so a LOG_*() between a call and its errno check is harmless */
    char msg[LOG_LINE_MAX];
    va_list ap;
    va_start(ap, fmt);
    int mlen = vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    int msg_trunc = mlen >= (int)sizeof(msg);
    if (mlen < 0) mlen = 0;
    if (msg_trunc) mlen = (int)sizeof(msg) - 1;

    struct timespec ts;
    now_ts(&ts);
    struct tm tm;
    localtime_r(&ts.tv_sec, &tm);
    int ms = (int)(ts.tv_nsec / 1000000);

    /* Room is kept for the truncation mark and '\n'. */
    char line_buf[LOG_LINE_MAX + 64];
    Out o = {line_buf, 0, LOG_LINE_MAX, 0};
    out_fmt(&o, "[%04d-%02d-%02d %02d:%02d:%02d.%03d][%ld][%s][%s] [%s:%d] ", tm.tm_year + 1900, tm.tm_mon + 1,
            tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, ms, thread_id(), LEVEL_NAME[l], LOG_COMP_NAME[c], file, line);
    out_escaped(&o, msg, mlen);
    o.cap = (int)sizeof(line_buf);
    if (o.trunc || msg_trunc) {
        o.trunc = 0;
        out_str(&o, TRUNC_MARK);
    }
    out_ch(&o, '\n');
    int rot_err = rotate_if_needed(&tm);
    write_all(STDERR_FILENO, o.buf, o.len);
    report_rotate_error(rot_err);
    errno = saved_errno;
}

int log_init(const char *path) {
    g_log_path[0] = '\0';
    if (!path || !*path) return 0;
    size_t pl = strlen(path);
    struct stat st;
    int is_dir = path[pl - 1] == '/' || (stat(path, &st) == 0 && S_ISDIR(st.st_mode));
    int n = is_dir
                ? snprintf(g_log_path, sizeof(g_log_path), "%s%svalkey-proxy.log", path, path[pl - 1] == '/' ? "" : "/")
                : snprintf(g_log_path, sizeof(g_log_path), "%s", path);
    if (n >= (int)sizeof(g_log_path)) {
        g_log_path[0] = '\0';
        errno = ENAMETOOLONG;
        return -1;
    }
    struct timespec ts;
    now_ts(&ts);
    struct tm today;
    localtime_r(&ts.tv_sec, &today);
    /* A file left from an earlier day is archived under that day. */
    if (stat(g_log_path, &st) == 0 && S_ISREG(st.st_mode)) {
        struct tm mday;
        localtime_r(&st.st_mtime, &mday);
        if (day_key(&mday) != day_key(&today)) archive(&mday);
    }
    int err = open_onto_std();
    if (err) {
        g_log_path[0] = '\0';
        errno = err;
        return -1;
    }
    g_log_day_tm = today;
    __atomic_store_n(&g_log_day, day_key(&today), __ATOMIC_RELEASE);
    return 0;
}

void log_describe(char *buf, int cap) {
    Out o = {buf, 0, cap - 1, 0};
    out_fmt(&o, "level=%s output=%s", LEVEL_CONF_NAME[__atomic_load_n(&g_log_level, __ATOMIC_RELAXED)],
            g_log_path[0] ? g_log_path : "stderr");
    buf[o.len] = '\0';
}

/* ── redaction ── */
static int ieq(const char *a, int al, const char *b) {
    return al == (int)strlen(b) && !strncasecmp(a, b, (size_t)al);
}

int log_secret_config_param(const char *name, int len) {
    static const char *const exact[] = {"requirepass",
                                        "masterauth",
                                        "masteruser",
                                        "primaryauth",
                                        "primaryuser",
                                        "tls-key-file-pass",
                                        "tls-client-key-file-pass"};
    for (size_t i = 0; i < sizeof(exact) / sizeof(exact[0]); i++)
        if (ieq(name, len, exact[i])) return 1;
    return len >= 8 && !strncasecmp(name + len - 8, "password", 8);
}

int log_arg_is_secret(int argc, const char *const *args, const int *lens, int i) {
    if (i <= 0 || i >= argc) return 0;
    const char *cmd = args[0];
    int cl = lens[0];
    if (ieq(cmd, cl, "AUTH")) return 1;
    if (ieq(cmd, cl, "HELLO")) {
        /* HELLO [protover [AUTH user pass] [SETNAME name]] */
        for (int k = 1; k < argc; k++)
            if (ieq(args[k], lens[k], "AUTH") && (i == k + 1 || i == k + 2)) return 1;
        return 0;
    }
    if (ieq(cmd, cl, "CONFIG")) {
        /* CONFIG SET name value [name value ...] */
        if (argc < 2 || !ieq(args[1], lens[1], "SET") || i < 3 || (i - 3) % 2) return 0;
        return log_secret_config_param(args[i - 1], lens[i - 1]);
    }
    if (ieq(cmd, cl, "MIGRATE")) {
        /* ... [AUTH pass | AUTH2 user pass] [KEYS key ...] */
        for (int k = 6; k < argc; k++) {
            if (ieq(args[k], lens[k], "KEYS")) break;
            if (ieq(args[k], lens[k], "AUTH") && i == k + 1) return 1;
            if (ieq(args[k], lens[k], "AUTH2") && (i == k + 1 || i == k + 2)) return 1;
        }
        return 0;
    }
    if (ieq(cmd, cl, "ACL")) {
        /* ACL SETUSER name rule...: >pass, <pass, #hash, !hash */
        if (argc < 2 || !ieq(args[1], lens[1], "SETUSER") || i < 3 || lens[i] < 1) return 0;
        char r = args[i][0];
        return r == '>' || r == '<' || r == '#' || r == '!';
    }
    return 0;
}

int log_format_args(char *out, int cap, int argc, int n, const char *const *args, const int *lens) {
    if (cap <= 0) return 0;
    /* Keeps room for the "... (N args)" ending. */
    Out o = {out, 0, cap - 1 > 32 ? cap - 1 - 32 : 0, 0};
    int shown = 0;
    for (int i = 0; i < n && i < argc; i++) {
        int before = o.len;
        if (i) out_ch(&o, ' ');
        if (log_arg_is_secret(argc, args, lens, i)) {
            out_str(&o, "***");
        } else {
            int len = lens[i];
            out_escaped(&o, args[i], len > LOG_ARG_MAX ? LOG_ARG_MAX : len);
            if (len > LOG_ARG_MAX) out_fmt(&o, "...(%d bytes)", len);
        }
        if (o.trunc) {
            o.len = before; /* never leave half an argument */
            break;
        }
        shown++;
    }
    o.cap = cap - 1;
    o.trunc = 0;
    if (shown < argc) out_fmt(&o, "%s... (%d args)", shown ? " " : "", argc);
    out[o.len] = '\0';
    return o.len;
}
