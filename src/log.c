#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif

const char *const LOG_COMP_NAME[LC_COUNT] = {"main", "config", "cluster", "pool", "redis"};

int g_log_level = LOG_LVL_INFO;
int g_log_comp_level[LC_COUNT] = {-1, -1, -1, -1, -1};

static LogFormat g_log_format = LOG_FMT_ENVOY;
/* <log-dir>/valkey-proxy.log, or "" for stderr. Set once by log_init()
 * before any thread or the SIGHUP handler can read it. */
static char g_log_path[4096];
static volatile sig_atomic_t g_reopened, g_reopen_err;

/* Envoy (spdlog) level names, as they appear in a log line. */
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

int log_parse_components(const char *s, char *err, int errcap) {
    int lv[LC_COUNT];
    for (int c = 0; c < LC_COUNT; c++) lv[c] = -2; /* untouched */
    const char *p = s;
    if (!*p) goto bad_empty;
    for (;;) {
        const char *e = strchr(p, ',');
        int n = e ? (int)(e - p) : (int)strlen(p);
        const char *colon = memchr(p, ':', (size_t)n);
        if (!colon) {
            if (err) snprintf(err, (size_t)errcap, "\"%.*s\" isn't <component>:<level>", n, p);
            return -1;
        }
        int cn = (int)(colon - p), c = -1;
        for (int i = 0; i < LC_COUNT; i++)
            if ((int)strlen(LOG_COMP_NAME[i]) == cn && !strncasecmp(p, LOG_COMP_NAME[i], (size_t)cn)) c = i;
        if (c < 0) {
            if (err)
                snprintf(err, (size_t)errcap, "unknown component \"%.*s\" (main, config, cluster, pool, redis)", cn, p);
            return -1;
        }
        int l = log_parse_level(colon + 1, n - cn - 1);
        if (l < 0) {
            if (err)
                snprintf(err, (size_t)errcap,
                         "unknown level \"%.*s\" for %s (trace, debug, info, warn, error, critical, off)", n - cn - 1,
                         colon + 1, LOG_COMP_NAME[c]);
            return -1;
        }
        lv[c] = l;
        if (!e) break;
        p = e + 1;
        if (!*p) goto bad_empty;
    }
    for (int c = 0; c < LC_COUNT; c++)
        if (lv[c] != -2) __atomic_store_n(&g_log_comp_level[c], lv[c], __ATOMIC_RELAXED);
    return 0;
bad_empty:
    if (err) snprintf(err, (size_t)errcap, "empty entry");
    return -1;
}

int log_parse_format(const char *s) {
    if (!strcasecmp(s, "envoy")) return LOG_FMT_ENVOY;
    if (!strcasecmp(s, "json")) return LOG_FMT_JSON;
    return -1;
}

void log_set_level(int l) {
    __atomic_store_n(&g_log_level, l, __ATOMIC_RELAXED);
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

/* Writes s escaped: for envoy, control characters (so a message can never
 * break the one-line-per-entry rule); for JSON, what a JSON string needs. */
static void out_escaped(Out *o, const char *s, int json) {
    static const char hex[] = "0123456789abcdef";
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        unsigned char c = *p;
        if (c == '\n') {
            out_str(o, "\\n");
        } else if (c == '\r') {
            out_str(o, "\\r");
        } else if (c == '\t') {
            out_str(o, "\\t");
        } else if (json && (c == '"' || c == '\\')) {
            out_ch(o, '\\');
            out_ch(o, (char)c);
        } else if (c < 0x20 || c == 0x7f) {
            if (json) {
                out_str(o, "\\u00");
            } else {
                out_str(o, "\\x");
            }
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

void log_write(LogComponent c, LogLevel l, const char *file, int line, const char *fmt, ...) {
    int saved_errno = errno; /* so a LOG_*() between a call and its errno check is harmless */
    char msg[LOG_LINE_MAX];
    va_list ap;
    va_start(ap, fmt);
    int mlen = vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    int msg_trunc = mlen >= (int)sizeof(msg);

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm;
    localtime_r(&ts.tv_sec, &tm);
    int ms = (int)(ts.tv_nsec / 1000000);

    /* Room is kept for the truncation mark, the JSON closing and '\n'. */
    char line_buf[LOG_LINE_MAX + 64];
    Out o = {line_buf, 0, LOG_LINE_MAX, 0};
    int json = g_log_format == LOG_FMT_JSON;
    if (json) {
        char tz[8];
        strftime(tz, sizeof(tz), "%z", &tm); /* +0800 -> +08:00 */
        out_fmt(&o,
                "{\"time\":\"%04d-%02d-%02dT%02d:%02d:%02d.%03d%.3s:%.2s\",\"thread\":%ld,\"level\":\"%s\","
                "\"component\":\"%s\",\"source\":\"",
                tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, ms, tz, tz + 3,
                thread_id(), LEVEL_NAME[l], LOG_COMP_NAME[c]);
        out_escaped(&o, file, 1);
        out_fmt(&o, ":%d\",\"msg\":\"", line);
        out_escaped(&o, msg, 1);
    } else {
        out_fmt(&o, "[%04d-%02d-%02d %02d:%02d:%02d.%03d][%ld][%s][%s] [%s:%d] ", tm.tm_year + 1900, tm.tm_mon + 1,
                tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, ms, thread_id(), LEVEL_NAME[l], LOG_COMP_NAME[c], file,
                line);
        out_escaped(&o, msg, 0);
    }
    if (o.trunc || msg_trunc) {
        o.cap = (int)sizeof(line_buf);
        o.trunc = 0;
        out_str(&o, TRUNC_MARK);
    }
    o.cap = (int)sizeof(line_buf);
    if (json) out_str(&o, "\"}");
    out_ch(&o, '\n');
    write_all(STDERR_FILENO, o.buf, o.len);
    errno = saved_errno;
}

/* ── file output and SIGHUP ── */
/* Points fd 1 and 2 at the log file. Only async-signal-safe calls: it also
 * runs in the SIGHUP handler. 0 or an errno. */
static int open_onto_std(void) {
    int fd = open(g_log_path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return errno ? errno : EIO;
    int rc = 0;
    if (dup2(fd, STDOUT_FILENO) < 0 || dup2(fd, STDERR_FILENO) < 0) rc = errno ? errno : EIO;
    if (fd != STDOUT_FILENO && fd != STDERR_FILENO) close(fd);
    return rc;
}

static void on_sighup(int sig) {
    (void)sig;
    int saved_errno = errno;
    if (g_log_path[0]) {
        g_reopen_err = open_onto_std();
        g_reopened = 1;
    }
    errno = saved_errno;
}

int log_init(LogFormat fmt, const char *dir) {
    g_log_format = fmt;
    g_log_path[0] = '\0';
    if (dir && *dir) {
        int n = snprintf(g_log_path, sizeof(g_log_path), "%s%svalkey-proxy.log", dir,
                         dir[strlen(dir) - 1] == '/' ? "" : "/");
        if (n >= (int)sizeof(g_log_path)) {
            g_log_path[0] = '\0';
            errno = ENAMETOOLONG;
            return -1;
        }
        int err = open_onto_std();
        if (err) {
            g_log_path[0] = '\0';
            errno = err;
            return -1;
        }
    }
    /* Caught even when logging to stderr: SIGHUP's default would kill the
     * proxy, and "reopen your logs" is all it means to a daemon. */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sighup;
    sa.sa_flags = SA_RESTART;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGHUP, &sa, NULL);
    return 0;
}

int log_take_reopened(int *err) {
    if (!g_reopened) return 0;
    g_reopened = 0;
    if (err) *err = g_reopen_err;
    return 1;
}

void log_describe(char *buf, int cap) {
    Out o = {buf, 0, cap - 1, 0};
    out_fmt(&o, "level=%s components=", LEVEL_CONF_NAME[__atomic_load_n(&g_log_level, __ATOMIC_RELAXED)]);
    int any = 0;
    for (int c = 0; c < LC_COUNT; c++) {
        int l = __atomic_load_n(&g_log_comp_level[c], __ATOMIC_RELAXED);
        if (l < 0) continue;
        out_fmt(&o, "%s%s:%s", any++ ? "," : "", LOG_COMP_NAME[c], LEVEL_CONF_NAME[l]);
    }
    if (!any) out_str(&o, "(none)");
    out_fmt(&o, " format=%s output=%s", g_log_format == LOG_FMT_JSON ? "json" : "envoy",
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
