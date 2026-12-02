#ifndef LOG_H
#define LOG_H

/* ── logging (see docs/FEATURES.md "Logging") ───────────────────────────
 * valkey-proxy log format, one write() per line, on stderr (fd 2):
 *
 *   [%Y-%m-%d %T.%e][%t][%l][%n] [%g:%#] %v
 *   [2026-12-01 10:00:00.123][123456][info][main] [src/valkey-proxy.c:12] msg
 *
 * i.e. time with milliseconds, thread id, level, logger name (the
 * component), source file:line, message. With log-path set, fd 1 and fd 2
 * both point at the log file, so plain printf() output lands there too, and
 * the file is rotated daily: at the first write of a new (local) day it is
 * renamed to <file>.YYYY-MM-DD and a fresh one is opened.
 *
 * A filtered-out LOG_*() costs one relaxed load: its arguments aren't even
 * evaluated.
 *
 * Never log secrets: see log_arg_is_secret() / log_format_args() for which
 * command arguments must be written as "***". */

#include <stdarg.h>
#include <time.h>

typedef enum {
    LOG_LVL_TRACE,
    LOG_LVL_DEBUG,
    LOG_LVL_INFO,
    LOG_LVL_WARN,
    LOG_LVL_ERROR,
    LOG_LVL_CRITICAL,
    LOG_LVL_OFF,
    LOG_LVL_COUNT
} LogLevel;

/* The logger name (%n) of a line. */
typedef enum {
    LC_MAIN,    /* startup, threads, signals */
    LC_CONFIG,  /* proxy.conf, PROXY CONFIG */
    LC_CLUSTER, /* topology discovery and refresh */
    LC_POOL,    /* connection pools, multiplexing, backend connections */
    LC_PROXY,   /* client commands ("valkey-proxy") */
    LC_COUNT
} LogComponent;

extern const char *const LOG_COMP_NAME[LC_COUNT];

/* log-level, an int so PROXY CONFIG can GET/SET it in place. */
extern int g_log_level;

static inline int log_enabled(LogLevel l) {
    return l != LOG_LVL_OFF && (int)l >= __atomic_load_n(&g_log_level, __ATOMIC_RELAXED);
}

void log_write(LogComponent c, LogLevel l, const char *file, int line, const char *fmt, ...)
    __attribute__((format(printf, 5, 6)));

#define LOG(c, l, ...)                                                            \
    do {                                                                          \
        if (log_enabled(l)) log_write((c), (l), __FILE__, __LINE__, __VA_ARGS__); \
    } while (0)
#define LOG_TRACE(c, ...)    LOG(c, LOG_LVL_TRACE, __VA_ARGS__)
#define LOG_DEBUG(c, ...)    LOG(c, LOG_LVL_DEBUG, __VA_ARGS__)
#define LOG_INFO(c, ...)     LOG(c, LOG_LVL_INFO, __VA_ARGS__)
#define LOG_WARN(c, ...)     LOG(c, LOG_LVL_WARN, __VA_ARGS__)
#define LOG_ERROR(c, ...)    LOG(c, LOG_LVL_ERROR, __VA_ARGS__)
#define LOG_CRITICAL(c, ...) LOG(c, LOG_LVL_CRITICAL, __VA_ARGS__)

/* ── setup ── */
/* "trace" .. "off" (also "warning"), any case; -1 if unknown. */
int log_parse_level(const char *s, int len);
/* The name as it appears in a log line ("warning", not "warn"). */
const char *log_level_name(int l);
/* The name log-level / PROXY CONFIG GET use ("warn"). */
const char *log_level_conf_name(int l);
void log_set_level(int l);

/* path "" logs to stderr. Otherwise an existing directory, or a path ending
 * in '/', means <path>/valkey-proxy.log, and anything else is the file
 * itself. The file is opened onto fd 1 and 2; a file left over from an
 * earlier day is archived first. -1 with errno set if the file can't be
 * opened. Call once, before any other thread starts. */
int log_init(const char *path);
/* What log_init() set up, for the startup line: level, output. */
void log_describe(char *buf, int cap);
/* Rotates the log file now if the local day has changed since it was
 * opened (log_write() does this too, but only when something is logged).
 * No-op when logging to stderr. */
void log_rotate_check(void);
/* Milliseconds until the next local midnight (at least 1), for a poll
 * timeout that wakes up to call log_rotate_check(). */
int log_ms_until_midnight(void);
/* Tests only: the clock log_write()/log_rotate_check() use; NULL restores
 * the real one. */
void log_set_clock_for_test(time_t (*now)(void));

/* ── redaction ── */
/* 1 for a CONFIG parameter whose value is a secret: requirepass,
 * masterauth, masteruser, primaryauth, primaryuser, or any name ending in
 * "password" (any case). */
int log_secret_config_param(const char *name, int len);
/* For a command logged argument by argument: 1 if argument i (0 = the
 * command name, args/lens as parsed from the request) must be written as
 * "***". Covers AUTH, HELLO ... AUTH user pass, CONFIG SET <secret> value,
 * MIGRATE ... AUTH pass / AUTH2 user pass, ACL SETUSER rules. */
int log_arg_is_secret(int argc, const char *const *args, const int *lens, int i);
/* Writes args[0..n) (n <= argc, the arguments at hand out of argc) into
 * out as a NUL-terminated, space-separated list for a trace line: secrets
 * (log_arg_is_secret()) as ***, each argument cut to LOG_ARG_MAX bytes
 * followed by "...(N bytes)", and "... (argc args)" if not all fit or
 * n < argc. Returns the length written. */
#define LOG_ARG_MAX 64
int log_format_args(char *out, int cap, int argc, int n, const char *const *args, const int *lens);

#endif
