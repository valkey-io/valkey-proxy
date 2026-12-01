#ifndef LOG_H
#define LOG_H

/* ── logging (see docs/FEATURES.md "Logging") ───────────────────────────
 * Envoy-compatible log lines, one write() each, on stderr (fd 2):
 *
 *   [2026-12-01 10:00:00.123][123456][info][redis] [src/client.c:123] msg
 *
 * or one JSON object per line with log-format json. With log-dir set, fd 1
 * and fd 2 both point at <log-dir>/valkey-proxy.log, so plain printf()
 * output lands there too, and SIGHUP reopens the file (for logrotate).
 *
 * A component logs at its own level when component-log-level gives it one,
 * else at log-level. A filtered-out LOG_*() costs one or two relaxed loads:
 * its arguments aren't even evaluated.
 *
 * Never log secrets: see log_secret_config_param() / log_cmd_secret_from()
 * for which command arguments must be written as "***". */

#include <stdarg.h>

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

/* Envoy's names where it has one ("redis" for the command path). */
typedef enum {
    LC_MAIN,    /* startup, threads, signals */
    LC_CONFIG,  /* proxy.conf, PROXY CONFIG */
    LC_CLUSTER, /* topology discovery and refresh */
    LC_POOL,    /* connection pools, multiplexing, backend connections */
    LC_REDIS,   /* client commands */
    LC_COUNT
} LogComponent;

typedef enum { LOG_FMT_ENVOY, LOG_FMT_JSON } LogFormat;

extern const char *const LOG_COMP_NAME[LC_COUNT];

/* log-level, an int so PROXY CONFIG can GET/SET it in place. */
extern int g_log_level;
/* Per component: its own level, or -1 to follow g_log_level. */
extern int g_log_comp_level[LC_COUNT];

static inline int log_enabled(LogComponent c, LogLevel l) {
    int cl = __atomic_load_n(&g_log_comp_level[c], __ATOMIC_RELAXED);
    if (cl < 0) cl = __atomic_load_n(&g_log_level, __ATOMIC_RELAXED);
    return l != LOG_LVL_OFF && (int)l >= cl;
}

void log_write(LogComponent c, LogLevel l, const char *file, int line, const char *fmt, ...)
    __attribute__((format(printf, 5, 6)));

#define LOG(c, l, ...)                                                                   \
    do {                                                                                 \
        if (log_enabled((c), (l))) log_write((c), (l), __FILE__, __LINE__, __VA_ARGS__); \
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
/* Envoy's names as logged ("warning", not "warn"). */
const char *log_level_name(int l);
/* The name log-level / PROXY CONFIG GET use ("warn"). */
const char *log_level_conf_name(int l);
/* "redis:debug,pool:trace": sets those components' levels, leaving the
 * others as they are. All or nothing: on a bad entry nothing changes, -1 is
 * returned and err (if given) says why. */
int log_parse_components(const char *s, char *err, int errcap);
/* "envoy" / "json"; -1 if unknown. */
int log_parse_format(const char *s);
void log_set_level(int l);

/* Opens <dir>/valkey-proxy.log onto fd 1 and 2 when dir is non-empty, and
 * installs the SIGHUP handler that reopens it. -1 with errno set if the
 * file can't be opened. Call once, before any other thread starts. */
int log_init(LogFormat fmt, const char *dir);
/* What log_init() set up, for the startup line: level, components,
 * format, output. */
void log_describe(char *buf, int cap);
/* 1 once per SIGHUP that reopened (or tried to reopen) the log file; errno
 * of a failed reopen in *err, else 0. For whichever thread takes SIGHUP to
 * log it outside the signal handler. */
int log_take_reopened(int *err);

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

#endif
