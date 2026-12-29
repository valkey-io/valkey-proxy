#include "proxy.h"
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>

#define DEFAULT_BACKEND_CONNECT_TIMEOUT_MS  1000
#define DEFAULT_STARTUP_FETCH_TIMEOUT_MS    5000
#define DEFAULT_SHARED_CONNECTION_PER_NODE  4
#define DEFAULT_MAX_PIPELINE_INFLIGHT       256
#define DEFAULT_CLUSTER_REFRESH_INTERVAL_MS 500
#define DEFAULT_MAX_MULTIKEY_PAYLOAD        (64 * 1024 * 1024)

/* ── config parsing ─────────────────────────────────────────────────── */
/* For the reported_* settings, where a value cut short at a space or at
 * the field size would silently report something else. */
static void set_reported(const char *key, const char *line, const char *val, char *dst, size_t cap) {
    char extra[2];
    if (sscanf(line, "%*s %*s %1s", extra) == 1)
        LOG_WARN(LC_CONFIG, "%s takes one value without spaces; ignoring everything after \"%s\"", key, val);
    if (strlen(val) >= cap) LOG_WARN(LC_CONFIG, "%s is longer than %zu characters; truncating", key, cap - 1);
    snprintf(dst, cap, "%.*s", (int)(cap - 1), val);
}

/* For proxy-config-admin-users / proxy-config-readonly-users: appends val's
 * comma-separated user names to the list in dst, so the setting can be
 * split over several lines. Any mistake is fatal, since it decides who may
 * reconfigure the proxy. */
static void add_users(const char *path, int lineno, const char *key, const char *line, const char *val, char *dst,
                      size_t cap) {
    char extra[2];
    if (sscanf(line, "%*s %*s %1s", extra) == 1) {
        LOG_CRITICAL(LC_CONFIG, "%s:%d: %s takes a comma-separated list of users without spaces", path, lineno, key);
        exit(1);
    }
    for (const char *p = val;;) {
        const char *e = strchr(p, ',');
        size_t n = e ? (size_t)(e - p) : strlen(p);
        if (n == 0) {
            LOG_CRITICAL(LC_CONFIG, "%s:%d: %s has an empty user name", path, lineno, key);
            exit(1);
        }
        if (n == 7 && !strncmp(p, "default", 7))
            LOG_WARN(LC_CONFIG, "%s lists \"default\", which never has PROXY CONFIG access", key);
        if (!e) break;
        p = e + 1;
    }
    size_t used = strlen(dst);
    if (used + (used ? 1 : 0) + strlen(val) >= cap) {
        LOG_CRITICAL(LC_CONFIG, "%s:%d: %s lists more than %zu characters of user names", path, lineno, key, cap - 1);
        exit(1);
    }
    if (used) dst[used++] = ',';
    memcpy(dst + used, val, strlen(val) + 1);
}

/* A setting that only makes sense as a positive number: a 0 or negative
 * value is a mistake in the file, so refuse to start rather than guess. */
static void require_positive(const char *path, const char *name, int val) {
    if (val > 0) return;
    LOG_CRITICAL(LC_CONFIG, "%s: %s must be positive (got %d)", path, name, val);
    exit(1);
}

static void require_non_negative(const char *path, const char *name, int val) {
    if (val >= 0) return;
    LOG_CRITICAL(LC_CONFIG, "%s: %s can't be negative (got %d)", path, name, val);
    exit(1);
}

/* A file path or name option: refused rather than cut short. */
static void set_path(const char *path, int lineno, const char *key, const char *val, char *out, size_t cap) {
    if (strlen(val) >= cap) {
        LOG_CRITICAL(LC_CONFIG, "%s:%d: %s is longer than %zu characters", path, lineno, key, cap - 1);
        exit(1);
    }
    snprintf(out, cap, "%s", val);
}

void parse_conf(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) {
        LOG_CRITICAL(LC_CONFIG, "%s: %s", path, strerror(errno));
        exit(1);
    }
    g_config.worker_thread_no = 1;
    g_config.db = 0;
    snprintf(g_config.tls_auth_clients, sizeof(g_config.tls_auth_clients), "yes");
    g_config.tls_backend_verify_peer = 1;
    g_config.max_multikey_payload = DEFAULT_MAX_MULTIKEY_PAYLOAD;
    g_config.max_connection = DEFAULT_MAX_CONNECTIONS;
    g_config.cluster_refresh_interval_ms = DEFAULT_CLUSTER_REFRESH_INTERVAL_MS; /* 0 = periodic refresh disabled */
    g_config.cluster_node_fail_grace_ms = 10000;
    g_config.backend_connect_timeout_ms = DEFAULT_BACKEND_CONNECT_TIMEOUT_MS;
    g_config.startup_fetch_timeout_ms = DEFAULT_STARTUP_FETCH_TIMEOUT_MS;
    g_config.backend_multiplexing = 1;
    g_config.shared_connection_per_node = DEFAULT_SHARED_CONNECTION_PER_NODE;
    g_config.max_pipeline_inflight = DEFAULT_MAX_PIPELINE_INFLIGHT;
    g_config.transaction_replay_buffer_size = 1024 * 1024;
    int have_server_port = 0, have_port = 0;
    char line[512], key[64], val[448];
    int lineno = 0;
    while (fgets(line, sizeof(line), f)) {
        lineno++;
        const char *p = line;
        while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') p++;
        if (*p == '\0' || *p == '#') continue;
        int n = sscanf(p, "%63s %447s", key, val);
        if (n != 2) {
            LOG_CRITICAL(LC_CONFIG, "%s:%d: config option \"%s\" has no value", path, lineno, key);
            exit(1);
        }
#ifndef USE_TLS
        /* Refused rather than ignored: whoever sets one expects TLS. */
        if (!strncmp(key, "tls-", 4)) {
            LOG_CRITICAL(LC_CONFIG, "%s:%d: %s needs a build with TLS (make BUILD_TLS=yes)", path, lineno, key);
            exit(1);
        }
#endif
        if (!strcmp(key, "server-ip")) {
            if (strlen(val) >= sizeof(g_config.server_ip)) {
                LOG_CRITICAL(LC_CONFIG, "%s:%d: server-ip exceeds the maximum hostname length of %zu characters", path,
                             lineno, sizeof(g_config.server_ip) - 1);
                exit(1);
            }
            snprintf(g_config.server_ip, sizeof(g_config.server_ip), "%s", val);
        } else if (!strcmp(key, "server-port")) {
            g_config.server_port = atoi(val);
            have_server_port = 1;
        } else if (!strcmp(key, "bind")) {
            if (strlen(val) >= sizeof(g_config.bind_ip)) {
                LOG_CRITICAL(LC_CONFIG, "%s:%d: bind exceeds the maximum hostname length of %zu characters", path,
                             lineno, sizeof(g_config.bind_ip) - 1);
                exit(1);
            }
            snprintf(g_config.bind_ip, sizeof(g_config.bind_ip), "%s", val);
        } else if (!strcmp(key, "port")) {
            g_config.proxy_port = atoi(val);
            have_port = 1;
        } else if (!strcmp(key, "worker-thread-no"))
            g_config.worker_thread_no = atoi(val);
        else if (!strcmp(key, "db"))
            g_config.db = atoi(val);
        else if (!strcmp(key, "unix-socket"))
            snprintf(g_config.unix_socket_path, 256, "%.255s", val);
        else if (!strcmp(key, "tls-cert-file"))
            set_path(path, lineno, key, val, g_config.tls_cert_file, sizeof(g_config.tls_cert_file));
        else if (!strcmp(key, "tls-key-file"))
            set_path(path, lineno, key, val, g_config.tls_key_file, sizeof(g_config.tls_key_file));
        else if (!strcmp(key, "tls-ca-cert-file"))
            set_path(path, lineno, key, val, g_config.tls_ca_cert_file, sizeof(g_config.tls_ca_cert_file));
        else if (!strcmp(key, "tls-ca-cert-dir"))
            set_path(path, lineno, key, val, g_config.tls_ca_cert_dir, sizeof(g_config.tls_ca_cert_dir));
        else if (!strcmp(key, "tls-auth-clients")) {
            if (strcmp(val, "yes") != 0 && strcmp(val, "no") != 0 && strcmp(val, "optional") != 0) {
                LOG_CRITICAL(LC_CONFIG, "%s:%d: tls-auth-clients must be yes, no or optional", path, lineno);
                exit(1);
            }
            set_path(path, lineno, key, val, g_config.tls_auth_clients, sizeof(g_config.tls_auth_clients));
        } else if (!strcmp(key, "tls-backend-verify-peer")) {
            if (strcmp(val, "yes") != 0 && strcmp(val, "no") != 0) {
                LOG_CRITICAL(LC_CONFIG, "%s:%d: %s must be yes or no", path, lineno, key);
                exit(1);
            }
            g_config.tls_backend_verify_peer = !strcmp(val, "yes");
        } else if (!strcmp(key, "tls-backend-ca-cert-file"))
            set_path(path, lineno, key, val, g_config.tls_backend_ca_cert_file,
                     sizeof(g_config.tls_backend_ca_cert_file));
        else if (!strcmp(key, "tls-backend-ca-cert-dir"))
            set_path(path, lineno, key, val, g_config.tls_backend_ca_cert_dir,
                     sizeof(g_config.tls_backend_ca_cert_dir));
        else if (!strcmp(key, "tls-backend-cert-file"))
            set_path(path, lineno, key, val, g_config.tls_backend_cert_file, sizeof(g_config.tls_backend_cert_file));
        else if (!strcmp(key, "tls-backend-key-file"))
            set_path(path, lineno, key, val, g_config.tls_backend_key_file, sizeof(g_config.tls_backend_key_file));
        else if (!strcmp(key, "tls-backend-server-name"))
            set_path(path, lineno, key, val, g_config.tls_backend_server_name,
                     sizeof(g_config.tls_backend_server_name));
        else if (!strcmp(key, "max-multikey-payload"))
            g_config.max_multikey_payload = atoi(val);
        else if (!strcmp(key, "max-connection"))
            g_config.max_connection = atoi(val);
        else if (!strcmp(key, "cluster-refresh-interval-ms"))
            g_config.cluster_refresh_interval_ms = atoi(val);
        else if (!strcmp(key, "cluster-node-fail-grace-ms"))
            g_config.cluster_node_fail_grace_ms = atoi(val);
        else if (!strcmp(key, "backend-connect-timeout-ms"))
            g_config.backend_connect_timeout_ms = atoi(val);
        else if (!strcmp(key, "startup-fetch-timeout-ms"))
            g_config.startup_fetch_timeout_ms = atoi(val);
        else if (!strcmp(key, "backend-multiplexing"))
            g_config.backend_multiplexing = (!strcmp(val, "yes"));
        else if (!strcmp(key, "shared-connection-per-node"))
            g_config.shared_connection_per_node = atoi(val);
        else if (!strcmp(key, "max-pipeline-inflight"))
            g_config.max_pipeline_inflight = atoi(val);
        else if (!strcmp(key, "transaction-replay-buffer-size"))
            g_config.transaction_replay_buffer_size = atoi(val);
        else if (!strcmp(key, "min-normal-connection"))
            g_pool_min[POOL_NORMAL] = atoi(val);
        else if (!strcmp(key, "max-normal-connection"))
            g_pool_max[POOL_NORMAL] = atoi(val);
        else if (!strcmp(key, "min-blocking-connection"))
            g_pool_min[POOL_BLOCKING] = atoi(val);
        else if (!strcmp(key, "max-blocking-connection"))
            g_pool_max[POOL_BLOCKING] = atoi(val);
        else if (!strcmp(key, "min-subscription-connection"))
            g_pool_min[POOL_SUBSCRIPTION] = atoi(val);
        else if (!strcmp(key, "max-subscription-connection"))
            g_pool_max[POOL_SUBSCRIPTION] = atoi(val);
        else if (!strcmp(key, "min-transaction-connection"))
            g_pool_min[POOL_TRANSACTION] = atoi(val);
        else if (!strcmp(key, "max-transaction-connection"))
            g_pool_max[POOL_TRANSACTION] = atoi(val);
        else if (!strcmp(key, "min-acl-connection"))
            g_pool_min[POOL_ACL] = atoi(val);
        else if (!strcmp(key, "max-acl-connection"))
            g_pool_max[POOL_ACL] = atoi(val);
        else if (!strcmp(key, "proxy-config-admin-users"))
            add_users(path, lineno, key, p, val, g_config.proxy_config_admin_users,
                      sizeof(g_config.proxy_config_admin_users));
        else if (!strcmp(key, "proxy-config-readonly-users"))
            add_users(path, lineno, key, p, val, g_config.proxy_config_readonly_users,
                      sizeof(g_config.proxy_config_readonly_users));
        else if (!strcmp(key, "config-command-enable")) {
            if (strcmp(val, "0") != 0 && strcmp(val, "1") != 0) {
                LOG_CRITICAL(LC_CONFIG, "%s:%d: config-command-enable must be 0 or 1", path, lineno);
                exit(1);
            }
            g_config.config_command_enable = atoi(val);
        } else if (!strcmp(key, "reported-version"))
            set_reported(key, p, val, g_config.reported_version, sizeof(g_config.reported_version));
        else if (!strcmp(key, "reported-role"))
            set_reported(key, p, val, g_config.reported_role, sizeof(g_config.reported_role));
        else if (!strcmp(key, "reported-modules"))
            set_reported(key, p, val, g_config.reported_modules, sizeof(g_config.reported_modules));
        else if (!strcmp(key, "log-level")) {
            int l = log_parse_level(val, -1);
            if (l < 0) {
                LOG_CRITICAL(LC_CONFIG,
                             "%s:%d: log-level must be one of trace, debug, info, warn, error, critical, off", path,
                             lineno);
                exit(1);
            }
            log_set_level(l);
        } else if (!strcmp(key, "log-path")) {
            if (strlen(val) >= sizeof(g_config.log_path)) {
                LOG_CRITICAL(LC_CONFIG, "%s:%d: log-path is longer than %zu characters", path, lineno,
                             sizeof(g_config.log_path) - 1);
                exit(1);
            }
            snprintf(g_config.log_path, sizeof(g_config.log_path), "%s", val);
        } else {
            LOG_CRITICAL(LC_CONFIG, "%s:%d: unknown config option \"%s\"", path, lineno, key);
            exit(1);
        }
    }
    fclose(f);

    /* The ports have no sensible default: a proxy listening on, or dialing,
     * port 0 would come up looking healthy and serve nothing. */
    if (!have_server_port || g_config.server_port < 1 || g_config.server_port > 65535) {
        LOG_CRITICAL(LC_CONFIG, "%s: server-port must be set to a port number between 1 and 65535", path);
        exit(1);
    }
    if (!have_port || g_config.proxy_port < 1 || g_config.proxy_port > 65535) {
        LOG_CRITICAL(LC_CONFIG, "%s: port must be set to a port number between 1 and 65535", path);
        exit(1);
    }
    if (g_config.worker_thread_no < 1 || g_config.worker_thread_no > MAX_WORKERS) {
        LOG_CRITICAL(LC_CONFIG, "%s: worker-thread-no must be between 1 and %d (got %d)", path, MAX_WORKERS,
                     g_config.worker_thread_no);
        exit(1);
    }
    require_non_negative(path, "db", g_config.db);
    /* backend-connect-timeout-ms: 0 would make every backend connect time
     * out at once, and as an SO_RCVTIMEO it means no timeout at all. */
    require_positive(path, "max-multikey-payload", g_config.max_multikey_payload);
    require_positive(path, "max-connection", g_config.max_connection);
    require_positive(path, "backend-connect-timeout-ms", g_config.backend_connect_timeout_ms);
    require_positive(path, "startup-fetch-timeout-ms", g_config.startup_fetch_timeout_ms);
    require_positive(path, "shared-connection-per-node", g_config.shared_connection_per_node);
    require_positive(path, "max-pipeline-inflight", g_config.max_pipeline_inflight);
    require_non_negative(path, "transaction-replay-buffer-size", g_config.transaction_replay_buffer_size);
    /* Shared connections are picked by slot % count, so the pool must hold
     * exactly this many at all times; with multiplexing off it's unused. */
    g_pool_min[POOL_SHARED] = g_pool_max[POOL_SHARED] =
        g_config.backend_multiplexing ? g_config.shared_connection_per_node : 0;
}

/* ── TCP / Unix helpers ─────────────────────────────────────────────── */
void set_nonblocking(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, fl | O_NONBLOCK);
}

/* timeout_ms bounds only the "still connecting" wait (TCP handshake in
 * flight); ECONNREFUSED and similar immediate errors return right away
 * regardless of it. The caller passes it because the right value differs
 * sharply by caller: fetch_cluster_nodes()'s one-shot
 * startup discovery (before any thread exists to block) can afford a
 * generous wait, but pool_new_fd() (worker thread, reconnecting to a
 * possibly still-booting promoted replica) and the periodic topology
 * refresh (its own thread, but retried every cycle) both want to fail fast
 * instead of tying up a thread for seconds on end. */
static int tcp_connect_ipv4(const char *ip, const char *host, int port, int timeout_ms) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        LOG_ERROR(LC_POOL, "socket: %s", strerror(errno));
        return -1;
    }
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1) {
        close(fd);
        return -1;
    }

    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);

    int ret = connect(fd, (struct sockaddr *)&a, sizeof(a));
    if (ret < 0 && errno != EINPROGRESS) {
        LOG_WARN(LC_POOL, "could not connect to Valkey at %s:%d: %s", ip, port, strerror(errno));
        close(fd);
        return -1;
    }

    if (ret != 0) {
        /* poll(), not select(): fd_set only holds fds below FD_SETSIZE
         * (1024), and with enough clients connected this fd is above it --
         * FD_SET would then abort under _FORTIFY_SOURCE (or write past
         * the fd_set without it). */
        struct pollfd pfd = {.fd = fd, .events = POLLOUT};
        int pr;
        do pr = poll(&pfd, 1, timeout_ms);
        while (pr < 0 && errno == EINTR);
        if (pr <= 0) {
            LOG_WARN(LC_POOL, "could not connect to Valkey at %s:%d: Connection timed out", ip, port);
            close(fd);
            return -1;
        }
        int err = 0;
        socklen_t elen = sizeof(err);
        getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen);
        if (err != 0) {
            LOG_WARN(LC_POOL, "could not connect to Valkey at %s:%d: %s", ip, port, strerror(err));
            close(fd);
            return -1;
        }
    }

    /* Pipelined commands sharing one backend connection go out as separate
     * small writes; under Nagle each would wait for the previous one's ACK. */
    int yes = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
#ifdef USE_TLS
    /* Still non-blocking here, so the handshake gets its own timeout_ms,
     * like the TCP connect. host, not ip: a configured hostname is what
     * the certificate names. */
    if (backend_tls_handshake(fd, host, port, timeout_ms) < 0) {
        close(fd);
        return -1;
    }
#else
    (void)host;
#endif
    fcntl(fd, F_SETFL, flags);
    return fd;
}

/* Numeric backend addresses avoid DNS entirely. Hostnames (including the
 * configured seed) are resolved on each connection, so pod IP changes are
 * picked up by topology refresh. The timeout bounds each TCP handshake;
 * getaddrinfo() uses the system resolver's own timeout. */
int tcp_connect_timeout(const char *host, int port, int timeout_ms) {
    struct in_addr numeric;
    if (inet_pton(AF_INET, host, &numeric) == 1) return tcp_connect_ipv4(host, host, port, timeout_ms);

    struct addrinfo hints = {0}, *addresses = NULL;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    int err = getaddrinfo(host, NULL, &hints, &addresses);
    if (err != 0) {
        LOG_WARN(LC_POOL, "could not resolve Valkey host %s: %s", host, gai_strerror(err));
        return -1;
    }

    int fd = -1;
    for (struct addrinfo *a = addresses; a; a = a->ai_next) {
        char ip[INET_ADDRSTRLEN];
        struct sockaddr_in *addr = (struct sockaddr_in *)a->ai_addr;
        if (!inet_ntop(AF_INET, &addr->sin_addr, ip, sizeof(ip))) continue;
        fd = tcp_connect_ipv4(ip, host, port, timeout_ms);
        if (fd >= 0) break;
    }
    freeaddrinfo(addresses);
    return fd;
}

/* Resolves the bind option to an IPv4 address: every interface if it is empty
 * or "*", the first address of a hostname. */
static int resolve_bind_address(const char *host, struct in_addr *out) {
    if (!host[0] || !strcmp(host, "*")) {
        out->s_addr = htonl(INADDR_ANY);
        return 0;
    }
    if (inet_pton(AF_INET, host, out) == 1) return 0;

    struct addrinfo hints = {0}, *addresses = NULL;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    int err = getaddrinfo(host, NULL, &hints, &addresses);
    if (err != 0) {
        LOG_CRITICAL(LC_MAIN, "bind %s: not an IPv4 address or a hostname that resolves to one: %s", host,
                     gai_strerror(err));
        return -1;
    }
    *out = ((struct sockaddr_in *)addresses->ai_addr)->sin_addr;
    freeaddrinfo(addresses);
    if (out->s_addr == htonl(INADDR_ANY)) {
        LOG_CRITICAL(LC_MAIN, "bind %s: resolves to 0.0.0.0; use \"*\" to listen on every interface", host);
        return -1;
    }
    return 0;
}

int create_tcp_listener(const char *ip, int port) {
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)port);
    if (resolve_bind_address(ip, &a.sin_addr) < 0) return -1;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        LOG_CRITICAL(LC_MAIN, "socket: %s", strerror(errno));
        return -1;
    }
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    set_nonblocking(fd);
    if (bind(fd, (struct sockaddr *)&a, sizeof(a)) < 0) {
        LOG_CRITICAL(LC_MAIN, "bind %s:%d: %s", ip[0] ? ip : "*", port, strerror(errno));
        close(fd);
        return -1;
    }
    if (listen(fd, 128) < 0) {
        LOG_CRITICAL(LC_MAIN, "listen %s:%d: %s", ip[0] ? ip : "*", port, strerror(errno));
        close(fd);
        return -1;
    }
    return fd;
}

int create_unix_listener(const char *path) {
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) {
        LOG_CRITICAL(LC_MAIN, "socket(unix): %s", strerror(errno));
        return -1;
    }
    set_nonblocking(fd);
    unlink(path);
    struct sockaddr_un a;
    memset(&a, 0, sizeof(a));
    a.sun_family = AF_UNIX;
    snprintf(a.sun_path, sizeof(a.sun_path), "%.107s", path);
    if (bind(fd, (struct sockaddr *)&a, sizeof(a)) < 0) {
        LOG_CRITICAL(LC_MAIN, "bind %s: %s", path, strerror(errno));
        close(fd);
        return -1;
    }
    if (listen(fd, 128) < 0) {
        LOG_CRITICAL(LC_MAIN, "listen %s: %s", path, strerror(errno));
        close(fd);
        return -1;
    }
    return fd;
}
