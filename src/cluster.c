#include "proxy.h"
#include <time.h>
#include <sys/time.h>

/* ── recv_bulk (cluster discovery and version probe) ────────────────── */
/* Bounds each read() in recv_bulk(): a node that accepts the connection
 * but never answers (process hung, wrong service behind the port) would
 * otherwise block the caller forever. */
static void set_recv_timeout(int fd, int ms) {
    transport_recv_timeout(fd, ms);
}

/* Returns whatever arrived before EOF, an error or the receive timeout, so
 * callers check it with bulk_complete(). NULL with *out_len 0 on allocation failure: this also runs on the
 * refresh thread, where one failed allocation shouldn't end the process. */
static char *recv_bulk(int fd, size_t *out_len) {
    size_t cap = 65536, len = 0;
    *out_len = 0;
    char *buf = malloc(cap);
    if (!buf) {
        LOG_ERROR(LC_CLUSTER, "recv_bulk: out of memory");
        return NULL;
    }
    for (;;) {
        if (len + 1 >= cap) {
            cap *= 2;
            char *tmp = realloc(buf, cap);
            if (!tmp) {
                LOG_ERROR(LC_CLUSTER, "recv_bulk: out of memory growing to %zu bytes", cap);
                free(buf);
                return NULL;
            }
            buf = tmp;
        }
        ssize_t n = transport_read(fd, buf + len, cap - len - 1);
        if (n <= 0) break;
        len += n;
        buf[len] = '\0';
        if (buf[0] == '$') {
            char *eol = memchr(buf, '\n', len);
            if (!eol) continue;
            int bl = atoi(buf + 1);
            size_t h = (size_t)(eol - buf) + 1;
            if (len >= h + (size_t)bl + 2) break;
        } else if (buf[0] == '-' || buf[0] == '+') {
            if (memchr(buf, '\n', len)) break;
        }
    }
    *out_len = len;
    return buf;
}

/* A fresh TCP connection uses RESP2; the reply is a two-element array of bulk strings. */
static int fetch_rdma_port(const ClusterNode *node, int timeout_ms) {
    static const char cmd[] = "*3\r\n$6\r\nCONFIG\r\n$3\r\nGET\r\n$9\r\nrdma-port\r\n";
    static const char prefix[] = "*2\r\n$9\r\nrdma-port\r\n$";
    enum { PREFIX = sizeof(prefix) - 1, HEADER = PREFIX + 3 };
    char reply[HEADER + 5 + 2];
    int fd = tcp_connect_timeout(node->ip, node->port, timeout_ms);
    if (fd < 0) return -1;
    set_recv_timeout(fd, timeout_ms);
    int port = -1;
    size_t sent = 0;
    while (sent < sizeof(cmd) - 1) {
        ssize_t n = write(fd, cmd + sent, sizeof(cmd) - 1 - sent);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) goto done;
        sent += (size_t)n;
    }
    size_t used = 0;
    while (used < sizeof(reply)) {
        ssize_t n = read(fd, reply + used, sizeof(reply) - used);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        used += (size_t)n;
        if (memcmp(reply, prefix, used < PREFIX ? used : PREFIX)) break;
        if (used < HEADER) continue;
        if (reply[PREFIX] < '1' || reply[PREFIX] > '5' || memcmp(reply + PREFIX + 1, "\r\n", 2)) break;
        size_t digits = (size_t)(reply[PREFIX] - '0');
        if (used < HEADER + digits + 2) continue;
        if (used != HEADER + digits + 2 || memcmp(reply + HEADER + digits, "\r\n", 2)) break;
        int value = 0;
        for (size_t i = 0; i < digits; i++) {
            char ch = reply[HEADER + i];
            if (ch < '0' || ch > '9') goto done;
            value = value * 10 + (ch - '0');
        }
        if (value <= 65535) port = value;
        break;
    }
done:
    close(fd);
    return port;
}

static void discover_rdma_port(ClusterNode *node, int startup) {
    node->rdma_port = fetch_rdma_port(node, startup ? g_config.startup_fetch_timeout_ms : g_config.backend_connect_timeout_ms);
    if (startup && node->rdma_port <= 0) {
        LOG_CRITICAL(LC_CLUSTER, "node %s:%d: %s", node->ip, node->port,
                     node->rdma_port == 0 ? "rdma-port is disabled"
                                          : "CONFIG GET rdma-port failed or returned an invalid port; check TCP and ACL");
        exit(1);
    }
}

/* ── backend version probe ─────────────────────────────────────────── */
/* Compares dotted versions numerically, so "8.10.0" > "8.9.1". */
static int version_cmp(const char *a, const char *b) {
    for (int i = 0; i < 3; i++) {
        char *ea, *eb;
        long x = strtol(a, &ea, 10), y = strtol(b, &eb, 10);
        if (x != y) return x < y ? -1 : 1;
        a = *ea == '.' ? ea + 1 : ea;
        b = *eb == '.' ? eb + 1 : eb;
    }
    return 0;
}

/* Copies the value of an INFO "<field>:<value>" line into out, or "" if
 * info has no such line. */
static void info_field(const char *info, const char *field, char *out, size_t cap) {
    char key[64];
    snprintf(key, sizeof(key), "\n%s:", field);
    out[0] = '\0';
    const char *p = strstr(info, key);
    if (!p) return;
    p += strlen(key);
    size_t n = strcspn(p, "\r\n");
    snprintf(out, cap, "%.*s", (int)(n < cap ? n : cap - 1), p);
}

/* Parses the "module:name=<name>,ver=<ver>,..." lines of an INFO modules
 * section into out. Returns how many were found. */
static int info_modules(const char *info, BackendModule *out, int cap) {
    int n = 0;
    for (const char *p = strstr(info, "\nmodule:name="); p && n < cap; p = strstr(p + 1, "\nmodule:name=")) {
        p += strlen("\nmodule:name=");
        size_t len = strcspn(p, ",\r\n");
        snprintf(out[n].name, sizeof(out[n].name), "%.*s",
                 (int)(len < sizeof(out[n].name) ? len : sizeof(out[n].name) - 1), p);
        const char *ver = strstr(p, ",ver=");
        const char *eol = p + strcspn(p, "\r\n");
        out[n].ver = ver && ver < eol ? strtoll(ver + 5, NULL, 10) : 0;
        n++;
    }
    return n;
}

/* 1 if resp holds a whole bulk string. recv_bulk() returns whatever arrived
 * before SO_RCVTIMEO or EOF: a cut-off INFO would drop modules and fields,
 * a cut-off CLUSTER NODES would drop nodes and leave their slots unmapped. */
static int bulk_complete(const char *resp, size_t len) {
    if (len == 0 || resp[0] != '$') return 0;
    const char *eol = memchr(resp, '\n', len);
    if (!eol) return 0;
    long bl = strtol(resp + 1, NULL, 10);
    return bl >= 0 && len >= (size_t)(eol - resp) + 1 + (size_t)bl + 2;
}

/* Keeps only the modules in mods that are also in other, with the lower
 * of the two versions. Returns the new count. */
static int intersect_modules(BackendModule *mods, int n, const BackendModule *other, int nother) {
    int kept = 0;
    for (int i = 0; i < n; i++)
        for (int j = 0; j < nother; j++)
            if (!strcmp(mods[i].name, other[j].name)) {
                mods[kept] = mods[i];
                if (other[j].ver < mods[kept].ver) mods[kept].ver = other[j].ver;
                kept++;
                break;
            }
    return kept;
}

/* Records the lowest valkey_version and redis_version across nodes, and
 * the modules loaded on every node, via a blocking INFO server modules to
 * each, for INFO and HELLO to report. The oldest shard bounds what clients
 * can rely on, e.g. during a rolling upgrade, and a module only some
 * shards have would fail for keys on the others. Only nodes that own slots
 * are asked: a dead master stays in nodes[] until its index is reused, and
 * each one would cost a connect timeout on the refresh thread. The previous
 * values are kept if no node answers. Runs at startup and on every
 * topology publish only, so an in-place upgrade or a module load that
 * doesn't change the topology isn't seen until the next one. */
static void probe_backend_versions(const ClusterNode *nodes, int count, const int *has_slots) {
    static const char cmd[] = "*3\r\n$4\r\nINFO\r\n$6\r\nserver\r\n$7\r\nmodules\r\n";
    int ms = g_config.backend_connect_timeout_ms;
    char valkey_version[32] = "", redis_version[32] = "";
    BackendModule mods[MAX_BACKEND_MODULES], node_mods[MAX_BACKEND_MODULES];
    int nmods = 0, answered = 0, asked = 0;
    for (int i = 0; i < count; i++) {
        if (!has_slots[i]) continue;
        asked++;
        int fd = tcp_connect_timeout(nodes[i].ip, nodes[i].port, ms);
        if (fd < 0) continue;
        set_recv_timeout(fd, ms);
        if (transport_write(fd, cmd, sizeof(cmd) - 1) != (ssize_t)(sizeof(cmd) - 1)) {
            transport_close(fd);
            continue;
        }
        size_t len;
        char *resp = recv_bulk(fd, &len);
        transport_close(fd);
        if (bulk_complete(resp, len)) {
            char v[32], r[32];
            info_field(resp, "valkey_version", v, sizeof(v));
            info_field(resp, "redis_version", r, sizeof(r));
            if (v[0] && (!valkey_version[0] || version_cmp(v, valkey_version) < 0))
                snprintf(valkey_version, sizeof(valkey_version), "%s", v);
            if (r[0] && (!redis_version[0] || version_cmp(r, redis_version) < 0))
                snprintf(redis_version, sizeof(redis_version), "%s", r);
            int n = info_modules(resp, node_mods, MAX_BACKEND_MODULES);
            if (answered++ == 0) {
                memcpy(mods, node_mods, sizeof(*mods) * (size_t)n);
                nmods = n;
            } else {
                nmods = intersect_modules(mods, nmods, node_mods, n);
            }
        }
        free(resp);
    }
    if (asked && !answered)
        LOG_WARN(LC_CLUSTER, "version probe: none of %d shard(s) answered INFO, keeping the previous versions", asked);
    else if (answered < asked)
        LOG_WARN(LC_CLUSTER, "version probe: %d of %d shard(s) didn't answer INFO", asked - answered, asked);
    if (valkey_version[0] || redis_version[0]) {
        LOG_INFO(LC_CLUSTER, "backend versions (lowest across %d shard(s)): valkey=%s redis=%s modules=%d", answered,
                 valkey_version[0] ? valkey_version : "-", redis_version[0] ? redis_version : "-", nmods);
        info_set_backend_info(valkey_version, redis_version, mods, nmods);
    }
}

/* Exact match against one comma-separated token in a CLUSTER NODES flags
 * field (e.g. "master,fail") -- a substring search would also match "fail"
 * inside "fail?" (PFAIL), which must stay distinct from confirmed FAIL. */
static int has_flag(const char *flags, const char *want) {
    char tmp[128];
    snprintf(tmp, sizeof(tmp), "%s", flags);
    for (char *tok = strtok(tmp, ","); tok; tok = strtok(NULL, ","))
        if (strcmp(tok, want) == 0) return 1;
    return 0;
}

/* ── CLUSTER NODES ──────────────────────────────────────────────────── */
/* Parses into caller-owned buffers instead of the global topology, so both
 * the one-shot startup discovery and the periodic background refresh can
 * share this without either one touching live global state mid-parse.
 * out_slot must already be initialized (typically all -1) by the caller. */
static void parse_cluster_nodes_into(const char *data, ClusterNode *out_nodes, int *out_count, int *out_slot,
                                     ReplicaNode *out_reps, int *out_rcount, int verbose) {
    *out_rcount = 0;
    char buf[65536];
    size_t dlen = strlen(data);
    /* Logged when it starts happening, not on every refresh cycle. Only one
     * thread parses at a time (startup, then the refresh thread). */
    static int was_truncated;
    if (dlen >= sizeof(buf) && !was_truncated)
        LOG_WARN(LC_CLUSTER,
                 "CLUSTER NODES reply is %zu bytes, only the first %zu are parsed; nodes past that are missed", dlen,
                 sizeof(buf) - 1);
    was_truncated = dlen >= sizeof(buf);
    snprintf(buf, sizeof(buf), "%s", data);
    char *p = buf;
    while (*p && *out_count < MAX_NODES) {
        char *eol = strchr(p, '\n');
        char saved = 0;
        if (eol) {
            saved = *eol;
            *eol = '\0';
        }
        char *cr = strchr(p, '\r');
        if (cr) *cr = '\0';
        if (*p == '\0') {
            p = eol ? eol + 1 : p + strlen(p);
            continue;
        }

        char id[64], addr[128], flags[128], master[64], ping[32], pong[32], epoch[32], st[32];
        int nc = 0;
        if (sscanf(p, "%63s %127s %127s %63s %31s %31s %31s %31s%n", id, addr, flags, master, ping, pong, epoch, st,
                   &nc) < 8) {
            if (eol) *eol = saved;
            p = eol ? eol + 1 : p + strlen(p);
            continue;
        }
        /* Only masters take live traffic; replicas are never routed to
         * (the slot map only ever points at a master index), so skip them
         * here rather than pooling/connecting to them for nothing. A
         * master with confirmed FAIL has no reachable data either, so
         * skip it too -- its slots are left unmapped (-1) and any command
         * that hashes there gets the existing "slot not mapped" error
         * instead of a connection to a dead node. PFAIL ("fail?", not yet
         * confirmed by cluster consensus) is kept -- the node may still be
         * reachable. */
        int is_master = (strstr(flags, "master") != NULL);
        int is_failed = has_flag(flags, "fail");
        /* A reachable replica is kept apart, for CONFIG GET/SET only (see
         * handle_config_cmd() in fanout.c). */
        int is_replica = has_flag(flags, "slave") || has_flag(flags, "replica");
        if (is_replica && !is_failed && !has_flag(flags, "noaddr") && !has_flag(flags, "handshake") &&
            *out_rcount < MAX_REPLICAS) {
            char raddr[128];
            snprintf(raddr, sizeof(raddr), "%s", addr);
            char *rat = strchr(raddr, '@');
            if (rat) *rat = '\0';
            char *rcolon = strrchr(raddr, ':');
            if (rcolon) {
                *rcolon = '\0';
                int rport = atoi(rcolon + 1);
                if (raddr[0] && rport > 0) {
                    ReplicaNode *r = &out_reps[(*out_rcount)++];
                    snprintf(r->node.node_id, sizeof(r->node.node_id), "%.63s", id);
                    snprintf(r->node.ip, sizeof(r->node.ip), "%.63s", raddr);
                    snprintf(r->node.flags, sizeof(r->node.flags), "%.127s", flags);
                    r->node.is_master = 0;
                    r->node.port = rport;
                    r->node.rdma_port = 0;
                    snprintf(r->master_id, sizeof(r->master_id), "%.63s", master);
                }
            }
        }
        if (!is_master || is_failed) {
            if (verbose) LOG_DEBUG(LC_CLUSTER, "skipping node %s %s (flags=%s)", id, addr, flags);
            if (eol) *eol = saved;
            p = eol ? eol + 1 : p + strlen(p);
            continue;
        }

        char *at = strchr(addr, '@');
        if (at) *at = '\0';
        char *colon = strrchr(addr, ':');
        if (!colon) {
            if (eol) *eol = saved;
            p = eol ? eol + 1 : p + strlen(p);
            continue;
        }
        *colon = '\0';
        int nport = atoi(colon + 1);
        if (!addr[0] || nport == 0) {
            if (eol) *eol = saved;
            p = eol ? eol + 1 : p + strlen(p);
            continue;
        }

        int ni = *out_count;
        ClusterNode *nd = &out_nodes[(*out_count)++];
        snprintf(nd->node_id, sizeof(nd->node_id), "%.63s", id);
        snprintf(nd->ip, sizeof(nd->ip), "%.63s", addr);
        nd->port = nport;
        nd->rdma_port = 0;
        snprintf(nd->flags, sizeof(nd->flags), "%.127s", flags);
        nd->is_master = 1;

        /* parse slot ranges */
        const char *tp = p + nc;
        while (*tp) {
            while (*tp == ' ' || *tp == '\t') tp++;
            if (!*tp) break;
            char tok[32];
            int ti = 0;
            while (*tp && *tp != ' ' && *tp != '\t' && ti < 31) tok[ti++] = *tp++;
            tok[ti] = '\0';
            if (tok[0] == '[') continue;
            char *dash = strchr(tok, '-');
            if (dash) {
                int s = atoi(tok), e = atoi(dash + 1);
                if (s >= 0 && e < CLUSTER_SLOTS && s <= e)
                    for (int x = s; x <= e; x++) out_slot[x] = ni;
            } else {
                int s = atoi(tok);
                if (s >= 0 && s < CLUSTER_SLOTS) out_slot[s] = ni;
            }
        }
        if (eol) *eol = saved;
        p = eol ? eol + 1 : p + strlen(p);
    }
}

/* Connect to ip:port, run CLUSTER NODES, parse into caller-owned buffers.
 * Returns 0 on success, -1 on any failure -- never exits, so it is safe to
 * call from the background refresh thread once the process is serving
 * traffic (unlike fetch_cluster_nodes() below, which is startup-only and
 * fatal on failure). */
static int fetch_cluster_nodes_from(const char *ip, int port, ClusterNode *out_nodes, int *out_count, int *out_slot,
                                    ReplicaNode *out_reps, int *out_rcount) {
    /* Short timeout, not startup-fetch-timeout-ms (5s by default): this runs every refresh
     * cycle, and a cycle where every candidate source is down (the
     * last-good source, then each known node in turn) pays one timeout per
     * candidate -- at 5s that would stretch a single cycle out to 5+ seconds
     * per dead node, badly slowing down how fast a real failover gets
     * noticed. */
    int fd = tcp_connect_timeout(ip, port, g_config.backend_connect_timeout_ms);
    if (fd < 0) return -1;
    /* Without it, one node that accepts but never answers would stall this
     * thread for good, and no later failover would ever be noticed. */
    set_recv_timeout(fd, g_config.backend_connect_timeout_ms);
    ssize_t wn = transport_write(fd, CLUSTER_NODES_CMD, strlen(CLUSTER_NODES_CMD));
    if (wn < 0) {
        transport_close(fd);
        return -1;
    }
    size_t len;
    char *resp = recv_bulk(fd, &len);
    transport_close(fd);
    /* An error reply, a timeout or a cut-off reply: try the next source. */
    if (!bulk_complete(resp, len)) {
        free(resp);
        return -1;
    }
    char *body = resp;
    if (resp[0] == '$') {
        char *eol = memchr(resp, '\n', len);
        if (eol) body = eol + 1;
    }
    *out_count = 0;
    for (int i = 0; i < CLUSTER_SLOTS; i++) out_slot[i] = -1;
    /* Quiet by design: this runs every refresh cycle forever, and most
     * cycles see the same handful of replicas/failed masters skipped again
     * -- logging each one would spam the log with no new information.
     * reconcile_and_publish() already prints whenever something actually
     * changes, which is the signal worth surfacing here. */
    parse_cluster_nodes_into(body, out_nodes, out_count, out_slot, out_reps, out_rcount, /*verbose=*/0);
    free(resp);
    return 0;
}

void fetch_cluster_nodes(void) {
    LOG_INFO(LC_CLUSTER, "fetching cluster topology from seed %s:%d via TCP", g_config.server_ip, g_config.server_port);
    /* Startup discovery may wait longer than the refresh thread: nothing is
     * serving yet. startup-fetch-timeout-ms bounds the connect and each read. */
    int fd = tcp_connect_timeout(g_config.server_ip, g_config.server_port, g_config.startup_fetch_timeout_ms);
    if (fd < 0) {
        LOG_CRITICAL(LC_CLUSTER, "can't reach the seed node %s:%d", g_config.server_ip, g_config.server_port);
        exit(1);
    }
    set_recv_timeout(fd, g_config.startup_fetch_timeout_ms);
    ssize_t wn = transport_write(fd, CLUSTER_NODES_CMD, strlen(CLUSTER_NODES_CMD));
    if (wn < 0) {
        LOG_CRITICAL(LC_CLUSTER, "write CLUSTER NODES to %s:%d: %s", g_config.server_ip, g_config.server_port,
                     strerror(errno));
        transport_close(fd);
        exit(1);
    }
    size_t len;
    char *resp = recv_bulk(fd, &len);
    transport_close(fd);
    if (len > 0 && resp[0] == '-') {
        /* Up to the first CR/LF: the error line, without its terminator. */
        int elen = 0;
        while ((size_t)elen < len && resp[elen] != '\r' && resp[elen] != '\n') elen++;
        LOG_CRITICAL(LC_CLUSTER, "CLUSTER NODES failed: %.*s", elen, resp);
        free(resp);
        exit(1);
    }
    if (!bulk_complete(resp, len)) {
        /* Timed out, closed early, or not a bulk reply at all: parsing a
         * partial node list would leave the missing nodes' slots unmapped. */
        LOG_CRITICAL(LC_CLUSTER, "no complete CLUSTER NODES reply from %s:%d within %dms (got %zu bytes)",
                     g_config.server_ip, g_config.server_port, g_config.startup_fetch_timeout_ms, len);
        free(resp);
        exit(1);
    }
    char *body = resp;
    if (resp[0] == '$') {
        char *eol = memchr(resp, '\n', len);
        if (eol) body = eol + 1;
    }

    /* This is the one-time startup discovery: it runs single-threaded,
     * before any worker thread exists, so writing the global topology
     * directly (no lock, no reconcile) is safe -- same as before this
     * feature existed. */
    g_node_count = 0;
    memset(g_slot_map, -1, sizeof(g_slot_map));
    parse_cluster_nodes_into(body, g_nodes, &g_node_count, g_slot_map, g_replicas, &g_replica_count, /*verbose=*/1);
    if (g_config.backend_rdma) {
        for (int i = 0; i < g_node_count; i++) discover_rdma_port(&g_nodes[i], 1);
        for (int i = 0; i < g_replica_count; i++) discover_rdma_port(&g_replicas[i].node, 1);
    }
    memset(g_replica_gen, 0, sizeof(g_replica_gen));
    for (int i = 0; i < g_replica_count; i++) g_replica_alive[i] = 1;
    free(resp);
    memset(g_node_gen, 0, sizeof(g_node_gen));
    memset(g_node_has_slots, 0, sizeof(g_node_has_slots));
    for (int s = 0; s < CLUSTER_SLOTS; s++)
        if (g_slot_map[s] >= 0) g_node_has_slots[g_slot_map[s]] = 1;
    atomic_store_explicit(&g_topology_version, 1, memory_order_release);

    LOG_INFO(LC_CLUSTER, "discovered %d cluster node(s)", g_node_count);
    for (int i = 0; i < g_node_count; i++)
        LOG_INFO(LC_CLUSTER, "node [%d] %s:%d flags=%s %s", i, g_nodes[i].ip, g_nodes[i].port, g_nodes[i].flags,
                 g_nodes[i].is_master ? "(master)" : "(replica)");
    LOG_INFO(LC_CLUSTER, "discovered %d replica(s) (used by CONFIG GET/SET only)", g_replica_count);
    for (int i = 0; i < g_replica_count; i++)
        LOG_INFO(LC_CLUSTER, "replica [r%d] %s:%d replica of %.12s", i, g_replicas[i].node.ip, g_replicas[i].node.port,
                 g_replicas[i].master_id);
    probe_backend_versions(g_nodes, g_node_count, g_node_has_slots);
}

/* ── periodic topology refresh ──────────────────────────────────────── */
/* How long (wall-clock seconds) index i's owning master has been missing
 * from the latest discovery with nobody else having taken over its slots.
 * File-local: only ever touched from the single background refresh thread,
 * so it needs no locking of its own. */
static time_t fail_since[MAX_NODES];
/* Latches the grace-period gen bump to a single edge instead of firing on
 * every refresh once the threshold has passed. Cleared as soon as index i
 * is matched again. */
static int grace_released[MAX_NODES];

/* Last known owning index for each slot, kept even after that index's
 * master has dropped out of discovery and g_slot_map has gone unmapped
 * (-1) for it. This is deliberately a *different* array from g_slot_map:
 * g_slot_map must go unmapped immediately so routing fails fast instead of
 * hammering a dead address (see the design note above), but the fallback
 * "did a new node_id take over an old index's slots" match below needs the
 * pre-outage ownership to still be there whenever the promoted replica
 * shows up -- which may be many refresh cycles later. Seeded from the live
 * slot map the first time this runs. */
static int owner_idx[CLUSTER_SLOTS];
static int owner_idx_seeded = 0;

/* Nudges every worker out of its blocking el_poll(-1) right away instead of
 * leaving it to notice g_topology_version changed only whenever it next
 * wakes up for unrelated client/backend traffic. Best-effort: a worker
 * whose wake_w isn't ready yet (still starting up) or whose pipe is
 * momentarily full (a wake is already pending for it) is simply skipped --
 * either way it will still pick up the new topology, just not instantly. */
void wake_all_workers(void) {
    int nw = g_config.worker_thread_no; /* clamped to [1, MAX_WORKERS] by parse_conf() */
    for (int i = 0; i < nw; i++) {
        int fd = g_workers[i].wake_w;
        if (fd < 0) continue;
        char b = 1;
        ssize_t r = write(fd, &b, 1);
        (void)r;
    }
}

/* Reconciles a freshly discovered topology (dn/dcount/dslot) against the
 * live global one and publishes the result under g_topology_lock. Keeps
 * index assignment stable across refreshes:
 *   - same node_id found again                    -> same index, refreshed
 *   - a *different* node_id now owns an old        -> same index reused,
 *     index's slots (and that old node_id is gone)    gen++ (scenario 3:
 *                                                      failover to a promoted
 *                                                      replica)
 *   - an old index's slots have no claimant at all -> gen++ once the
 *     (grace period elapsed)                          fail-grace has elapsed
 *                                                      (scenario 2), slots
 *                                                      go unmapped (-1)
 *   - slots claimed by a node_id never seen before  -> brand new index
 *     (scenario 1)
 */
/* A failed query can reuse a port only for the same node at the same TCP endpoint. */
static int refreshed_rdma_port(const ClusterNode *node, const ClusterNode *old) {
    if (node->rdma_port >= 0) return node->rdma_port;
    if (old && old->port == node->port && !strcmp(old->ip, node->ip) && !strcmp(old->node_id, node->node_id))
        return old->rdma_port;
    return 0;
}

/* Reconciles freshly discovered replicas (dr/drcount) against the published
 * ones into reps/rgen/ralive/rcount: a node_id keeps its index; an address
 * change, or coming back, bumps gen; one no longer listed (failed or
 * removed) goes alive=0 with a gen bump; a new one is appended. Indices are
 * never reused, like the masters'. Returns 1 if anything changed. */
static int reconcile_replicas(ReplicaNode *dr, int drcount, ReplicaNode *reps, int *rgen, int *ralive,
                              int *rcount) {
    pthread_rwlock_rdlock(&g_topology_lock);
    memcpy(reps, g_replicas, sizeof(g_replicas));
    memcpy(rgen, g_replica_gen, sizeof(g_replica_gen));
    memcpy(ralive, g_replica_alive, sizeof(g_replica_alive));
    *rcount = g_replica_count;
    pthread_rwlock_unlock(&g_topology_lock);

    int changed = 0, seen[MAX_REPLICAS] = {0};
    for (int j = 0; j < drcount; j++) {
        int idx = -1;
        for (int i = 0; i < *rcount; i++)
            if (!strcmp(reps[i].node.node_id, dr[j].node.node_id)) {
                idx = i;
                break;
            }
        dr[j].node.rdma_port = refreshed_rdma_port(&dr[j].node, idx >= 0 ? &reps[idx].node : NULL);
        if (idx < 0) {
            if (*rcount >= MAX_REPLICAS) {
                LOG_WARN(LC_CLUSTER, "MAX_REPLICAS(%d) reached, ignoring replica %s:%d", MAX_REPLICAS, dr[j].node.ip,
                         dr[j].node.port);
                continue;
            }
            idx = (*rcount)++;
            reps[idx] = dr[j];
            rgen[idx] = 0;
            ralive[idx] = 1;
            changed = 1;
            LOG_INFO(LC_CLUSTER, "replica [r%d] %s:%d <-- NEW", idx, dr[j].node.ip, dr[j].node.port);
        } else if (!ralive[idx] || strcmp(reps[idx].node.ip, dr[j].node.ip) || reps[idx].node.port != dr[j].node.port ||
                   reps[idx].node.rdma_port != dr[j].node.rdma_port) {
            LOG_INFO(LC_CLUSTER, "replica [r%d] %s:%d <-- %s", idx, dr[j].node.ip, dr[j].node.port,
                     ralive[idx] ? "ADDRESS CHANGED" : "BACK");
            reps[idx] = dr[j];
            rgen[idx]++;
            ralive[idx] = 1;
            changed = 1;
        } else {
            reps[idx] = dr[j]; /* master_id may have changed */
        }
        seen[idx] = 1;
    }
    for (int i = 0; i < *rcount; i++)
        if (ralive[i] && !seen[i]) {
            LOG_INFO(LC_CLUSTER, "replica [r%d] %s:%d <-- GONE (failed or no longer a replica)", i, reps[i].node.ip,
                     reps[i].node.port);
            ralive[i] = 0;
            rgen[i]++;
            changed = 1;
        }
    return changed;
}

static void reconcile_and_publish(ClusterNode *dn, int dcount, int *dslot, ReplicaNode *dr, int drcount,
                                  const char *src_ip, int src_port) {
    time_t now = time(NULL);

    ClusterNode nodes[MAX_NODES];
    int gen[MAX_NODES], orig_gen[MAX_NODES];
    int old_slot[CLUSTER_SLOTS];
    int old_count;

    pthread_rwlock_rdlock(&g_topology_lock);
    memcpy(nodes, g_nodes, sizeof(nodes));
    memcpy(gen, g_node_gen, sizeof(gen));
    memcpy(old_slot, g_slot_map, sizeof(old_slot));
    old_count = g_node_count;
    pthread_rwlock_unlock(&g_topology_lock);
    memcpy(orig_gen, gen, sizeof(gen));
    if (!owner_idx_seeded) {
        memcpy(owner_idx, old_slot, sizeof(owner_idx));
        owner_idx_seeded = 1;
    }

    int count = old_count;
    int matched_old[MAX_NODES] = {0};
    int disc_to_idx[MAX_NODES];
    /* Marks index i as "worth calling out to the user this cycle": either a
     * brand new shard (scenario 1) or an existing shard's master address
     * changing under it (scenario 3, failover to a promoted replica). Not
     * set for scenario 2 (grace release) -- nothing new appeared there. */
    int is_new[MAX_NODES] = {0};

    for (int j = 0; j < dcount; j++) {
        int idx = -1;
        for (int i = 0; i < old_count; i++)
            if (strcmp(nodes[i].node_id, dn[j].node_id) == 0) {
                idx = i;
                break;
            }
        if (idx < 0) {
            /* Fallback: does dn[j] now own slots that used to belong to some
             * old index whose old node_id is nowhere in this round's
             * discovery any more? If so this is a failover onto a promoted
             * replica -- reuse that index instead of minting a new one. */
            for (int s = 0; s < CLUSTER_SLOTS && idx < 0; s++) {
                if (dslot[s] != j) continue;
                int cand = owner_idx[s];
                if (cand < 0) continue;
                int still_present = 0;
                for (int k = 0; k < dcount; k++)
                    if (strcmp(nodes[cand].node_id, dn[k].node_id) == 0) {
                        still_present = 1;
                        break;
                    }
                if (!still_present) idx = cand;
            }
        }
        dn[j].rdma_port = refreshed_rdma_port(&dn[j], idx >= 0 ? &nodes[idx] : NULL);
        if (idx >= 0) {
            matched_old[idx] = 1;
            int addr_changed = strcmp(nodes[idx].node_id, dn[j].node_id) != 0 || strcmp(nodes[idx].ip, dn[j].ip) != 0 ||
                               nodes[idx].port != dn[j].port || nodes[idx].rdma_port != dn[j].rdma_port;
            nodes[idx] = dn[j];
            nodes[idx].is_master = 1;
            if (addr_changed) {
                gen[idx]++;
                is_new[idx] = 1;
            }
            fail_since[idx] = 0;
            grace_released[idx] = 0;
            disc_to_idx[j] = idx;
        } else if (count < MAX_NODES) {
            int ni = count++;
            nodes[ni] = dn[j];
            nodes[ni].is_master = 1;
            gen[ni] = 0;
            fail_since[ni] = 0;
            grace_released[ni] = 0;
            matched_old[ni] = 1;
            is_new[ni] = 1;
            disc_to_idx[j] = ni;
        } else {
            LOG_WARN(LC_CLUSTER,
                     "MAX_NODES(%d) reached, dropping newly discovered "
                     "shard %s (%s:%d) -- its slots stay unmapped",
                     MAX_NODES, dn[j].node_id, dn[j].ip, dn[j].port);
            disc_to_idx[j] = -1;
        }
    }

    /* Old indices nobody claimed this round: either still transiently
     * missing (start/continue the grace timer) or grace has now elapsed
     * (bump gen once so worker_sync_topology flushes idle connections). */
    for (int i = 0; i < old_count; i++) {
        if (matched_old[i]) continue;
        if (fail_since[i] == 0) {
            fail_since[i] = now;
        } else if (!grace_released[i] &&
                   difftime(now, fail_since[i]) * 1000.0 > (double)g_config.cluster_node_fail_grace_ms) {
            gen[i]++;
            grace_released[i] = 1;
        }
    }

    int slot[CLUSTER_SLOTS];
    int has_slots[MAX_NODES] = {0};
    for (int s = 0; s < CLUSTER_SLOTS; s++) {
        int j = dslot[s];
        slot[s] = (j >= 0 && disc_to_idx[j] >= 0) ? disc_to_idx[j] : -1;
        /* Remember the last real owner even once slot[s] goes unmapped, so
         * a promoted replica discovered many cycles later can still be
         * recognized as taking over this index (see owner_idx above). */
        if (slot[s] >= 0) {
            owner_idx[s] = slot[s];
            has_slots[slot[s]] = 1;
        }
    }

    int changed = (count != old_count);
    if (!changed)
        for (int i = 0; i < old_count; i++)
            if (gen[i] != orig_gen[i]) {
                changed = 1;
                break;
            }
    if (!changed) changed = (memcmp(old_slot, slot, sizeof(slot)) != 0);

    static ReplicaNode reps[MAX_REPLICAS];
    int rgen[MAX_REPLICAS], ralive[MAX_REPLICAS], rcount;
    int rchanged = reconcile_replicas(dr, drcount, reps, rgen, ralive, &rcount);

    if (!changed && !rchanged) {
        LOG_DEBUG(LC_CLUSTER, "refresh from %s:%d: no change (%d master(s))", src_ip, src_port, count);
        return;
    }
    if (!changed) {
        /* Only the replicas changed: publish just those. */
        pthread_rwlock_wrlock(&g_topology_lock);
        memcpy(g_replicas, reps, sizeof(g_replicas));
        memcpy(g_replica_gen, rgen, sizeof(g_replica_gen));
        memcpy(g_replica_alive, ralive, sizeof(g_replica_alive));
        g_replica_count = rcount;
        pthread_rwlock_unlock(&g_topology_lock);
        atomic_fetch_add_explicit(&g_topology_version, 1, memory_order_release);
        wake_all_workers();
        return;
    }

    /* Only printed when the master set/topology actually changed this
     * round, with whatever's new/updated called out. */
    LOG_INFO(LC_CLUSTER, "current master(s) (%d), source=%s:%d", count, src_ip, src_port);
    for (int i = 0; i < count; i++)
        LOG_INFO(LC_CLUSTER, "master [%d] %s:%d%s", i, nodes[i].ip, nodes[i].port,
                 is_new[i] ? " <-- NEW/UPDATED MASTER" : "");

    pthread_rwlock_wrlock(&g_topology_lock);
    memcpy(g_nodes, nodes, sizeof(g_nodes));
    memcpy(g_node_gen, gen, sizeof(g_node_gen));
    memcpy(g_node_has_slots, has_slots, sizeof(g_node_has_slots));
    memcpy(g_slot_map, slot, sizeof(g_slot_map));
    g_node_count = count;
    memcpy(g_replicas, reps, sizeof(g_replicas));
    memcpy(g_replica_gen, rgen, sizeof(g_replica_gen));
    memcpy(g_replica_alive, ralive, sizeof(g_replica_alive));
    g_replica_count = rcount;
    pthread_rwlock_unlock(&g_topology_lock);
    atomic_fetch_add_explicit(&g_topology_version, 1, memory_order_release);
    wake_all_workers();

    LOG_INFO(LC_CLUSTER, "refresh published: %d node(s) (was %d), source=%s:%d", count, old_count, src_ip, src_port);
    probe_backend_versions(nodes, count, has_slots);
}

static int cached_rdma_port(const ClusterNode *node, const ClusterNode *known_nodes, int knc,
                            const ReplicaNode *known_reps, int krc) {
    for (int i = 0; i < knc; i++) {
        if (known_nodes[i].rdma_port > 0 && known_nodes[i].port == node->port &&
            !strcmp(known_nodes[i].ip, node->ip) && !strcmp(known_nodes[i].node_id, node->node_id))
            return known_nodes[i].rdma_port;
    }
    for (int i = 0; i < krc; i++) {
        if (known_reps[i].node.rdma_port > 0 && known_reps[i].node.port == node->port &&
            !strcmp(known_reps[i].node.ip, node->ip) && !strcmp(known_reps[i].node.node_id, node->node_id))
            return known_reps[i].node.rdma_port;
    }
    return 0;
}

/* Refresh RDMA ports without letting slow unchanged replicas delay failover
 * publication: reuse cached ports for unchanged endpoints, probe newly seen
 * primaries/replicas first, and bound steady-state re-probes with a shared
 * deadline and rotating cursor so runtime CONFIG SET rdma-port is still seen. */
static void refresh_rdma_ports(ClusterNode *dn, int dcount, ReplicaNode *dr, int drcount) {
    static unsigned rr_cursor = 0;
    ClusterNode known_nodes[MAX_NODES];
    static ReplicaNode known_reps[MAX_REPLICAS];
    int knc, krc;
    pthread_rwlock_rdlock(&g_topology_lock);
    knc = g_node_count;
    memcpy(known_nodes, g_nodes, sizeof(known_nodes));
    krc = g_replica_count;
    memcpy(known_reps, g_replicas, sizeof(known_reps));
    pthread_rwlock_unlock(&g_topology_lock);

    int timeout_ms = g_config.backend_connect_timeout_ms;
    int saw_new = 0;
    for (int i = 0; i < dcount; i++) {
        int cached = cached_rdma_port(&dn[i], known_nodes, knc, known_reps, krc);
        if (cached > 0) {
            dn[i].rdma_port = cached;
        } else {
            saw_new = 1;
            dn[i].rdma_port = fetch_rdma_port(&dn[i], timeout_ms);
        }
    }
    for (int i = 0; i < drcount; i++) {
        int cached = cached_rdma_port(&dr[i].node, known_nodes, knc, known_reps, krc);
        if (cached > 0) {
            dr[i].node.rdma_port = cached;
        } else {
            saw_new = 1;
            dr[i].node.rdma_port = fetch_rdma_port(&dr[i].node, timeout_ms);
        }
    }
    if (saw_new) return;

    int total = dcount + drcount;
    if (total <= 0) return;
    uint64_t deadline = mono_us() + (uint64_t)(timeout_ms > 0 ? timeout_ms : 1) * 1000ULL;
    unsigned start = rr_cursor++ % (unsigned)total;
    for (int k = 0; k < total; k++) {
        uint64_t now = mono_us();
        if (now >= deadline) break;
        int left_ms = (int)((deadline - now + 999ULL) / 1000ULL);
        int idx = (int)((start + (unsigned)k) % (unsigned)total);
        ClusterNode *target = idx < dcount ? &dn[idx] : &dr[idx - dcount].node;
        int probed = fetch_rdma_port(target, left_ms);
        if (probed >= 0) target->rdma_port = probed;
    }
}

static void *topology_refresh_loop(void *arg) {
    (void)arg;
    char last_ip[sizeof(g_config.server_ip)];
    snprintf(last_ip, sizeof(last_ip), "%s", g_config.server_ip);
    int last_port = g_config.server_port;
    /* Failed cycles in a row: a run of them is logged once when it starts
     * and once when it ends, not every interval. */
    int fail_streak = 0;
    for (;;) {
        /* Re-read every cycle: PROXY CONFIG SET may change it, and 0 pauses
         * refresh (checked again every second) without stopping the thread. */
        int interval_ms = __atomic_load_n(&g_config.cluster_refresh_interval_ms, __ATOMIC_RELAXED);
        int paused = interval_ms <= 0;
        if (paused) interval_ms = 1000;
        struct timespec ts;
        ts.tv_sec = interval_ms / 1000;
        ts.tv_nsec = (long)(interval_ms % 1000) * 1000000L;
        nanosleep(&ts, NULL);
        if (paused) continue;

        ClusterNode dn[MAX_NODES];
        static ReplicaNode dr[MAX_REPLICAS];
        int dcount = 0, dslot[CLUSTER_SLOTS], drcount = 0;
        int ok = fetch_cluster_nodes_from(last_ip, last_port, dn, &dcount, dslot, dr, &drcount);
        if (ok < 0) {
            /* Last source unreachable: fall back to any node we already know about,
             * so a permanently-down seed doesn't stall refresh forever. */
            ClusterNode fallback[MAX_NODES];
            int fcount;
            pthread_rwlock_rdlock(&g_topology_lock);
            fcount = g_node_count;
            memcpy(fallback, g_nodes, sizeof(fallback));
            pthread_rwlock_unlock(&g_topology_lock);
            for (int i = 0; i < fcount && ok < 0; i++) {
                if (fallback[i].port == last_port && strcmp(fallback[i].ip, last_ip) == 0) continue;
                ok = fetch_cluster_nodes_from(fallback[i].ip, fallback[i].port, dn, &dcount, dslot, dr, &drcount);
                if (ok == 0 && dcount > 0) {
                    snprintf(last_ip, sizeof(last_ip), "%s", fallback[i].ip);
                    last_port = fallback[i].port;
                }
            }
        }

        if (ok < 0) {
            if (fail_streak++ == 0)
                LOG_WARN(LC_CLUSTER, "refresh failed: all known nodes unreachable, keeping last-known-good topology");
            continue;
        }
        if (dcount == 0) {
            if (fail_streak++ == 0)
                LOG_WARN(LC_CLUSTER,
                         "refresh returned 0 master(s) from %s:%d, ignoring "
                         "(keeping last-known-good topology)",
                         last_ip, last_port);
            continue;
        }
        if (fail_streak) {
            LOG_INFO(LC_CLUSTER, "refresh recovered after %d failed cycle(s), source=%s:%d", fail_streak, last_ip,
                     last_port);
            fail_streak = 0;
        }
        if (g_config.backend_rdma) refresh_rdma_ports(dn, dcount, dr, drcount);
        reconcile_and_publish(dn, dcount, dslot, dr, drcount, last_ip, last_port);
    }
    return NULL;
}

void topology_start_refresh_thread(void) {
    static atomic_int started;
    if (__atomic_load_n(&g_config.cluster_refresh_interval_ms, __ATOMIC_RELAXED) <= 0) return;
    if (atomic_exchange(&started, 1)) return;
    pthread_t tid;
    if (pthread_create(&tid, NULL, topology_refresh_loop, NULL) != 0) {
        LOG_ERROR(LC_CLUSTER, "pthread_create(topology_refresh_loop) failed, topology refresh is off");
        atomic_store(&started, 0);
        return;
    }
    pthread_detach(tid);
    LOG_INFO(LC_CLUSTER, "topology refresh: every %dms (fail-grace=%dms)", g_config.cluster_refresh_interval_ms,
             g_config.cluster_node_fail_grace_ms);
}

/* ── CRC16 for slot computation ─────────────────────────────────────── */
static uint16_t crc16(const char *buf, int len) {
    uint16_t crc = 0;
    while (len--) {
        crc ^= (uint16_t)((unsigned char)*buf++) << 8;
        for (int i = 0; i < 8; i++) crc = (crc & 0x8000) ? (uint16_t)((crc << 1) ^ 0x1021) : (uint16_t)(crc << 1);
    }
    return crc;
}

int key_slot(const char *key, int klen) {
    const char *s = memchr(key, '{', klen);
    if (s) {
        const char *e = memchr(s + 1, '}', klen - (int)(s - key) - 1);
        if (e && e > s + 1) return crc16(s + 1, (int)(e - s) - 1) & 0x3FFF;
    }
    return crc16(key, klen) & 0x3FFF;
}
