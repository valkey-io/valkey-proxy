#include "proxy.h"

/* ── pool stats (read by PROXY POOLS, see src/metrics.c) ────────────── */
/* Only the owning worker writes a pool's stats, so a relaxed load + store
 * is enough -- no locked read-modify-write on the hot path. */
static inline void stat_add(atomic_ullong *s, unsigned long long n) {
    atomic_store_explicit(s, atomic_load_explicit(s, memory_order_relaxed) + n, memory_order_relaxed);
}

static inline void stat_max(atomic_ullong *s, unsigned long long v) {
    if (v > atomic_load_explicit(s, memory_order_relaxed)) atomic_store_explicit(s, v, memory_order_relaxed);
}

/* Every CONN_AVAILABLE <-> CONN_IN_USE transition goes through here, so
 * p->in_use stays exact without rescanning p->conns. */
static void conn_set_state(ConnPool *p, PoolConn *c, ConnState state) {
    if (c->state == state) return;
    p->in_use += (state == CONN_IN_USE) ? 1 : -1;
    c->state = state;
}

/* Re-publish the gauges after anything that changes p->count, p->in_use or
 * p->wait_len. */
static void pool_stats_publish(ConnPool *p) {
    atomic_store_explicit(&p->stats.open, p->count, memory_order_relaxed);
    atomic_store_explicit(&p->stats.in_use, p->in_use, memory_order_relaxed);
    atomic_store_explicit(&p->stats.waiting, p->wait_len, memory_order_relaxed);
}

/* A parked client was just handed a connection: record how long it waited. */
static void pool_stats_handoff(ConnPool *p, ClientConn *client) {
    uint64_t waited = mono_us() - client->wait_since_us;
    stat_add(&p->stats.acquires, 1);
    stat_add(&p->stats.handoffs, 1);
    stat_add(&p->stats.wait_us_sum, waited);
    stat_max(&p->stats.wait_us_max, waited);
}

/* Hands c, checked out of p, to the fan-out sub that has waited longest in
 * p->sub_wait. 0 if none is waiting. */
static int pool_handoff_sub(Worker *w, ConnPool *p, PoolConn *c) {
    if (p->sub_wait_len == 0) return 0;
    FanoutSub *sub = p->sub_wait[0];
    memmove(p->sub_wait, p->sub_wait + 1, (size_t)(p->sub_wait_len - 1) * sizeof(FanoutSub *));
    p->sub_wait_len--;
    LOG_DEBUG(LC_POOL, "[worker %d] [pool:%s] fd=%d -> reassigned to a waiting fan-out sub-request (queue=%d)",
              w->thread_id, POOL_NAME[p->type], c->fd, p->sub_wait_len);
    c->waiting_client = NULL;
    c->epoch++;
    stat_add(&p->stats.acquires, 1);
    stat_add(&p->stats.handoffs, 1);
    pool_stats_publish(p);
    fanout_sub_resume(w, sub, c);
    return 1;
}

/* ── connection pool ────────────────────────────────────────────────── */
/* The node p connects to: a primary in topo.nodes, or a replica's. */
const ClusterNode *pool_node(const Worker *w, const ConnPool *p) {
    return p->replica ? &w->topo.replicas[p->node_idx].node : &w->topo.nodes[p->node_idx];
}

static int send_select(int fd, int db) {
    char cmd[64], num[16];
    int nl = snprintf(num, sizeof(num), "%d", db);
    int n = snprintf(cmd, sizeof(cmd), "*2\r\n$6\r\nSELECT\r\n$%d\r\n%s\r\n", nl, num);
    if (conn_write(fd, cmd, (size_t)n) != n) return -1;
    char resp[32];
    ssize_t r = conn_read(fd, resp, sizeof(resp) - 1);
    if (r <= 0) return -1;
    resp[r] = '\0';
    return (resp[0] == '+') ? 0 : -1;
}

int pool_new_fd(Worker *w, ConnPool *p) {
    const ClusterNode *node = pool_node(w, p);
    /* Short, configurable timeout (not startup discovery's 5s) -- this
     * runs on the worker thread, so a node that's momentarily unreachable
     * (a replica still finishing promotion, a node about to be grace-
     * released) would otherwise stall every client this worker is serving,
     * not just the one triggering the (re)connect. */
    int fd = tcp_connect_timeout(node->ip, node->port, g_config.backend_connect_timeout_ms);
    if (fd < 0) {
        stat_add(&p->stats.connect_failures, 1);
        return -1;
    }
    if (p->db != 0 && send_select(fd, p->db) < 0) {
        LOG_WARN(LC_POOL, "[worker %d] [pool:%s] node=%s:%d: SELECT %d failed, closing fd=%d", w->thread_id,
                 POOL_NAME[p->type], node->ip, node->port, p->db, fd);
        conn_close(fd);
        stat_add(&p->stats.connect_failures, 1);
        return -1;
    }
    stat_add(&p->stats.connects, 1);
    set_nonblocking(fd);
    if (fd < g_config.max_connection) w->backend_map[fd] = NULL;
    fd_watch(w, fd, EL_READABLE);
    return fd;
}

/* Creates AVAILABLE connections (via pool_new_fd, i.e. against whatever
 * address w->topo currently has for p->node_idx) until the pool reaches
 * `want` or p->max, whichever is smaller, stopping early on the first
 * connect failure -- a still-recovering backend gets picked up again next
 * time this (or the lazy pool_acquire_nb path) runs, rather than being
 * hammered in a tight retry loop. Safe to call on a pool that already has
 * live connections (unlike re-running pool_init, which would wipe them):
 * used both for a brand-new pool's initial warm-up and for topping an
 * existing pool back up after worker_sync_topology() flushes it. */
static void pool_fill_to(Worker *w, ConnPool *p, int want) {
    if (want <= 0) return;
    if (!p->conns) {
        p->conns = zcalloc((size_t)p->max, sizeof(PoolConn));
        if (!p->conns) return;
        p->cap = p->max;
    }
    const ClusterNode *node = pool_node(w, p);
    while (p->count < want && p->count < p->max) {
        int fd = pool_new_fd(w, p);
        if (fd < 0) {
            LOG_WARN(LC_POOL, "[worker %d] [pool:%s] node=%s:%d db=%d: connection %d failed, pool has %d of %d wanted",
                     w->thread_id, POOL_NAME[p->type], node->ip, node->port, p->db, p->count + 1, p->count, want);
            break;
        }
        PoolConn *c = &p->conns[p->count];
        c->fd = fd;
        c->state = CONN_AVAILABLE;
        c->db = p->db;
        c->pool = p;
        c->waiting_client = NULL;
        c->wbuf = NULL;
        c->wbuf_len = c->wbuf_off = c->wbuf_cap = 0;
        c->rbuf = NULL;
        c->rbuf_len = c->rbuf_cap = 0;
        c->acl_authenticating = 0;
        c->acl_is_login_probe = 0;
        c->acl_hello_login = 0;
        c->acl_hello_resp3 = 0;
        c->resp3 = 0;
        c->resp3_handshake = 0;
        c->resp3_probe = 0;
        c->resp3_deferred_cmd = NULL;
        c->resp3_deferred_len = c->resp3_deferred_cap = 0;
        c->discard_on_release = 0;
        c->txn_client = NULL;
        c->skip_replies = 0;
        if (fd < g_config.max_connection) w->backend_map[fd] = c;
        LOG_DEBUG(LC_POOL, "[worker %d] [pool:%s] new conn fd=%d node=%s:%d db=%d (%d/%d)", w->thread_id,
                  POOL_NAME[p->type], fd, node->ip, node->port, p->db, p->count + 1, p->max);
        p->count++;
        if (p->sub_wait_len > 0) {
            conn_set_state(p, c, CONN_IN_USE);
            pool_handoff_sub(w, p, c);
            continue;
        }
        /* Hand this brand-new connection straight to whoever's been parked
         * in wait_queue the longest instead of leaving it CONN_AVAILABLE --
         * otherwise a client that queued up while this pool had zero live
         * connections (e.g. its node just died) would never be woken even
         * once the pool is successfully repopulated, since nothing but
         * pool_release() ever drains wait_queue. Mirrors pool_release()'s
         * own waiter hand-off below. */
        if (p->wait_len > 0) {
            ClientConn *next = p->wait_queue[0];
            memmove(p->wait_queue, p->wait_queue + 1, (size_t)(p->wait_len - 1) * sizeof(ClientConn *));
            p->wait_len--;
            conn_set_state(p, c, CONN_IN_USE);
            c->waiting_client = next;
            c->epoch++;
            next->pending_conn = c;
            LOG_DEBUG(LC_POOL,
                      "[worker %d] [pool:%s] new conn fd=%d node=%s:%d db=%d -> reassigned to client-fd=%d (queue=%d)",
                      w->thread_id, POOL_NAME[p->type], fd, node->ip, node->port, p->db, next->fd, p->wait_len);
            pool_stats_handoff(p, next);
            resume_client_after_conn(w, next, c);
        }
    }
    pool_stats_publish(p);
}

void pool_init(Worker *w, ConnPool *p, PoolType type, int node_idx, int db) {
    pool_init_sized(w, p, type, node_idx, db, pool_max_load(type), pool_min_load(type));
}

/* pool_init() with a given max and min (the replicas' pools, see
 * worker_sync_topology()). */
void pool_init_sized(Worker *w, ConnPool *p, PoolType type, int node_idx, int db, int max, int min) {
    p->type = type;
    p->max = max;
    p->cap = 0;
    p->count = 0;
    p->in_use = 0;
    p->conns = NULL;
    p->node_idx = node_idx;
    p->db = db;
    p->el = w->el;
    p->wait_queue = NULL;
    p->wait_len = 0;
    p->wait_cap = 0;
    p->sub_wait = NULL;
    p->sub_wait_len = 0;
    p->sub_wait_cap = 0;
    pthread_mutex_init(&p->lock, NULL);
    /* p->stats needs no reset: pool_init() only ever runs on a NodePools
     * fresh from db_group_create()'s calloc (gen == -1), so it's still all
     * zeroes. Counters then keep counting across later topology changes. */
    if (type == POOL_SHARED) {
        mux_pool_init(w, p);
        return;
    }
    atomic_store_explicit(&p->stats.live, 1, memory_order_release);
    int want = min;
    const ClusterNode *node = pool_node(w, p);
    if (want == 0) {
        LOG_DEBUG(LC_POOL, "[worker %d] [pool:%s] node=%s:%d db=%d: 0/%d (on-demand)", w->thread_id, POOL_NAME[type],
                  node->ip, node->port, db, p->max);
        return;
    }
    pool_fill_to(w, p, want);
    /* Per pool detail is debug: a connection pool_fill_to() couldn't open
     * was already logged there as a warning. */
    LOG_DEBUG(LC_POOL, "[worker %d] [pool:%s] node=%s:%d db=%d: %d/%d connections ready", w->thread_id, POOL_NAME[type],
              node->ip, node->port, db, p->count, p->max);
}

/* Non-blocking acquire: returns NULL if pool is full (caller must enqueue). */
PoolConn *pool_acquire_nb(Worker *w, ConnPool *p) {
    for (int i = 0; i < p->count; i++) {
        if (p->conns[i].state == CONN_AVAILABLE) {
            conn_set_state(p, &p->conns[i], CONN_IN_USE);
            p->conns[i].epoch++;
            stat_add(&p->stats.acquires, 1);
            pool_stats_publish(p);
            return &p->conns[i];
        }
    }
    if (p->count < p->max) {
        if (!p->conns) {
            p->conns = zcalloc((size_t)p->max, sizeof(PoolConn));
            if (!p->conns) return NULL;
            p->cap = p->max;
        }
        int fd = pool_new_fd(w, p);
        if (fd >= 0) {
            const ClusterNode *node = pool_node(w, p);
            PoolConn *c = &p->conns[p->count];
            c->fd = fd;
            conn_set_state(p, c, CONN_IN_USE); /* fresh slot, so this counts it */
            c->db = p->db;
            c->pool = p;
            c->waiting_client = NULL;
            c->wbuf = NULL;
            c->wbuf_len = c->wbuf_off = c->wbuf_cap = 0;
            c->rbuf = NULL;
            c->rbuf_len = c->rbuf_cap = 0;
            c->acl_authenticating = 0;
            c->acl_is_login_probe = 0;
            c->acl_hello_login = 0;
            c->acl_hello_resp3 = 0;
            c->discard_on_release = 0;
            c->txn_client = NULL;
            c->skip_replies = 0;
            if (fd < g_config.max_connection) w->backend_map[fd] = c;
            LOG_DEBUG(LC_POOL, "[worker %d] [pool:%s] new conn fd=%d node=%s:%d db=%d (%d/%d)", w->thread_id,
                      POOL_NAME[p->type], fd, node->ip, node->port, p->db, p->count + 1, p->max);
            p->count++;
            stat_add(&p->stats.acquires, 1);
            pool_stats_publish(p);
            return c;
        }
    }
    return NULL;
}

void pool_enqueue_waiter(ConnPool *p, ClientConn *client) {
    if (p->wait_len == p->wait_cap) {
        int nc = p->wait_cap ? p->wait_cap * 2 : 8;
        ClientConn **tmp = zrealloc(p->wait_queue, (size_t)nc * sizeof(ClientConn *));
        if (!tmp) {
            LOG_ERROR(LC_POOL, "[pool:%s] out of memory growing the wait queue to %d, client-fd=%d not queued",
                      POOL_NAME[p->type], nc, client->fd);
            return;
        }
        p->wait_queue = tmp;
        p->wait_cap = nc;
    }
    p->wait_queue[p->wait_len++] = client;
    LOG_DEBUG(LC_POOL, "[pool:%s] pool full (%d/%d), client-fd=%d waits (queue=%d)", POOL_NAME[p->type], p->in_use,
              p->max, client->fd, p->wait_len);
    client->waiting_pool = p;
    client->wait_since_us = mono_us();
    stat_add(&p->stats.waits, 1);
    pool_stats_publish(p);
}

void pool_remove_waiter(ConnPool *p, ClientConn *client) {
    for (int i = 0; i < p->wait_len; i++) {
        if (p->wait_queue[i] == client) {
            memmove(&p->wait_queue[i], &p->wait_queue[i + 1], (size_t)(p->wait_len - i - 1) * sizeof(ClientConn *));
            p->wait_len--;
            stat_add(&p->stats.wait_abandoned, 1);
            pool_stats_publish(p);
            return;
        }
    }
}

/* Parks sub until one of p's connections is free (see
 * fanout_send_sub_pooled()). -1 if out of memory. */
int pool_enqueue_sub(ConnPool *p, FanoutSub *sub) {
    if (p->sub_wait_len == p->sub_wait_cap) {
        int nc = p->sub_wait_cap ? p->sub_wait_cap * 2 : 16;
        FanoutSub **tmp = zrealloc(p->sub_wait, (size_t)nc * sizeof(FanoutSub *));
        if (!tmp) return -1;
        p->sub_wait = tmp;
        p->sub_wait_cap = nc;
    }
    p->sub_wait[p->sub_wait_len++] = sub;
    sub->wait_pool = p;
    stat_add(&p->stats.waits, 1);
    pool_stats_publish(p);
    return 0;
}

void pool_remove_sub(ConnPool *p, FanoutSub *sub) {
    for (int i = 0; i < p->sub_wait_len; i++) {
        if (p->sub_wait[i] == sub) {
            memmove(&p->sub_wait[i], &p->sub_wait[i + 1], (size_t)(p->sub_wait_len - i - 1) * sizeof(FanoutSub *));
            p->sub_wait_len--;
            stat_add(&p->stats.wait_abandoned, 1);
            pool_stats_publish(p);
            break;
        }
    }
    sub->wait_pool = NULL;
}

/* After one of p's connections was destroyed instead of given back: opens
 * new ones for the subs still waiting, which nothing else would wake. If
 * none can be opened and p has none left, they're failed. */
void pool_kick_sub_waiters(Worker *w, ConnPool *p) {
    while (p->sub_wait_len > 0) {
        PoolConn *c = pool_acquire_nb(w, p);
        if (!c) break;
        pool_handoff_sub(w, p, c);
    }
    if (p->sub_wait_len > 0 && p->count == 0) {
        LOG_WARN(LC_POOL,
                 "[worker %d] [pool:%s] node=%s:%d: no connection can be opened, failing %d waiting fan-out "
                 "sub-request(s)",
                 w->thread_id, POOL_NAME[p->type], pool_node(w, p)->ip, pool_node(w, p)->port, p->sub_wait_len);
        while (p->sub_wait_len > 0) {
            FanoutSub *sub = p->sub_wait[--p->sub_wait_len];
            sub->wait_pool = NULL;
            stat_add(&p->stats.wait_failed, 1);
            fanout_sub_abort(w, sub);
        }
        pool_stats_publish(p);
    }
}

/* A pool's node has been confirmed permanently gone (grace period elapsed,
 * nobody else claimed its slots -- see worker_sync_topology()'s
 * !still_owns_slots branch): no future pool_release()/pool_fill_to() will
 * ever be able to service anyone still parked in p->wait_queue, since there
 * is no live or prospective connection left for this pool. Fail every
 * queued waiter with a clear error instead of leaving it hung forever. */
static void pool_fail_all_waiters(Worker *w, ConnPool *p, const char *msg) {
    while (p->sub_wait_len > 0) {
        FanoutSub *sub = p->sub_wait[--p->sub_wait_len];
        sub->wait_pool = NULL;
        stat_add(&p->stats.wait_failed, 1);
        fanout_sub_abort(w, sub);
    }
    for (int i = 0; i < p->wait_len; i++) {
        ClientConn *client = p->wait_queue[i];
        if (p->type == POOL_TRANSACTION) txn_cmd_failed(w, client);
        client_send_error(w, client, msg);
        client->pending_conn = NULL;
        client->hbuf_len = 0;
        client->pbuf_len = 0;
        client->using_pbuf = 0;
        client->waiting_pool = NULL;
        client->state = CS_READING_HDR;
        fd_watch(w, client->fd, EL_READABLE);
    }
    stat_add(&p->stats.wait_failed, (unsigned long long)p->wait_len);
    p->wait_len = 0;
    pool_stats_publish(p);
}

/* Close conn's current fd, open a fresh one against p's node_idx (using the
 * *current* w->topo address -- which may since have changed under this same
 * index, e.g. after a failover), and rewire it in place onto the same
 * PoolConn slot. Returns 0 on success; on failure the PoolConn itself is
 * destroyed (via pool_destroy_conn) and -1 is returned, since there is
 * nothing left to hand back to the caller. */
static int pool_reconnect_conn_or_destroy(Worker *w, PoolConn *c) {
    ConnPool *p = c->pool;
    int old_fd = c->fd;

    int newfd = pool_new_fd(w, p);
    if (newfd < 0) {
        pool_destroy_conn(w, c);
        return -1;
    }

    fd_unwatch(w, old_fd, EL_READABLE | EL_WRITABLE);
    if (old_fd >= 0) {
        if (old_fd < g_config.max_connection) w->backend_map[old_fd] = NULL;
        conn_close(old_fd);
    }
    zfree(c->wbuf);
    c->wbuf = NULL;
    c->wbuf_len = c->wbuf_off = c->wbuf_cap = 0;
    zfree(c->rbuf);
    c->rbuf = NULL;
    c->rbuf_len = c->rbuf_cap = 0;
    zfree(c->resp3_deferred_cmd);
    c->resp3_deferred_cmd = NULL;
    c->resp3_deferred_len = c->resp3_deferred_cap = 0;
    zfree(c->acl_q);
    c->acl_q = NULL;
    c->acl_q_head = c->acl_q_len = c->acl_q_cap = 0;
    zfree(c->acl_defer);
    c->acl_defer = NULL;
    c->acl_defer_len = c->acl_defer_cap = 0;

    c->fd = newfd;
    c->db = p->db;
    c->acl_authenticating = 0;
    c->acl_is_login_probe = 0;
    c->acl_hello_login = 0;
    c->acl_hello_resp3 = 0;
    /* New fd -- must renegotiate RESP3 from scratch, same reasoning as the
     * ACL auth reset just above. */
    c->resp3 = 0;
    c->resp3_handshake = 0;
    c->resp3_probe = 0;
    c->skip_replies = 0;
    if (newfd < g_config.max_connection) w->backend_map[newfd] = c;

    const ClusterNode *node = pool_node(w, p);
    LOG_INFO(LC_POOL, "[worker %d] [pool:%s] reconnected fd=%d node=%s:%d (topology change, was fd=%d)", w->thread_id,
             POOL_NAME[p->type], newfd, node->ip, node->port, old_fd);
    stat_add(&p->stats.reconnects, 1);
    stat_add(&p->stats.destroys, 1); /* old_fd, closed above */
    return 0;
}

void pool_release(Worker *w, PoolConn *c) {
    if (c->discard_on_release) {
        c->discard_on_release = 0;
        /* The underlying node identity moved on while this connection was
         * checked out (see worker_sync_topology()). Reconnect it to the
         * current address for its node_idx before handing it back to the
         * pool/a waiter -- this is what lets an in-flight failover finish
         * without disrupting whichever request currently holds it. */
        if (pool_reconnect_conn_or_destroy(w, c) < 0) return;
    }

    ConnPool *p = c->pool;
    const ClusterNode *nd = pool_node(w, p);
    /* A fan-out sub waiting here belongs to a request that already holds
     * other connections: it goes first, so they're all given back sooner. */
    if (pool_handoff_sub(w, p, c)) return;
    if (p->wait_len > 0) {
        ClientConn *next = p->wait_queue[0];
        memmove(p->wait_queue, p->wait_queue + 1, (size_t)(p->wait_len - 1) * sizeof(ClientConn *));
        p->wait_len--;
        LOG_DEBUG(LC_POOL,
                  "[worker %d] [pool:%s] release fd=%d node=%s:%d db=%d -> reassigned to client-fd=%d (queue=%d)",
                  w->thread_id, POOL_NAME[p->type], c->fd, nd->ip, nd->port, c->db, next->fd, p->wait_len);
        c->waiting_client = next;
        c->epoch++;
        next->pending_conn = c;
        pool_stats_handoff(p, next);
        pool_stats_publish(p);
        resume_client_after_conn(w, next, c);
    } else if (p->count > p->max && p->type != POOL_SHARED && !c->txn_client) {
        /* PROXY CONFIG SET lowered max-*-connection below what's open:
         * shrink as connections come back instead of keeping them idle. */
        pool_destroy_conn(w, c);
    } else {
        conn_set_state(p, c, CONN_AVAILABLE);
        c->waiting_client = NULL;
        int avail = p->count - p->in_use;
        LOG_DEBUG(LC_POOL, "[worker %d] [pool:%s] release fd=%d node=%s:%d db=%d -> available=%d max=%d waiting=%d",
                  w->thread_id, POOL_NAME[p->type], c->fd, nd->ip, nd->port, c->db, avail, p->max, p->wait_len);
        pool_stats_publish(p);
    }
}

/* Close a pool connection and remove it from the pool array. */
void pool_destroy_conn(Worker *w, PoolConn *c) {
    ConnPool *p = c->pool;
    const ClusterNode *nd = pool_node(w, p);

    /* Pinned to a transaction: every way a connection can die ends here, so
     * this is where the transaction learns it lost its WATCH / its queue. */
    if (c->txn_client) {
        ClientConn *tc = c->txn_client;
        c->txn_client = NULL;
        if (tc->txn_conn == c) txn_conn_gone(tc, c);
    }
    /* A client's own logged-in connection: forget it, so its next command
     * opens a new one instead of reusing this slot. */
    if (p->type == POOL_ACL && c->waiting_client && *acl_conn_slot(c->waiting_client, p) == c)
        *acl_conn_slot(c->waiting_client, p) = NULL;

    LOG_INFO(LC_POOL, "[worker %d] [pool:%s] destroy fd=%d node=%s:%d db=%d (pool count: %d->%d)", w->thread_id,
             POOL_NAME[p->type], c->fd, nd->ip, nd->port, c->db, p->count, p->count - 1);

    fd_unwatch(w, c->fd, EL_READABLE | EL_WRITABLE);
    if (c->fd >= 0) {
        if (c->fd < g_config.max_connection) w->backend_map[c->fd] = NULL;
        conn_close(c->fd);
    }

    zfree(c->wbuf);
    c->wbuf = NULL;
    zfree(c->rbuf);
    c->rbuf = NULL;
    zfree(c->resp3_deferred_cmd);
    c->resp3_deferred_cmd = NULL;
    /* The subs still queued here are their owner's to fail, or already
     * gone with it (see acl_fanout_conn_fail() and close_client()). */
    zfree(c->acl_q);
    c->acl_q = NULL;
    zfree(c->acl_defer);
    c->acl_defer = NULL;

    if (c->state == CONN_IN_USE) p->in_use--;
    int idx = (int)(c - p->conns);
    p->count--;
    if (idx < p->count) {
        p->conns[idx] = p->conns[p->count];
        PoolConn *moved = &p->conns[idx];
        if (moved->fd >= 0 && moved->fd < g_config.max_connection) w->backend_map[moved->fd] = moved;
        if (moved->waiting_client) {
            /* waiting_client means pending_conn ownership everywhere except
             * the pub/sub path (sub_conn ownership) and the ACL path
             * (acl_conns[node_idx] ownership, which stays set for the whole
             * lifetime of the dedicated connection, not just one in-flight
             * request -- see src/acl.c). */
            if (p->type == POOL_SUBSCRIPTION) {
                pubsub_conn_relocated(moved->waiting_client, &p->conns[p->count], moved);
            } else if (p->type == POOL_ACL) {
                /* moved used to live at &p->conns[p->count]. A HELLO AUTH
                 * login probe is owned via hello_auth_conn, not acl_conns[]
                 * (which may still hold the client's previous identity's
                 * conn for this node -- see hello.c). */
                ClientConn *wc = moved->waiting_client;
                if (wc->hello_auth_conn == &p->conns[p->count]) {
                    wc->hello_auth_conn = moved;
                } else {
                    *acl_conn_slot(wc, p) = moved;
                    if (wc->pending_conn == &p->conns[p->count]) wc->pending_conn = moved;
                }
            } else {
                moved->waiting_client->pending_conn = moved;
            }
        }
        if (moved->fanout_sub) moved->fanout_sub->conn = moved;
        /* A pinned transaction connection is owned via txn_conn whether or
         * not a request is in flight on it (waiting_client). */
        if (moved->txn_client && moved->txn_client->txn_conn == &p->conns[p->count])
            moved->txn_client->txn_conn = moved;
    }
    memset(&p->conns[p->count], 0, sizeof(PoolConn));
    stat_add(&p->stats.destroys, 1);
    pool_stats_publish(p);
    /* Fan-out subs waiting here are only woken by a connection given back:
     * this one won't be, so open another for them. Not to a node that
     * lost its slots: pool_flush_for_gen() fails them. */
    if (p->sub_wait_len > 0 && (p->replica || w->topo.node_has_slots[p->node_idx])) pool_kick_sub_waiters(w, p);
}

/* ── db group ───────────────────────────────────────────────────────── */
/* db_lock only guards the db_groups array itself (its realloc and
 * db_group_count) against PROXY POOLS reading it from another worker, so it
 * is never held across the blocking backend connects below. Only the owning
 * worker ever adds to its own db_groups, so building the new group's pools
 * outside the lock can't race with another creator. */
static DbGroup *db_group_create(Worker *w, int db) {
    pthread_mutex_lock(&w->db_lock);
    if (w->db_group_count == w->db_group_cap) {
        int nc = w->db_group_cap ? w->db_group_cap * 2 : 4;
        DbGroup *tmp = zrealloc(w->db_groups, (size_t)nc * sizeof(DbGroup));
        if (!tmp) {
            pthread_mutex_unlock(&w->db_lock);
            LOG_ERROR(LC_POOL, "[worker %d] db%d: out of memory growing the db group table", w->thread_id, db);
            return NULL;
        }
        w->db_groups = tmp;
        w->db_group_cap = nc;
    }
    pthread_mutex_unlock(&w->db_lock);
    /* Fixed at MAX_NODES regardless of the node count seen at creation time,
     * so a shard discovered by a later worker_sync_topology() has a slot
     * ready to use instead of running off the end of this array. */
    NodePools *node_pools = zcalloc(MAX_NODES, sizeof(NodePools));
    if (!node_pools) {
        LOG_ERROR(LC_POOL, "[worker %d] db%d: out of memory allocating its node pools", w->thread_id, db);
        return NULL;
    }
    LOG_DEBUG(LC_POOL, "[worker %d] creating db%d group (%d node(s))", w->thread_id, db, w->topo.node_count);
    int total = 0;
    for (int ni = 0; ni < MAX_NODES; ni++) {
        NodePools *np = &node_pools[ni];
        if (ni >= w->topo.node_count) {
            np->node_idx = -1;
            np->gen = -1;
            continue;
        }
        np->node_idx = ni;
        for (int pt = 0; pt < POOL_TYPE_COUNT; pt++) {
            pool_init(w, &np->pools[pt], (PoolType)pt, ni, db);
            total += np->pools[pt].count;
        }
        np->gen = w->topo.node_gen[ni];
    }
    LOG_INFO(LC_POOL, "[worker %d] db%d ready: %d node(s), %d connection(s)", w->thread_id, db, w->topo.node_count,
             total);
    /* Capacity was reserved above, and only this worker appends. */
    pthread_mutex_lock(&w->db_lock);
    DbGroup *g = &w->db_groups[w->db_group_count];
    g->db = db;
    g->node_pools = node_pools;
    w->db_group_count++;
    pthread_mutex_unlock(&w->db_lock);
    return g;
}

DbGroup *db_group_get(Worker *w, int db) {
    pthread_mutex_lock(&w->db_lock);
    for (int i = 0; i < w->db_group_count; i++)
        if (w->db_groups[i].db == db) {
            pthread_mutex_unlock(&w->db_lock);
            return &w->db_groups[i];
        }
    pthread_mutex_unlock(&w->db_lock);
    return db_group_create(w, db);
}

/* After a node index's gen moved (its node changed, or it's gone): closes
 * p's idle connections and marks busy ones to be reconnected on release.
 * With still_live 0 nothing will ever answer on them, so in-flight fan-out
 * subs and requests are failed now and so are parked waiters; with it 1
 * the pool is filled back up to want against the new address. */
static void pool_flush_for_gen(Worker *w, ConnPool *p, int still_owns_slots, int want) {
    /* Iterate back-to-front: pool_destroy_conn compacts the
         * array by swapping the last live element into the
         * removed slot, so walking backwards visits every
         * original element exactly once despite the array
         * shrinking underneath the loop. */
    for (int i = p->count - 1; i >= 0; i--) {
        PoolConn *c = &p->conns[i];
        if (c->state == CONN_AVAILABLE) {
            pool_destroy_conn(w, c);
            continue;
        }
        if (!still_owns_slots && c->acl_q_len > 0) {
            /* An ACL client's fan-out subs pipelined on its own connection
             * (see acl.c): same reasoning as the case below. */
            acl_fanout_conn_fail(w, c, "backend node unavailable");
        } else if (!still_owns_slots && c->fanout_sub) {
            /* This node is confirmed gone for good and nothing
                 * will ever call pool_release()/handle_fanout_sub_readable()
                 * on this conn again (no epoll event may ever fire,
                 * e.g. a silent network partition rather than a
                 * clean kill/RST) -- complete the sub as an error
                 * right now instead of leaving its FanoutCtx
                 * waiting forever. */
            FanoutSub *sub = c->fanout_sub;
            FanoutCtx *ctx = sub->ctx;
            sub->error = 1;
            sub->done = 1;
            c->fanout_sub = NULL;
            pool_destroy_conn(w, c);
            sub->conn = NULL;
            ctx->had_error = 1;
            ctx->ndone++;
            if (ctx->ndone == ctx->nsubs) fanout_aggregate_and_reply(w, ctx);
        } else if (!still_owns_slots && c->waiting_client) {
            /* Symmetric case for an already-dispatched single-key
                 * request: same "nobody will ever release this"
                 * reasoning as above. A client's own logged-in
                 * connection keeps waiting_client while idle, and
                 * then has no request to fail. */
            ClientConn *wc = c->waiting_client;
            if (p->type == POOL_ACL && c != wc->pending_conn && !c->acl_authenticating)
                pool_destroy_conn(w, c);
            else
                client_recover_after_backend_error(w, wc, c, "backend node unavailable");
        } else {
            c->discard_on_release = 1;
        }
    }
    /* Reconnect against the new address right away instead
         * of waiting for the next client command to lazily grow
         * the pool -- this is what lets an in-progress failover
         * (scenario 3) finish without a client-visible gap. Skip
         * it when the index no longer owns any slot at all
         * (scenario 2): there is nothing live to reconnect to. */
    if (still_owns_slots) pool_fill_to(w, p, want);
    /* Scenario 2: this node is gone for good and nothing will
         * ever call pool_release()/pool_fill_to() on this pool
         * again, so anyone already parked in wait_queue (e.g. a
         * client whose backend connection died before the node
         * was confirmed unreachable) would otherwise hang
         * forever. Fail them now instead. */
    else if (p->wait_len > 0 || p->sub_wait_len > 0)
        pool_fail_all_waiters(w, p, "backend node unavailable");
}

/* ── topology sync ──────────────────────────────────────────────────── */
/* Called once per worker event-loop wakeup whenever g_topology_version has
 * moved since this worker last looked (see the check in worker_thread()).
 * Refreshes this worker's private snapshot, then reconciles every db_group's
 * NodePools against it: newly-live indices get their pools warmed up to
 * `min`, and indices whose node identity moved on (failover / grace-period
 * eviction, both signalled by a generation bump) get their idle connections
 * flushed and their in-use ones marked to be reconnected on release. */
void worker_sync_topology(Worker *w) {
    pthread_rwlock_rdlock(&g_topology_lock);
    memcpy(w->topo.nodes, g_nodes, sizeof(w->topo.nodes));
    memcpy(w->topo.node_gen, g_node_gen, sizeof(w->topo.node_gen));
    memcpy(w->topo.node_has_slots, g_node_has_slots, sizeof(w->topo.node_has_slots));
    memcpy(w->topo.slot_map, g_slot_map, sizeof(w->topo.slot_map));
    w->topo.node_count = g_node_count;
    memcpy(w->topo.replicas, g_replicas, sizeof(w->topo.replicas));
    memcpy(w->topo.replica_gen, g_replica_gen, sizeof(w->topo.replica_gen));
    memcpy(w->topo.replica_alive, g_replica_alive, sizeof(w->topo.replica_alive));
    w->topo.replica_count = g_replica_count;
    w->topo.version = atomic_load_explicit(&g_topology_version, memory_order_acquire);
    pthread_rwlock_unlock(&g_topology_lock);

    /* Replicas: one small db-0 pool each, opened right away (this runs once
     * as the worker starts), for CONFIG GET/SET. A replica that failed or
     * left keeps its pool, emptied, until it comes back. */
    for (int i = 0; i < w->topo.replica_count; i++) {
        ConnPool *p = &w->replica_pools[i];
        int gen = w->topo.replica_gen[i], alive = w->topo.replica_alive[i];
        if (!w->replica_pool_gen[i]) {
            if (!alive) continue;
            const ClusterNode *n = &w->topo.replicas[i].node;
            LOG_DEBUG(LC_POOL, "[worker %d] replica [r%d] %s:%d: opening its CONFIG connection", w->thread_id, i, n->ip,
                      n->port);
            p->replica = 1;
            pool_init_sized(w, p, POOL_NORMAL, i, 0, REPLICA_POOL_MAX, REPLICA_POOL_MIN);
            /* ACL clients' own connections to it, opened on demand. */
            w->replica_acl_pools[i].replica = 1;
            pool_init_sized(w, &w->replica_acl_pools[i], POOL_ACL, i, 0, pool_max_load(POOL_ACL), 0);
            w->replica_pool_gen[i] = gen + 1;
        } else if (w->replica_pool_gen[i] - 1 != gen) {
            const ClusterNode *n = &w->topo.replicas[i].node;
            LOG_INFO(LC_POOL, "[worker %d] replica [r%d] %s:%d %s, flushing its pool", w->thread_id, i, n->ip, n->port,
                     alive ? "changed" : "gone");
            pool_flush_for_gen(w, p, alive, REPLICA_POOL_MIN);
            pool_flush_for_gen(w, &w->replica_acl_pools[i], alive, 0);
            w->replica_pool_gen[i] = gen + 1;
        }
    }

    for (int gi = 0; gi < w->db_group_count; gi++) {
        DbGroup *grp = &w->db_groups[gi];
        for (int idx = 0; idx < w->topo.node_count; idx++) {
            NodePools *np = &grp->node_pools[idx];
            if (np->gen == -1) {
                np->node_idx = idx;
                LOG_INFO(LC_POOL, "[worker %d] db%d: new shard [%d] %s:%d discovered, warming pools", w->thread_id,
                         grp->db, idx, w->topo.nodes[idx].ip, w->topo.nodes[idx].port);
                for (int pt = 0; pt < POOL_TYPE_COUNT; pt++) pool_init(w, &np->pools[pt], (PoolType)pt, idx, grp->db);
                np->gen = w->topo.node_gen[idx];
            } else if (np->gen != w->topo.node_gen[idx]) {
                /* Whether this gen bump means "a new/promoted node took over
                 * these slots" (scenario 3 -- w->topo.nodes[idx] now points
                 * at it, worth reconnecting to) or "grace period expired
                 * with nobody claiming these slots" (scenario 2 -- idx owns
                 * nothing right now, reconnecting would just hammer a dead
                 * address) hinges entirely on node_has_slots[idx]. */
                int still_owns_slots = w->topo.node_has_slots[idx];
                LOG_INFO(LC_POOL, "[worker %d] db%d: shard [%d] identity changed (now %s:%d), flushing pools%s",
                         w->thread_id, grp->db, idx, w->topo.nodes[idx].ip, w->topo.nodes[idx].port,
                         still_owns_slots ? "" : " (no longer owns any slot, not reconnecting)");
                for (int pt = 0; pt < POOL_TYPE_COUNT; pt++) {
                    ConnPool *p = &np->pools[pt];
                    if (pt == POOL_SHARED) {
                        /* Every request on these is in flight against the
                         * old node: fail them, and reconnect in place. */
                        mux_pool_reset(w, p, still_owns_slots, "backend node changed");
                        continue;
                    }
                    pool_flush_for_gen(w, p, still_owns_slots, pool_min_load(pt));
                }
                np->gen = w->topo.node_gen[idx];
            }
        }
    }
    w->topology_version_seen = w->topo.version;
}

/* ── runtime pool resize (PROXY CONFIG SET) ─────────────────────────── */
static void relocate_conn_ptr(PoolConn **pp, uintptr_t old_lo, uintptr_t old_hi, PoolConn *nw) {
    uintptr_t a = (uintptr_t)*pp;
    if (*pp && a >= old_lo && a < old_hi) *pp = nw + (a - old_lo) / sizeof(PoolConn);
}

/* Moves p->conns to a new array of ncap entries and repoints everything that
 * holds a PoolConn pointer into it -- the same owners pool_destroy_conn()
 * fixes up when it moves one entry, plus backend_map. Only safe where no
 * caller further up the stack holds such a pointer: worker_apply_pool_config()
 * runs at the top of the worker's event loop for exactly that reason.
 * Returns 0 on success, -1 (pool untouched) on allocation failure. */
static int pool_grow(Worker *w, ConnPool *p, int ncap) {
    PoolConn *old = p->conns;
    PoolConn *nw = zcalloc((size_t)ncap, sizeof(PoolConn));
    if (!nw) return -1;
    memcpy(nw, old, (size_t)p->cap * sizeof(PoolConn));
    uintptr_t lo = (uintptr_t)old, hi = (uintptr_t)(old + p->cap);

    for (int i = 0; i < p->count; i++) {
        PoolConn *c = &nw[i];
        if (c->fd >= 0 && c->fd < g_config.max_connection && w->backend_map[c->fd] == &old[i])
            w->backend_map[c->fd] = c;
        if (c->fanout_sub) c->fanout_sub->conn = c;
    }
    /* Every client of this worker, not just the ones the conns point back
     * to: an ACL client keeps acl_conns[] (and txn_conn) across requests. */
    for (int fd = 0; fd < g_config.max_connection; fd++) {
        ClientConn *cl = w->client_map[fd];
        if (!cl) continue;
        relocate_conn_ptr(&cl->pending_conn, lo, hi, nw);
        for (int ni = 0; ni < MAX_NODES; ni++) relocate_conn_ptr(&cl->sub_conns[ni], lo, hi, nw);
        relocate_conn_ptr(&cl->sub_inflight, lo, hi, nw);
        relocate_conn_ptr(&cl->hello_auth_conn, lo, hi, nw);
        relocate_conn_ptr(&cl->txn_conn, lo, hi, nw);
        for (int ni = 0; ni < MAX_NODES; ni++) relocate_conn_ptr(&cl->acl_conns[ni], lo, hi, nw);
        for (int ri = 0; ri < MAX_REPLICAS; ri++) relocate_conn_ptr(&cl->acl_replica_conns[ri], lo, hi, nw);
    }
    p->conns = nw;
    p->cap = ncap;
    zfree(old);
    return 0;
}

/* Closes idle connections past p->max. Walks down from the top so the entry
 * pool_destroy_conn() moves into a freed slot has already been looked at. */
static void pool_trim_idle(Worker *w, ConnPool *p) {
    for (int i = p->count - 1; i >= 0 && p->count > p->max; i--) {
        PoolConn *c = &p->conns[i];
        if (c->state == CONN_AVAILABLE && !c->waiting_client && !c->txn_client && !c->fanout_sub)
            pool_destroy_conn(w, c);
    }
}

void worker_apply_pool_config(Worker *w) {
    int ver = atomic_load_explicit(&g_pool_config_version, memory_order_acquire);
    for (int gi = 0; gi < w->db_group_count; gi++) {
        NodePools *nps = w->db_groups[gi].node_pools;
        for (int ni = 0; ni < MAX_NODES; ni++) {
            NodePools *np = &nps[ni];
            if (np->gen < 0) continue;
            int owns = ni < w->topo.node_count && w->topo.node_has_slots[ni];
            for (int pt = 0; pt < POOL_TYPE_COUNT; pt++) {
                if (pt == POOL_SHARED) continue;
                ConnPool *p = &np->pools[pt];
                if (!atomic_load_explicit(&p->stats.live, memory_order_relaxed)) continue;
                int nmax = pool_max_load(pt), nmin = pool_min_load(pt);
                if (p->conns && nmax > p->cap && pool_grow(w, p, nmax) < 0) {
                    LOG_ERROR(LC_POOL, "[worker %d] [pool:%s] can't grow to max=%d (out of memory); keeping %d",
                              w->thread_id, POOL_NAME[pt], nmax, p->cap);
                    nmax = p->cap;
                }
                p->max = nmax;
                pool_trim_idle(w, p);
                if (!owns) continue;
                pool_fill_to(w, p, nmin);
                /* Clients parked for want of a connection get the new room
                 * now rather than whenever someone releases one. */
                if (p->wait_len > 0 || p->sub_wait_len > 0)
                    pool_fill_to(w, p, p->count + p->wait_len + p->sub_wait_len);
                pool_stats_publish(p);
            }
        }
    }
    w->pool_config_seen = ver;
}
