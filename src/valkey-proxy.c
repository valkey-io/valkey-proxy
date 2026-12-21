#include "proxy.h"
#include "asciilogo.h"
#include <sys/resource.h>
#include <netinet/tcp.h>
#include <signal.h>

/* ── global definitions ─────────────────────────────────────────────── */
/* POOL_SHARED's entries are overwritten by shared-connection-per-node in
 * parse_conf(): that pool is always exactly that size. */
int g_pool_min[POOL_TYPE_COUNT] = {2, 2, 0, 0, 0, 4};
int g_pool_max[POOL_TYPE_COUNT] = {20, 10, 10, 10, 10, 4};
atomic_int g_pool_config_version;

Config g_config;
ClusterNode g_nodes[MAX_NODES];
int g_node_count = 0;
int g_slot_map[CLUSTER_SLOTS];
int g_node_gen[MAX_NODES];
int g_node_has_slots[MAX_NODES];
ReplicaNode g_replicas[MAX_REPLICAS];
int g_replica_gen[MAX_REPLICAS];
int g_replica_alive[MAX_REPLICAS];
int g_replica_count = 0;
atomic_int g_topology_version = 0;
atomic_int g_backend_resp3_active = 0;
atomic_llong g_next_client_id = 0;
pthread_rwlock_t g_topology_lock = PTHREAD_RWLOCK_INITIALIZER;
Worker g_workers[MAX_WORKERS];
int g_tcp_fd = -1, g_unix_fd = -1;
static int g_rdma_fd = -1;
#ifdef USE_TLS
SSL_CTX *g_ssl_ctx = NULL;
#endif

/* ── resource limits ───────────────────────────────────────────────── */
/* g_config.max_connection only caps how many fds the proxy's own bookkeeping
 * arrays can index; the OS-level RLIMIT_NOFILE soft limit is what actually
 * determines whether accept()/connect() can hand out fds that high. Raise
 * it to cover max-connection plus a small margin for stdio/log fds, falling
 * back to whatever the hard limit allows. */
static void adjust_open_files_limit(void) {
    rlim_t want = (rlim_t)g_config.max_connection + 64;
    struct rlimit lim;
    if (getrlimit(RLIMIT_NOFILE, &lim) < 0) {
        LOG_ERROR(LC_MAIN, "getrlimit(RLIMIT_NOFILE): %s", strerror(errno));
        return;
    }
    if (lim.rlim_cur >= want) return;

    rlim_t old_soft = lim.rlim_cur;
    lim.rlim_cur = (lim.rlim_max == RLIM_INFINITY || lim.rlim_max > want) ? want : lim.rlim_max;
    if (setrlimit(RLIMIT_NOFILE, &lim) < 0 || lim.rlim_cur < want) {
        LOG_WARN(LC_MAIN,
                 "could not raise RLIMIT_NOFILE to %llu (stuck at %llu); "
                 "effective connection capacity is reduced accordingly, since "
                 "client and backend connections share this fd budget. Raise the "
                 "'nofile' limit for this process/user to reach max-connection=%d.",
                 (unsigned long long)want, (unsigned long long)lim.rlim_cur, g_config.max_connection);
    } else {
        LOG_INFO(LC_MAIN, "raised RLIMIT_NOFILE: %llu -> %llu (max-connection=%d)", (unsigned long long)old_soft,
                 (unsigned long long)lim.rlim_cur, g_config.max_connection);
    }
}

/* Formats sa as "ip:port" into out (size cap); returns 1 on success
 * (AF_INET/AF_INET6), 0 otherwise (e.g. AF_UNIX, whose sockaddr carries no
 * usable address -- caller falls back to the configured unix socket path). */
static int format_sockaddr(struct sockaddr_storage *sa, char *out, int cap) {
    if (sa->ss_family == AF_INET) {
        char ip[INET_ADDRSTRLEN];
        struct sockaddr_in *sin = (struct sockaddr_in *)sa;
        inet_ntop(AF_INET, &sin->sin_addr, ip, sizeof(ip));
        snprintf(out, (size_t)cap, "%s:%d", ip, ntohs(sin->sin_port));
        return 1;
    }
    if (sa->ss_family == AF_INET6) {
        char ip[INET6_ADDRSTRLEN];
        struct sockaddr_in6 *sin6 = (struct sockaddr_in6 *)sa;
        inet_ntop(AF_INET6, &sin6->sin6_addr, ip, sizeof(ip));
        snprintf(out, (size_t)cap, "%s:%d", ip, ntohs(sin6->sin6_port));
        return 1;
    }
    return 0;
}

/* ── accept (main thread) ───────────────────────────────────────────── */
/* The worker with the fewest clients, among those ready for handoffs; ties
 * go round-robin by starting the scan one past the previous pick. -1 if no
 * worker is ready. Only the main thread calls this. */
static int pick_worker(void) {
    static int next = 0;
    int nw = g_config.worker_thread_no, best = -1, best_count = 0;
    for (int k = 0; k < nw; k++) {
        int i = (next + k) % nw;
        if (atomic_load_explicit(&g_workers[i].handoff_ready, memory_order_acquire) != 1) continue;
        int c = atomic_load_explicit(&g_workers[i].client_count, memory_order_relaxed);
        if (best < 0 || c < best_count) best = i, best_count = c;
    }
    if (best >= 0) next = (best + 1) % nw;
    return best;
}

static void accept_and_dispatch(int listen_fd) {
    /* listen_fd is registered edge-triggered (EPOLLET): a single readiness
     * notification can represent multiple queued connections, so every one
     * of them must be drained here or the leftover ones never get another
     * edge and sit in the kernel backlog forever. */
    for (;;) {
        int fd = transport_accept(listen_fd);
        if (fd < 0) {
            if (errno == EINTR) continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                /* EMFILE/ENFILE come back on every readiness event while the
                 * fd budget is exhausted: log a run of the same error once. */
                static int last_errno;
                if (errno != last_errno) LOG_ERROR(LC_MAIN, "accept: %s", strerror(errno));
                last_errno = errno;
            }
            return;
        }
        if (fd >= g_config.max_connection) {
            transport_close(fd);
            continue;
        }
        set_nonblocking(fd);
        if (listen_fd == g_tcp_fd) {
            /* A pipelined batch is answered with several small writes in a
             * row; under Nagle each would wait out the client's delayed ACK. */
            int yes = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
        }

        int wi = pick_worker();
        if (wi < 0) {
            transport_close(fd);
            continue;
        }
        Worker *w = &g_workers[wi];
        /* Counted now, not when the worker gets to it: the next pick, even
         * within this same burst, must already see it. */
        int now = atomic_fetch_add_explicit(&w->client_count, 1, memory_order_relaxed) + 1;
        if (now > atomic_load_explicit(&w->client_peak, memory_order_relaxed))
            atomic_store_explicit(&w->client_peak, now, memory_order_relaxed);
        ssize_t wr;
        do wr = write(w->handoff_w, &fd, sizeof(fd));
        while (wr < 0 && errno == EINTR);
        if (wr != (ssize_t)sizeof(fd)) {
            LOG_ERROR(LC_MAIN, "write(handoff) to worker %d: %s", wi, strerror(errno));
            atomic_fetch_sub_explicit(&w->client_count, 1, memory_order_relaxed);
            transport_close(fd);
        }
    }
}

/* ── shutdown on SIGTERM / SIGINT ───────────────────────────────────── */
/* Same shape as valkey-server: the handler only records the signal and
 * wakes accept_loop() through a pipe, which then logs and exits outside
 * signal context. Clients are disconnected as the process exits; requests
 * in flight aren't waited for. A second SIGINT (Ctrl+C again) exits at
 * once, in case the normal path is stuck. */
static volatile sig_atomic_t g_shutdown_sig;
static int g_shutdown_r = -1, g_shutdown_w = -1;

static void shutdown_signal_handler(int sig) {
    int saved_errno = errno;
    if (g_shutdown_sig && sig == SIGINT) {
        /* fd 2 is the log file once log_init() has run. */
        static const char msg[] = "valkey-proxy: second SIGINT received, exiting now\n";
        ssize_t wn = write(STDERR_FILENO, msg, sizeof(msg) - 1);
        (void)wn;
        _exit(1);
    }
    g_shutdown_sig = sig;
    unsigned char b = 1;
    ssize_t wn = write(g_shutdown_w, &b, 1); /* nonblocking; a full pipe already has a wakeup queued */
    (void)wn;
    errno = saved_errno;
}

/* Called before any other thread exists. The signals stay blocked in this
 * thread until accept_loop() unblocks them, and every thread created in the
 * meantime (or later, from those threads) inherits the blocked mask: only
 * the main thread ever runs the handler, so no worker or refresh-thread
 * syscall is cut short with EINTR. A signal sent during the rest of startup
 * stays pending until then. */
static void install_shutdown_handlers(void) {
    int fds[2];
    if (pipe(fds) != 0) {
        LOG_CRITICAL(LC_MAIN, "pipe(shutdown): %s", strerror(errno));
        exit(1);
    }
    for (int i = 0; i < 2; i++) {
        set_nonblocking(fds[i]);
        fcntl(fds[i], F_SETFD, FD_CLOEXEC);
    }
    g_shutdown_r = fds[0];
    g_shutdown_w = fds[1];

    struct sigaction act;
    memset(&act, 0, sizeof(act));
    sigemptyset(&act.sa_mask);
    act.sa_flags = SA_RESTART;
    act.sa_handler = shutdown_signal_handler;
    sigaction(SIGTERM, &act, NULL);
    sigaction(SIGINT, &act, NULL);

    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_BLOCK, &set, NULL);
}

static void unblock_shutdown_signals(void) {
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_UNBLOCK, &set, NULL);
}

static void shutdown_now(void) {
    unsigned char buf[64];
    while (read(g_shutdown_r, buf, sizeof(buf)) > 0) {
    }
    LOG_WARN(LC_MAIN, "received %s, shutting down", g_shutdown_sig == SIGINT ? "SIGINT" : "SIGTERM");
    if (g_tcp_fd >= 0) close(g_tcp_fd);
    if (g_rdma_fd >= 0) transport_close(g_rdma_fd);
    if (g_unix_fd >= 0) {
        close(g_unix_fd);
        unlink(g_config.unix_socket_path);
    }
    LOG_WARN(LC_MAIN, "valkey-proxy is now ready to exit, bye bye...");
    exit(0);
}

/* Runs on the main thread for the life of the process: accepts every
 * client and hands it to the least-loaded worker, so connections spread
 * evenly instead of going to whichever worker woke up first. */
static void accept_loop(void) {
    EventLoop *el = el_create(4);
    if (!el) {
        LOG_CRITICAL(LC_MAIN, "el_create failed (accept loop)");
        exit(1);
    }
    if ((g_tcp_fd >= 0 && el_add(el, g_tcp_fd, EL_READABLE) < 0) ||
        (g_rdma_fd >= 0 && el_add(el, g_rdma_fd, EL_READABLE) < 0) ||
        (g_unix_fd >= 0 && el_add(el, g_unix_fd, EL_READABLE) < 0) || el_add(el, g_shutdown_r, EL_READABLE) < 0) {
        LOG_CRITICAL(LC_MAIN, "el_add(accept loop): %s", strerror(errno));
        exit(1);
    }
    unblock_shutdown_signals();
    for (;;) {
        /* Wakes at local midnight to rotate the log file on time, even
         * when nothing is being logged (see log_rotate_check()). */
        int n = el_poll(el, log_ms_until_midnight());
        log_rotate_check();
        if (n < 0) {
            LOG_CRITICAL(LC_MAIN, "el_poll (accept loop): %s", strerror(errno));
            break;
        }
        for (int i = 0; i < n; i++) {
            if (el->fired[i].fd == g_shutdown_r)
                shutdown_now();
            else
                accept_and_dispatch(el->fired[i].fd);
        }
    }
    el_destroy(el);
}

/* ── client setup (worker thread) ───────────────────────────────────── */
/* Takes over a client fd the main thread accepted and counted for this
 * worker. */
static void client_attach(Worker *w, int fd) {
    if (fd < 0 || fd >= g_config.max_connection) return; /* main never sends these */
    ClientConn *client = calloc(1, sizeof(ClientConn));
    if (!client) {
        transport_close(fd);
        atomic_fetch_sub_explicit(&w->client_count, 1, memory_order_relaxed);
        return;
    }
    client->fd = fd;
    client->worker_id = w->thread_id;
    client->db = g_config.db;
    client->state = CS_READING_HDR;
    client->resp = 2;
    client->id = atomic_fetch_add(&g_next_client_id, 1) + 1;
    client->connect_time = client->last_interaction = time(NULL);
    client->multi_count = -1;
    client->txn_slot = client->txn_node = -1;
    client->txn_replay_moved = -1;

    struct sockaddr_storage sa;
    socklen_t salen = sizeof(sa);
    if (transport_sockname(fd, (struct sockaddr *)&sa, &salen, 1) != 0) sa.ss_family = AF_UNSPEC;
    if (!format_sockaddr(&sa, client->addr, sizeof(client->addr)))
        snprintf(client->addr, sizeof(client->addr), "%s:0", g_config.unix_socket_path);

    struct sockaddr_storage lsa;
    socklen_t lsalen = sizeof(lsa);
    if (transport_sockname(fd, (struct sockaddr *)&lsa, &lsalen, 0) != 0 ||
        !format_sockaddr(&lsa, client->laddr, sizeof(client->laddr)))
        snprintf(client->laddr, sizeof(client->laddr), "%s:0", g_config.unix_socket_path);

#ifdef USE_TLS
    if (g_config.tls_enabled && g_ssl_ctx && !rdma_is_fd(fd)) {
        client->ssl = SSL_new(g_ssl_ctx);
        SSL_set_fd(client->ssl, fd);
        int rc;
        do {
            rc = SSL_accept(client->ssl);
        } while (rc <= 0 && SSL_get_error(client->ssl, rc) == SSL_ERROR_WANT_READ);
        if (rc <= 0) {
            LOG_WARN(LC_PROXY, "[worker %d] TLS handshake failed: %s fd=%d", w->thread_id, client->addr, fd);
            ERR_print_errors_fp(stderr);
            SSL_free(client->ssl);
            transport_close(fd);
            free(client);
            atomic_fetch_sub_explicit(&w->client_count, 1, memory_order_relaxed);
            return;
        }
    }
#endif

    if (sa.ss_family == AF_INET || sa.ss_family == AF_INET6) {
        LOG_INFO(LC_PROXY, "[worker %d] client connected: %s fd=%d id=%llu%s", w->thread_id, client->addr, fd,
                 (unsigned long long)client->id, rdma_is_fd(fd) ? " (RDMA)" : g_config.tls_enabled ? " (TLS)" : "");
    } else {
        LOG_INFO(LC_PROXY, "[worker %d] client connected: unix socket fd=%d id=%llu", w->thread_id, fd,
                 (unsigned long long)client->id);
    }
    w->client_map[fd] = client;
    if (fd_watch(w, fd, EL_READABLE) < 0) {
        LOG_WARN(LC_PROXY, "[worker %d] el_add failed for client %s fd=%d: %s", w->thread_id, client->addr, fd,
                 strerror(errno));
        close_client(w, client);
        return;
    }
}

/* Drains the handoff pipe. Every write to it is one whole int (atomic,
 * below PIPE_BUF), so reads always come back in whole ints. */
static void handoff_drain(Worker *w) {
    int fds[256];
    for (;;) {
        ssize_t r = read(w->handoff_r, fds, sizeof(fds));
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return;
        for (int i = 0; i < (int)(r / (ssize_t)sizeof(int)); i++) client_attach(w, fds[i]);
    }
}

/* ── worker thread ──────────────────────────────────────────────────── */
/* Each worker reports whether it started, and main() waits for all of them
 * so a failed one stops the proxy with a non-zero exit. */
static pthread_mutex_t g_start_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_start_cond = PTHREAD_COND_INITIALIZER;
static int g_workers_reported, g_workers_failed;

static void report_start(int ok) {
    pthread_mutex_lock(&g_start_lock);
    g_workers_reported++;
    if (!ok) g_workers_failed++;
    pthread_cond_signal(&g_start_cond);
    pthread_mutex_unlock(&g_start_lock);
}

static void *worker_failed(void) {
    report_start(0);
    return NULL;
}

#define RDMA_BUSY_POLL_US      100u
#define RDMA_BUSY_POLL_MAX_FDS 128

static int worker_dispatch_fd(Worker *w, int fd, int mask) {
    int acted = 0;
    if (w->client_map[fd]) {
        ClientConn *cl = w->client_map[fd];
        if ((mask & EL_READABLE) && client_wants_input(cl)) {
            handle_client_readable(w, cl);
            acted = 1;
        }
        if (cl == w->client_map[fd] && (mask & EL_WRITABLE)) {
            handle_client_writable(w, cl);
            acted = 1;
        }
        if (cl == w->client_map[fd] && (mask & RDMA_CLOSED)) {
            /* Terminal RDMA disconnect/error while reads are paused (e.g.
             * CS_WAITING_RESP on a blocking command) or after input drained. */
            close_client(w, cl);
            acted = 1;
        }
    } else if (w->backend_map[fd]) {
        PoolConn *pc = w->backend_map[fd];
        uint32_t epoch = pc->epoch;
        if (mask & EL_WRITABLE) {
            handle_backend_writable(w, pc);
            acted = 1;
        }
        /* pc==backend_map[fd] catches destruction/replacement; epoch
         * catches an in-place hand-off to a new owner (pool_release's
         * waiter reassignment) -- either way this fd's PoolConn is no
         * longer the one this event was originally reported for. */
        if (pc == w->backend_map[fd] && pc->epoch == epoch && (mask & (EL_READABLE | RDMA_CLOSED))) {
            handle_backend_readable(w, pc);
            acted = 1;
        }
    }
    return acted;
}

static int worker_handle_el_events(Worker *w, int n, int rdma_rearm) {
    int did_work = 0;
    if (w->topology_version_seen != topology_version_load()) worker_sync_topology(w);
    /* After the topology sync, so pools refilled to the new minimum
     * dial the current addresses. Like the sync, this is a safe point:
     * no PoolConn pointer is held across it (see pool_grow()). */
    if (w->pool_config_seen != atomic_load_explicit(&g_pool_config_version, memory_order_acquire))
        worker_apply_pool_config(w);
    for (int i = 0; i < n; i++) {
        int fd = w->el->fired[i].fd;
        int mask = w->el->fired[i].mask;
        if (fd == w->handoff_r) {
            handoff_drain(w);
            did_work = 1;
            continue;
        }
        if (fd == w->wake_r) {
            /* Just a nudge -- the actual sync already ran above as soon
             * as el_poll returned. Drain so the (edge-triggered) pipe
             * doesn't accumulate unread bytes across many wake-ups. */
            char drain[256];
            while (read(fd, drain, sizeof(drain)) > 0) {}
            /* Also how other workers hand over CLIENT LIST requests. */
            client_list_service(w);
            continue;
        }
        if (fd < 0 || fd >= g_config.max_connection) continue;
        /* Verify worker ownership before touching the process-wide RDMA table:
         * topology sync or an earlier event in this batch may have closed fd
         * and another worker may have reused the same fd number. */
        if (!w->client_map[fd] && !w->backend_map[fd]) continue;
        if (rdma_is_fd(fd)) mask = rdma_events_ex(fd, rdma_rearm);
        if (mask && worker_dispatch_fd(w, fd, mask)) did_work = 1;
    }
    return did_work;
}

/* Iterate backwards so closing any fd during dispatch (which swap-removes
 * with the tail in fd_rdma_untrack) can only move already-visited entries. */
static int worker_poll_rdma_cqs(Worker *w, int *rdma_clients_out) {
    int did_work = 0, rdma_clients = 0;
    for (int i = w->rdma_fd_count - 1; i >= 0; i--) {
        if (i >= w->rdma_fd_count) i = w->rdma_fd_count - 1;
        if (i < 0) break;
        int fd = w->rdma_fds[i];
        if ((!w->client_map[fd] && !w->backend_map[fd]) || !rdma_is_fd(fd)) {
            fd_rdma_untrack(w, fd);
            continue;
        }
        if (w->client_map[fd]) rdma_clients++;
        int mask = rdma_poll_ready(fd);
        if (mask && worker_dispatch_fd(w, fd, mask)) did_work = 1;
    }
    if (rdma_clients_out) *rdma_clients_out = rdma_clients;
    return did_work;
}

static int worker_arm_rdma_cqs(Worker *w) {
    int did_work = 0;
    for (int i = w->rdma_fd_count - 1; i >= 0; i--) {
        if (i >= w->rdma_fd_count) i = w->rdma_fd_count - 1;
        if (i < 0) break;
        int fd = w->rdma_fds[i];
        if ((!w->client_map[fd] && !w->backend_map[fd]) || !rdma_is_fd(fd)) {
            fd_rdma_untrack(w, fd);
            continue;
        }
        int mask = rdma_arm_before_sleep(fd);
        if (mask && worker_dispatch_fd(w, fd, mask)) did_work = 1;
    }
    return did_work;
}

static void *worker_thread(void *arg) {
    Worker *w = (Worker *)arg;
    w->el = el_create(g_config.max_connection);
    w->db_groups = NULL;
    w->db_group_count = 0;
    w->db_group_cap = 0;
    w->client_map = calloc((size_t)g_config.max_connection, sizeof(*w->client_map));
    w->backend_map = calloc((size_t)g_config.max_connection, sizeof(*w->backend_map));
    w->fd_mask = calloc((size_t)g_config.max_connection, sizeof(*w->fd_mask));
    w->input_ready = calloc((size_t)g_config.max_connection, sizeof(*w->input_ready));
    w->input_ready_len = 0;
    w->write_ready = calloc((size_t)g_config.max_connection, sizeof(*w->write_ready));
    w->write_ready_next = calloc((size_t)g_config.max_connection, sizeof(*w->write_ready_next));
    w->write_ready_len = 0;
    w->write_queued = calloc((size_t)g_config.max_connection, sizeof(*w->write_queued));
    int rdma_enabled = g_config.rdma_port || g_config.backend_rdma;
    w->rdma_fds = rdma_enabled ? calloc((size_t)g_config.max_connection, sizeof(*w->rdma_fds)) : NULL;
    w->rdma_pos = rdma_enabled ? malloc((size_t)g_config.max_connection * sizeof(*w->rdma_pos)) : NULL;
    w->rdma_fd_count = 0;
    if (!w->client_map || !w->backend_map || !w->fd_mask || !w->input_ready || !w->write_ready || !w->write_ready_next ||
        !w->write_queued || (rdma_enabled && (!w->rdma_fds || !w->rdma_pos))) {
        LOG_CRITICAL(LC_MAIN, "[worker %d] out of memory allocating connection tables (max-connection=%d)",
                     w->thread_id, g_config.max_connection);
        atomic_store_explicit(&w->handoff_ready, -1, memory_order_release);
        return worker_failed();
    }
    if (w->rdma_pos) {
        for (int i = 0; i < g_config.max_connection; i++) w->rdma_pos[i] = -1;
    }
    pthread_mutex_init(&w->db_lock, NULL);
    atomic_store_explicit(&w->stats_ready, 1, memory_order_release);
    if (!w->el) {
        LOG_CRITICAL(LC_MAIN, "[worker %d] el_create failed", w->thread_id);
        atomic_store_explicit(&w->handoff_ready, -1, memory_order_release);
        return worker_failed();
    }

    /* Clients arrive from the main thread's accept_loop() through this
     * pipe; the listen sockets themselves are only watched there. */
    fd_watch(w, w->handoff_r, EL_READABLE);

    /* The wake pipe main() made, so the topology refresh thread can pull
     * this worker straight out of el_poll(-1) the moment it publishes a
     * change, instead of this worker only noticing on its next unrelated
     * client/backend event (see wake_all_workers() in cluster.c). Other
     * workers' CLIENT LIST requests come in the same way, so a worker that
     * can't watch it doesn't start. */
    w->fd_mask[w->wake_r] |= EL_READABLE;
    if (el_add(w->el, w->wake_r, w->fd_mask[w->wake_r]) < 0) {
        LOG_CRITICAL(LC_MAIN, "[worker %d] el_add(wake): %s", w->thread_id, strerror(errno));
        return worker_failed();
    }
    atomic_store_explicit(&w->list_ready, 1, memory_order_release);
    report_start(1);

    /* Seed this worker's topology snapshot before the first db_group_get()
     * reads it (fetch_cluster_nodes() has already populated the globals by
     * the time worker threads are spawned -- see main()). db_group_count is
     * still 0 here, so inside worker_sync_topology() only the snapshot copy
     * runs; pool reconciliation waits for the first event-loop wakeup that
     * sees a newer g_topology_version. */
    worker_sync_topology(w);

    /* Read before db_group_get() builds any pool, so a PROXY CONFIG SET on
     * another worker from here on is picked up by the check below. */
    w->pool_config_seen = atomic_load_explicit(&g_pool_config_version, memory_order_acquire);
    db_group_get(w, g_config.db);
    atomic_store_explicit(&w->handoff_ready, 1, memory_order_release);

    uint64_t poll_until_us = 0; /* 0 = sleeping, 1 = active (start deadline on first idle), >1 = deadline */
    unsigned int poll_iters = 0, idle_spins = 0;
    int rdma_disarmed = 0;
    while (1) {
        int can_busy_poll = w->rdma_fd_count > 0 && w->rdma_fd_count <= RDMA_BUSY_POLL_MAX_FDS;
        if (can_busy_poll && poll_until_us > 0) {
            int rdma_clients = 0;
            rdma_disarmed = 1;
            int did_work = worker_poll_rdma_cqs(w, &rdma_clients);
            int has_tcp =
                !g_config.backend_rdma || atomic_load_explicit(&w->client_count, memory_order_relaxed) > rdma_clients;
            unsigned int epoll_stride = has_tcp ? 1u : 64u;
            if ((++poll_iters & (epoll_stride - 1u)) == 0) {
                int n = el_poll(w->el, 0);
                if (n < 0) {
                    LOG_CRITICAL(LC_MAIN, "[worker %d] el_poll: %s, worker exiting", w->thread_id, strerror(errno));
                    break;
                }
                if (n > 0 && worker_handle_el_events(w, n, 0)) did_work = 1;
            }
            if (w->input_ready_len) {
                client_run_buffered_input(w);
                did_work = 1;
            }
            if (w->write_ready_len) {
                mux_flush_pending_writes(w);
                did_work = 1;
            }
            if (did_work) {
                poll_until_us = 1;
                idle_spins = 0;
                continue;
            }
            if (poll_until_us == 1) {
                poll_until_us = mono_us() + RDMA_BUSY_POLL_US;
                idle_spins = 0;
                continue;
            }
            if ((++idle_spins & 7u) != 0 || mono_us() < poll_until_us) continue;
            /* Idle budget expired: re-arm CQ interrupts and drain any final events before sleeping. */
            if (worker_arm_rdma_cqs(w)) {
                client_run_buffered_input(w);
                mux_flush_pending_writes(w);
                poll_until_us = 1;
                idle_spins = 0;
                continue;
            }
            rdma_disarmed = 0;
            poll_until_us = 0;
        } else if (rdma_disarmed) {
            /* Busy-poll became ineligible (e.g. rdma_fd_count crossed RDMA_BUSY_POLL_MAX_FDS):
             * re-arm all RDMA CQ interrupts before entering blocking el_poll(). */
            if (worker_arm_rdma_cqs(w)) {
                client_run_buffered_input(w);
                mux_flush_pending_writes(w);
            }
            rdma_disarmed = 0;
            poll_until_us = 0;
        }
        /* Don't block while some client still has pipelined commands or
         * queued writes pending in user space. */
        int n = el_poll(w->el, (w->input_ready_len || w->write_ready_len) ? 0 : -1);
        if (n < 0) {
            /* This worker's clients stop being served from here on. */
            LOG_CRITICAL(LC_MAIN, "[worker %d] el_poll: %s, worker exiting", w->thread_id, strerror(errno));
            break;
        }
        int enter_busy = w->rdma_fd_count > 0 && w->rdma_fd_count <= RDMA_BUSY_POLL_MAX_FDS;
        if (enter_busy) rdma_disarmed = 1;
        worker_handle_el_events(w, n, enter_busy ? 0 : 1);
        client_run_buffered_input(w);
        mux_flush_pending_writes(w);
        if (w->rdma_fd_count > 0 && w->rdma_fd_count <= RDMA_BUSY_POLL_MAX_FDS) {
            poll_until_us = 1;
            idle_spins = 0;
        } else if (rdma_disarmed) {
            if (worker_arm_rdma_cqs(w)) {
                client_run_buffered_input(w);
                mux_flush_pending_writes(w);
            }
            rdma_disarmed = 0;
            poll_until_us = 0;
        }
    }
    client_list_stop(w);
    return NULL;
}

/* ── main ───────────────────────────────────────────────────────────── */
static void usage(void) {
    fprintf(stderr, "Usage: ./valkey-proxy [/path/to/proxy.conf]\n"
                    "       ./valkey-proxy -v or --version\n"
                    "       ./valkey-proxy -h or --help\n");
    exit(1);
}

/* Draws the startup logo (asciilogo.h) with the version, listener, pid and
 * backend in the proxy's box. Only on a terminal: with log-path set, or
 * stderr redirected, the version line logged right after it says the same
 * and the log file keeps only leveled log lines. */
static void show_banner(void) {
    if (g_config.log_path[0] || !isatty(STDERR_FILENO)) return;

    /* Wider than the box: an over-long value is cut where the box ends. */
    char text[LOGO_ROWS][320] = {{0}};
    snprintf(text[2], sizeof(text[2]), "valkey-proxy %s (%s)  %d bit", PROXY_VERSION, PROXY_RELEASE_STAGE,
             (int)(sizeof(long) * 8));
    snprintf(text[3], sizeof(text[3]), "sha=%s  build=%.8s", proxy_git_sha1(), proxy_build_id());
    snprintf(text[5], sizeof(text[5]), "Listen: %s:%d  TLS: %s", g_config.bind_ip, g_config.proxy_port,
             g_config.tls_enabled ? "yes" : "no");
    snprintf(text[6], sizeof(text[6]), "PID: %-12ld Workers: %d", (long)getpid(), g_config.worker_thread_no);
    snprintf(text[7], sizeof(text[7]), "Backend: %s:%d", g_config.server_ip, g_config.server_port);

    char dashes[LOGO_BOX_INNER + 1];
    memset(dashes, '-', LOGO_BOX_INNER);
    dashes[LOGO_BOX_INNER] = '\0';

    char out[4096];
    int len = snprintf(out, sizeof(out), "\n");
    for (int r = 0; r < LOGO_ROWS && len < (int)sizeof(out); r++) {
        const char *link = r == LOGO_LINK_ROW ? "  <---->" : "";
        char box[LOGO_BOX_INNER + 3];
        if (r == 0 || r == LOGO_ROWS - 1)
            snprintf(box, sizeof(box), "%c%s%c", r == 0 ? '.' : '\'', dashes, r == 0 ? '.' : '\'');
        else
            snprintf(box, sizeof(box), "|   %-*.*s|", LOGO_BOX_INNER - 3, LOGO_BOX_INNER - 3, text[r]);
        int n = snprintf(out + len, sizeof(out) - len, "%-*s%-*s%s%-*s%s", LOGO_LEFT_WIDTH, logo_client[r],
                         LOGO_LINK_WIDTH, link, box, LOGO_LINK_WIDTH, link, logo_server[r]);
        if (n < 0 || len + n >= (int)sizeof(out) - 1) break;
        len += n;
        while (out[len - 1] == ' ') len--; /* no trailing blanks where the server art is empty */
        out[len++] = '\n';
    }
    /* One write(), so the logo can't interleave with anything else. */
    ssize_t written = write(STDERR_FILENO, out, (size_t)len);
    (void)written;
}

int main(int argc, char **argv) {
    if (argc > 1) {
        if (!strcmp(argv[1], "-v") || !strcmp(argv[1], "--version")) {
            char version[256];
            proxy_version_string(version, sizeof(version));
            printf("valkey-proxy %s\n", version);
            exit(0);
        }
        if (!strcmp(argv[1], "-h") || !strcmp(argv[1], "--help")) usage();
    }
    const char *conf_path = argc > 1 ? argv[1] : "proxy.conf";
    setbuf(stdout, NULL);

    /* A write() to a backend/client socket whose peer already sent RST (e.g.
     * the old primary being demoted/killed during a cluster failover) raises
     * SIGPIPE; left at its default disposition that kills the whole process,
     * dropping every client on every worker thread at once. Ignoring it here
     * makes such a write just fail with -1/EPIPE, which every write() call
     * site already handles. */
    signal(SIGPIPE, SIG_IGN);

    parse_conf(conf_path);
    if (log_init(g_config.log_path) < 0) {
        fprintf(stderr, "can't open the log file for log-path %s: %s\n", g_config.log_path, strerror(errno));
        exit(1);
    }
    /* Compute the cached build id while still single-threaded: INFO reads it
     * from the worker threads later. */
    (void)proxy_build_id();
    show_banner();
    LOG_INFO(LC_MAIN,
             "valkey-proxy version=%s (%s), commit=%s, modified=%d, bits=%d, build=%s, pid=%ld, port=%d, "
             "workers=%d, starting",
             PROXY_VERSION, PROXY_RELEASE_STAGE, proxy_git_sha1(), atoi(proxy_git_dirty()) > 0, (int)(sizeof(long) * 8),
             proxy_build_id(), (long)getpid(), g_config.proxy_port, g_config.worker_thread_no);
    {
        char desc[512];
        log_describe(desc, sizeof(desc));
        LOG_INFO(LC_MAIN, "logging: %s", desc);
    }
    info_init(argv[0], conf_path);
    proxy_config_init();
    adjust_open_files_limit();
    if (g_config.rdma_port || g_config.backend_rdma) {
        if (rdma_configure((uint32_t)g_config.rdma_rx_size, g_config.rdma_completion_vector) < 0 ||
            rdma_init(g_config.max_connection) < 0) {
            LOG_CRITICAL(LC_MAIN, "RDMA initialization failed: %s", strerror(errno));
            exit(1);
        }
        LOG_INFO(LC_MAIN, "transports: tcp-port=%d rdma-port=%d backend=%s rdma-rx-size=%d rdma-completion-vector=%d",
                 g_config.proxy_port, g_config.rdma_port, g_config.backend_rdma ? "RDMA" : "TCP", g_config.rdma_rx_size,
                 g_config.rdma_completion_vector);
    } else {
        LOG_INFO(LC_MAIN, "transports: tcp-port=%d rdma-port=0 backend=TCP", g_config.proxy_port);
    }

    memset(g_slot_map, -1, sizeof(g_slot_map));

    LOG_INFO(LC_MAIN, "event loop backend: %s", el_backend_name());
    LOG_INFO(LC_MAIN, "config: server=%s:%d bind=%s:%d workers=%d default-db=%d", g_config.server_ip,
             g_config.server_port, g_config.bind_ip, g_config.proxy_port, g_config.worker_thread_no, g_config.db);
    LOG_INFO(LC_MAIN,
             "pool sizes (min/max): normal=%d/%d blocking=%d/%d"
             " subscription=%d/%d transaction=%d/%d acl=%d/%d",
             g_pool_min[POOL_NORMAL], g_pool_max[POOL_NORMAL], g_pool_min[POOL_BLOCKING], g_pool_max[POOL_BLOCKING],
             g_pool_min[POOL_SUBSCRIPTION], g_pool_max[POOL_SUBSCRIPTION], g_pool_min[POOL_TRANSACTION],
             g_pool_max[POOL_TRANSACTION], g_pool_min[POOL_ACL], g_pool_max[POOL_ACL]);
    LOG_INFO(LC_MAIN, "backend multiplexing: %s (shared connections/node=%d max in-flight/client=%d)",
             g_config.backend_multiplexing ? "yes" : "no", g_config.shared_connection_per_node,
             g_config.max_pipeline_inflight);
    if (g_config.config_command_enable) config_command_log(1);

#ifdef USE_TLS
    if (g_config.tls_enabled && init_tls() < 0) exit(1);
#endif

    /* Each worker's wake pipe is made here, before any other thread runs,
     * so its fds are low and a failure stops the proxy at startup. A byte
     * written before the worker watches the pipe waits for it there. -1
     * tells wake_all_workers() (cluster.c) to skip the unused slots. */
    for (int i = 0; i < MAX_WORKERS; i++) {
        g_workers[i].wake_r = g_workers[i].wake_w = -1;
        pthread_mutex_init(&g_workers[i].list_lock, NULL);
    }
    for (int i = 0; i < g_config.worker_thread_no; i++) {
        int wakefds[2];
        if (pipe(wakefds) < 0) {
            LOG_CRITICAL(LC_MAIN, "pipe(wake): %s", strerror(errno));
            exit(1);
        }
        if (wakefds[0] >= g_config.max_connection) {
            LOG_CRITICAL(LC_MAIN, "wake pipe fd %d is past max-connection %d", wakefds[0], g_config.max_connection);
            exit(1);
        }
        set_nonblocking(wakefds[0]);
        set_nonblocking(wakefds[1]);
        g_workers[i].wake_r = wakefds[0];
        g_workers[i].wake_w = wakefds[1];
    }

    fetch_cluster_nodes();
    if (g_config.backend_multiplexing) {
        /* Shared connections are all opened up front, for every node in
         * every worker -- and again for each extra db a client SELECTs. */
        long shared = (long)g_config.shared_connection_per_node * g_node_count * g_config.worker_thread_no;
        if (shared * 2 > g_config.max_connection)
            LOG_WARN(LC_MAIN,
                     "shared connections alone (%ld = %d per node x %d node(s) x %d worker(s), per db) "
                     "take over half of max-connection (%d)",
                     shared, g_config.shared_connection_per_node, g_node_count, g_config.worker_thread_no,
                     g_config.max_connection);
    }
    install_shutdown_handlers();
    topology_start_refresh_thread();

    if (g_config.proxy_port) {
        g_tcp_fd = create_tcp_listener(g_config.bind_ip, g_config.proxy_port);
        if (g_tcp_fd < 0) exit(1);
        LOG_INFO(LC_MAIN, "listening on %s:%d (TCP)", g_config.bind_ip, g_config.proxy_port);
    }
    if (g_config.rdma_port) {
        g_rdma_fd = rdma_listen(g_config.rdma_bind_ip, g_config.rdma_port);
        if (g_rdma_fd < 0) {
            LOG_CRITICAL(LC_MAIN, "RDMA listener %s:%d failed: %s", g_config.rdma_bind_ip, g_config.rdma_port,
                         strerror(errno));
            exit(1);
        }
        LOG_INFO(LC_MAIN, "listening on %s:%d (RDMA)", g_config.rdma_bind_ip, g_config.rdma_port);
    }

    if (g_config.unix_socket_path[0]) {
        g_unix_fd = create_unix_listener(g_config.unix_socket_path);
        if (g_unix_fd < 0) exit(1);
        LOG_INFO(LC_MAIN, "listening on %s (Unix socket)", g_config.unix_socket_path);
    }

    int nw = g_config.worker_thread_no; /* checked to be in [1, MAX_WORKERS] by parse_conf() */
    LOG_INFO(LC_MAIN, "starting %d worker thread(s)", nw);

    for (int i = 0; i < nw; i++) {
        /* Before the thread starts, so it's there for worker_thread() to
         * watch and for accept_loop() to write to. */
        int hfds[2];
        if (pipe(hfds) != 0) {
            LOG_CRITICAL(LC_MAIN, "pipe(handoff): %s", strerror(errno));
            exit(1);
        }
        set_nonblocking(hfds[0]);
        g_workers[i].handoff_r = hfds[0];
        g_workers[i].handoff_w = hfds[1];
        g_workers[i].thread_id = i;
        int rc = pthread_create(&g_workers[i].tid, NULL, worker_thread, &g_workers[i]);
        if (rc != 0) {
            /* Reported as failed here, since worker_thread() never runs to
             * do it, or the wait below would never end. */
            LOG_CRITICAL(LC_MAIN, "pthread_create(worker %d): %s", i, strerror(rc));
            atomic_store_explicit(&g_workers[i].handoff_ready, -1, memory_order_release);
            report_start(0);
        }
    }
    pthread_mutex_lock(&g_start_lock);
    while (g_workers_reported < nw) pthread_cond_wait(&g_start_cond, &g_start_lock);
    int failed = g_workers_failed;
    pthread_mutex_unlock(&g_start_lock);
    if (failed) {
        LOG_CRITICAL(LC_MAIN, "%d of %d worker thread(s) failed to start", failed, nw);
        exit(1);
    }

    /* Wait for every worker to finish setting up (or fail) before taking
     * clients, so the first ones aren't all piled onto whichever worker
     * happened to be ready first. */
    int ready = 0;
    for (int i = 0; i < nw; i++) {
        int st;
        while ((st = atomic_load_explicit(&g_workers[i].handoff_ready, memory_order_acquire)) == 0) {
            struct timespec ts = {0, 1000000};
            nanosleep(&ts, NULL);
        }
        if (st == 1) ready++;
    }
    if (ready == 0) {
        LOG_CRITICAL(LC_MAIN, "no worker thread started");
        exit(1);
    }

    accept_loop();
    for (int i = 0; i < nw; i++) pthread_join(g_workers[i].tid, NULL);
    return 0;
}
