#ifndef PROXY_H
#define PROXY_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <ctype.h>
#include <stdint.h>
#include <stdatomic.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>
#include <time.h>
#include "event_loop.h"
#include "log.h"
#include "version.h"
#include "zmalloc.h"

#ifdef USE_TLS
#include <openssl/ssl.h>
#include <openssl/err.h>
#endif

/* ── constants ──────────────────────────────────────────────────────── */
#define MAX_NODES    64
#define MAX_REPLICAS 128
/* Each worker's pool per replica (CONFIG GET/SET only): min opened at
 * startup, max for that many CONFIG commands at once on one worker. */
#define REPLICA_POOL_MIN 1
#define REPLICA_POOL_MAX 4
#define MAX_WORKERS      64
/* Fallback for the "max-connection" proxy.conf setting (g_config.max_connection)
 * when the config file doesn't set it. This is the shared fd budget for the
 * whole process: client sockets + backend pool connections + listener(s). */
#define DEFAULT_MAX_CONNECTIONS 4000
#define CLUSTER_SLOTS           16384
#define HDR_BUF_SIZE            16384
#define MAX_RESP_SIZE           (64 * 1024 * 1024)

#define CLUSTER_NODES_CMD "*2\r\n$7\r\nCLUSTER\r\n$5\r\nNODES\r\n"
#define MAX_FANOUT_KEYS   256
#define MAX_FANOUT_SUBS   MAX_FANOUT_KEYS

/* ── pool types ─────────────────────────────────────────────────────── */
typedef enum {
    POOL_NORMAL = 0,
    POOL_BLOCKING,
    POOL_SUBSCRIPTION,
    POOL_TRANSACTION,
    POOL_ACL,
    /* Multiplexed: a fixed set of connections per node, each carrying many
     * in-flight requests at once (see src/mux.c). */
    POOL_SHARED,
    POOL_TYPE_COUNT
} PoolType;

extern const char *POOL_NAME[POOL_TYPE_COUNT];
extern int g_pool_min[POOL_TYPE_COUNT];
extern int g_pool_max[POOL_TYPE_COUNT];
/* Bumped by PROXY CONFIG SET after it changes g_pool_min/g_pool_max; each
 * worker compares it against Worker.pool_config_seen at the top of its
 * event loop and resizes its own pools (see worker_apply_pool_config()). */
extern atomic_int g_pool_config_version;
/* g_pool_min/g_pool_max are written at runtime by PROXY CONFIG SET on one
 * worker and read by every other one. */
static inline int pool_min_load(int type) {
    return __atomic_load_n(&g_pool_min[type], __ATOMIC_RELAXED);
}
static inline int pool_max_load(int type) {
    return __atomic_load_n(&g_pool_max[type], __ATOMIC_RELAXED);
}

/* ── client / command enums ─────────────────────────────────────────── */
typedef enum {
    CS_READING_HDR,
    CS_WAITING_CONN,
    CS_STREAMING_CMD,
    CS_WAITING_RESP,
    CS_WRITING_RESP,
    CS_BUFFERING_CMD,
    CS_DISCARDING_CMD, /* skipping the rest of a rejected command */
} ClientState;

typedef enum {
    CMD_CLASS_SINGLE_KEY = 0,
    CMD_CLASS_MULTI_KEY,
    CMD_CLASS_NO_SLOT,
    CMD_CLASS_BLOCKING,
    CMD_CLASS_PUBSUB,
    CMD_CLASS_ACL,
} CmdClass;

extern const char *CMD_CLASS_NAME[];

/* What a transaction is waiting on from its pinned connection (see src/txn.c). */
typedef enum {
    TXN_OP_NONE = 0,
    TXN_OP_WATCH,        /* WATCH forwarded */
    TXN_OP_QUEUE,        /* a command forwarded inside MULTI */
    TXN_OP_EXEC,         /* EXEC forwarded */
    TXN_OP_DISCARD,      /* DISCARD forwarded */
    TXN_OP_UNWATCH,      /* UNWATCH forwarded */
    TXN_OP_MULTI_PRE,    /* the deferred MULTI, sent before the first QUEUE/EXEC */
    TXN_OP_CLEANUP,      /* proxy-made DISCARD/UNWATCH; the client gets txn_local_reply */
    TXN_OP_REPLAY_MULTI, /* MULTI on the new node of a replay after -MOVED */
    TXN_OP_REPLAY,       /* the replayed commands (and EXEC) */
} TxnOp;

/* ── forward declarations ───────────────────────────────────────────── */
/* One command's debug log entry (see src/cmdlog.c), from dispatch until
 * the first byte of its reply goes out. */
typedef struct {
    int active;
    /* 1 = sent down the subscription path: its reply goes out through
     * obuf, not wbuf (see ClientConn). */
    int sub_path;
    char name[40];
    char route[96];
    uint64_t start_us;
} CmdLog;

typedef struct ConnPool ConnPool;
typedef struct ClientConn ClientConn;
typedef struct FanoutSub FanoutSub;
typedef struct FanoutCtx FanoutCtx;
typedef struct Req Req;

/* One request in flight on a POOL_SHARED connection, in the order it was
 * written to that connection (see src/mux.c): replies come back in the same
 * order, so the head entry always owns the next complete reply. Exactly one
 * of req/sub is set, or neither for an internal entry (the connection's
 * own HELLO 3 handshake, or the ASKING ahead of a request redirected by
 * -ASK). */
enum { MUX_INT_NONE = 0, MUX_INT_HELLO, MUX_INT_ASKING };
typedef struct {
    Req *req;
    FanoutSub *sub;
    int internal;      /* MUX_INT_* */
    int backend_resp3; /* reply to this entry comes back as RESP3 */
} MuxEntry;

/* One fan-out sub-request in flight on an ACL client's own connection (see
 * acl_send_sub() in src/acl.c), in the order it was written: replies come
 * back in that order. asking = an ASKING went out right ahead of it, whose
 * reply is dropped first. */
typedef struct {
    FanoutSub *sub;
    int asking;
} AclQEntry;

/* ── pool connection ────────────────────────────────────────────────── */
typedef enum { CONN_AVAILABLE = 0, CONN_IN_USE = 1 } ConnState;

typedef struct {
    int fd;
    ConnState state;
    int db;
    ConnPool *pool;
    ClientConn *waiting_client;
    FanoutSub *fanout_sub;
    /* POOL_SUBSCRIPTION only: what the backend last confirmed for this
     * connection -- channels + patterns (see pubsub.c). */
    int sub_chan_count;
    /* Only meaningful when pool->type==POOL_ACL: set while this connection is
     * waiting on the reply to an internal AUTH handshake (either the top-level
     * AUTH command's own credential probe, or a transparent per-node
     * reconnect-and-reauth done on behalf of a queued business command). */
    int acl_authenticating;
    int acl_is_login_probe;
    /* Login probe issued by "HELLO <ver> AUTH user pass" rather than by the
     * AUTH command (see hello.c): owned via ClientConn.hello_auth_conn, not
     * acl_conns[], until it succeeds. acl_hello_resp3 = the probe sent
     * "HELLO 3 AUTH ..." (so success also means this conn speaks RESP3)
     * instead of a plain "AUTH ...". */
    int acl_hello_login;
    int acl_hello_resp3;
    /* RESP3 handshake state (see src/hello.c). resp3=1 once this connection
     * has completed its own "HELLO 3" with the backend and therefore speaks
     * RESP3 from now on; resp3_handshake=1 while a HELLO 3 sent on this
     * connection (either the one-time global capability probe, or an
     * ordinary lazy per-connection upgrade) is in flight. resp3_probe
     * distinguishes the two: only meaningful while resp3_handshake is set. */
    int resp3;
    int resp3_handshake;
    int resp3_probe;
    /* While resp3_handshake is set, wbuf is occupied by the HELLO 3 bytes,
     * so the real command this connection was about to forward (for the
     * call sites that have no client-side hbuf/pbuf to fall back on -- fan-
     * out sub-dispatch and the pub/sub sub_conn) is held here instead, and
     * flushed into wbuf once the handshake completes. Supports repeated
     * append calls (see resp3_defer_append() in hello.c): pubsub in
     * particular may see more than one client command land on the same
     * sub_conn before its in-flight handshake replies. */
    char *resp3_deferred_cmd;
    int resp3_deferred_len, resp3_deferred_cap;
    char *wbuf;
    int wbuf_len, wbuf_off, wbuf_cap;
    char *rbuf;
    int rbuf_len, rbuf_cap;
    /* Bumped every time this slot is handed to a new logical owner (via
     * pool_acquire_nb or pool_release's waiter hand-off). A single epoll
     * batch can report EPOLLHUP/EPOLLERR as both readable and writable on
     * one event; if the writable handler reassigns this connection to a
     * new owner, the dispatch loop uses this to detect that and skip the
     * now-stale readable dispatch instead of misapplying it to the new
     * owner. */
    uint32_t epoch;
    /* POOL_SHARED only: requests written to this connection still waiting
     * for their reply, as a ring mq[(mq_head + i) % mq_cap], i < mq_len. */
    MuxEntry *mq;
    int mq_head, mq_len, mq_cap;
    /* POOL_SHARED only: fd is -1 while disconnected; no reconnect attempt
     * before mono_us() reaches this, so a dead node costs one connect
     * timeout per backoff period rather than one per command. */
    uint64_t mux_retry_us;
    /* Set by worker_sync_topology() when this index's node identity has
     * moved on (failover / grace-period eviction) while this connection was
     * CONN_IN_USE. pool_release() checks this instead of tearing the
     * in-flight request down immediately: the connection is reconnected (or
     * destroyed on failure) only once the caller is done with it. */
    int discard_on_release;
    /* The client whose transaction this connection is pinned to (see
     * src/txn.c), for as long as the pin lasts -- not just while a request
     * is in flight, unlike waiting_client. */
    ClientConn *txn_client;
    /* Replies still to come on this connection for commands the proxy put
     * ahead of the client's own (the ASKING of a -ASK redirect): dropped on
     * arrival, see backend_skip_replies(). */
    int skip_replies;
    /* POOL_ACL only: fan-out sub-requests pipelined on this connection,
     * oldest first, as a ring acl_q[(acl_q_head + i) % acl_q_cap], i <
     * acl_q_len (see acl_send_sub() in acl.c). While acl_authenticating, the
     * commands for them wait in acl_defer instead of wbuf: they must not
     * reach the backend before its AUTH has succeeded. POOL_SUBSCRIPTION
     * connections of an ACL client use acl_defer the same way (pubsub.c).
     * acl_reading: acl_fanout_readable() is working through this
     * connection's replies, so nothing may destroy it underneath. */
    AclQEntry *acl_q;
    int acl_q_head, acl_q_len, acl_q_cap;
    char *acl_defer;
    int acl_defer_len, acl_defer_cap;
    int acl_reading;
} PoolConn;

/* Usage counters for one ConnPool, reported by PROXY POOLS (see
 * src/metrics.c). Only the owning worker thread ever writes them, so pool.c
 * updates them with plain relaxed load/store pairs rather than atomic
 * read-modify-writes; the atomics only exist so another worker can read
 * them mid-update without a data race. open/in_use/waiting are gauges,
 * re-published after every change to the pool; the rest only ever grow. */
typedef struct {
    atomic_int live; /* 1 once pool_init() has run for this pool */
    atomic_int open, in_use, waiting;
    atomic_ullong acquires;         /* connection handed out, immediately or after a wait */
    atomic_ullong waits;            /* client parked in wait_queue */
    atomic_ullong handoffs;         /* parked client handed a connection (also in acquires) */
    atomic_ullong wait_us_sum;      /* total time parked clients waited */
    atomic_ullong wait_us_max;      /* longest single wait */
    atomic_ullong wait_abandoned;   /* parked client disconnected */
    atomic_ullong wait_failed;      /* parked waiter failed because its node is gone or no connection could be opened */
    atomic_ullong connects;         /* backend connections opened */
    atomic_ullong connect_failures; /* backend connect (or SELECT) failed */
    atomic_ullong reconnects;       /* reconnected after a topology change */
    atomic_ullong destroys;         /* backend connections closed, incl. a reconnect's old one */
} PoolStats;

struct ConnPool {
    PoolType type;
    PoolConn *conns;
    /* cap: how many PoolConn p->conns has room for. max can drop below it
     * at runtime (PROXY CONFIG SET); raising max past cap grows p->conns at
     * a worker safe point (see worker_apply_pool_config() in pool.c). */
    int count, max, cap;
    int in_use; /* conns in CONN_IN_USE, kept exact by conn_set_state() */
    int node_idx, db;
    /* 1 = a replica's pool: node_idx is an index into topo.replicas (see
     * pool_node_addr() in pool.c), and it lives in Worker.replica_pools. */
    int replica;
    EventLoop *el;
    pthread_mutex_t lock;
    ClientConn **wait_queue;
    int wait_len, wait_cap;
    /* POOL_NORMAL: fan-out sub-requests waiting for a connection (see
     * fanout_send_sub_pooled()), served before wait_queue. */
    FanoutSub **sub_wait;
    int sub_wait_len, sub_wait_cap;
    PoolStats stats;
};

/* gen mirrors the owning Worker's topo.node_gen[node_idx] as of the last time
 * this NodePools was (re)synced -- see worker_sync_topology(). -1 means this
 * index has never been backed by a live shard yet (no pools initialized). */
typedef struct {
    int node_idx;
    int gen;
    ConnPool pools[POOL_TYPE_COUNT];
} NodePools;
typedef struct {
    int db;
    NodePools *node_pools;
} DbGroup;

/* ── client connection ──────────────────────────────────────────────── */
struct ClientConn {
    int fd, db;
    CmdLog cmdlog; /* the command in progress, when debug logging is on */
    int in_transaction, in_subscribe;
    ClientState state;
    /* hbuf views the current command in input, or its inline-to-RESP
     * conversion. input[input_off..input_len) holds the following bytes. */
    char input[HDR_BUF_SIZE];
    int input_off, input_len;
    char *hbuf, *inline_resp;
    int hbuf_len;
    int retry_header; /* reparse hbuf after a mux or subscription fence */
    int input_queued; /* 1 = listed in the owning Worker's input_ready[] */
    /* Multiplexed commands (see src/mux.c), oldest first: their replies are
     * appended to wbuf strictly in this order as the head completes.
     * req_count counts every entry, done or not. */
    Req *req_head, *req_tail;
    int req_count;
    /* 1 = the command being read goes out over a POOL_SHARED connection. */
    int mux_cmd;
    /* A non-multiplexed command is waiting for earlier replies to be written. */
    int mux_barrier;
    /* 1 = QUIT was answered: close the connection once its +OK (and
     * everything owed before it) is written out. */
    int close_after_reply;
    /* 1 = input paused at max-pipeline-inflight or with too much reply
     * output queued; resumed once the backlog drains. */
    int mux_throttled;
    /* 1 = the last read() of the socket hit EAGAIN, so nothing more is
     * waiting there until the next readable event. */
    int read_eagain;
    /* 1 = TLS handshake still under way (see client_tls_handshake()). */
    int tls_handshaking;
    int node_idx;
    /* -MOVED/-ASK redirects followed for the command in progress (see
     * redirect.c); asking_next = send ASKING ahead of it on the next
     * connection it goes out on (see resume_client_after_conn()). */
    int redirects;
    int asking_next;
    int total_cmd_len;
    long long cmd_remaining;
    PoolConn *pending_conn;
    ConnPool *waiting_pool;
    uint64_t wait_since_us; /* mono_us() when last parked in a wait_queue */
    char *wbuf;
    int wbuf_len, wbuf_off, wbuf_cap;
    /* 1 = writing wbuf out was tried and stopped at a full socket. wbuf_off
     * may still be 0: moved up by client_wbuf_append(), or over TLS, where
     * the first record is then under way and must be retried as it is. */
    int wbuf_started;
    /* Everything the subscription path sends (see pubsub.c): sub_conn
     * traffic, pushed messages included, and its local replies. Kept apart
     * from wbuf, which holds only the replies of other commands, so a RESP3
     * subscriber's message can arrive while such a command is in flight.
     * Written out before wbuf, except that a part-written wbuf is finished
     * first, and in batches ending at obuf_mark, so the two never interleave
     * inside a frame. While obuf_len > 0 the fd is watched for writing.
     * Also takes what client_send_raw() couldn't write at once. */
    char *obuf;
    int obuf_len, obuf_off, obuf_mark, obuf_cap;
    char *pbuf;
    int pbuf_len, pbuf_cap;
    int using_pbuf;
    FanoutCtx *fanout_ctx;
    /* In-flight CLIENT LIST, waiting on other workers (see client_list.c). */
    struct ClientListReq *list_req;
    /* Pub/sub (see pubsub.c): a subscription connection per primary the
     * client subscribes through, indexed by node; sub_nconns of them set. */
    PoolConn *sub_conns[MAX_NODES];
    int sub_nconns;
    /* The connection with commands sent and no fence behind them yet: the
     * next command may only follow them on that same connection. */
    PoolConn *sub_inflight;
    /* Fence PINGs still out; client input is held until they're back. */
    int sub_fences_pending;
    /* ── CLIENT ID / GETNAME / SETNAME (see handle_client_cmd in fanout.c) ── */
    long long id;
    char name[64];
    int namelen;
    /* HELLO 3 SETNAME's name, held back while the RESP3 probe is in flight
     * so a failed probe leaves client->name untouched (see hello.c). */
    int hello_pending_setname;
    char hello_pending_name[64];
    int hello_pending_namelen;
    /* HELLO ... AUTH, applied only once the whole HELLO succeeds (see
     * hello.c). hello_pending_auth_default: switch back to the default
     * identity on commit. hello_auth_conn: in-flight POOL_ACL login probe
     * for a non-default user -- kept out of acl_conns[] so a failed login
     * leaves the client's current identity and pinned conns untouched. */
    int hello_pending_auth_default;
    PoolConn *hello_auth_conn;
    char hello_auth_user[64];
    char hello_auth_pass[512];
    int hello_auth_userlen, hello_auth_passlen;
    int hello_auth_protover;
    /* ── CLIENT INFO metadata (see format_client_info_line in fanout.c) ── */
    char addr[280];  /* peer ip:port, or "<unix_socket_path>:0" */
    char laddr[280]; /* proxy-side local ip:port for this connection */
    time_t connect_time;
    time_t last_interaction;
    char last_cmd[40]; /* lowercase "cmd" or "cmd|subcommand" */
    int sub_count, psub_count;
    int multi_count; /* # cmds queued since MULTI; -1 when not in a transaction */
    int watch_count;
    /* ── transactions: MULTI / EXEC / DISCARD / WATCH / UNWATCH (see src/txn.c) ── */
    PoolConn *txn_conn;          /* pinned backend connection (POOL_TRANSACTION, or one of acl_conns[]) */
    int txn_slot, txn_node;      /* the one slot (and its node) the transaction is bound to; -1 = not yet */
    int txn_multi_sent;          /* MULTI has been sent on txn_conn */
    int txn_dirty;               /* a command was rejected: EXEC answers -EXECABORT */
    int txn_watch_lost;          /* the connection holding the WATCH was lost: EXEC answers nil */
    int txn_had_watch;           /* EXEC in flight: the transaction had WATCHed keys */
    int txn_op;                  /* TxnOp in flight on txn_conn, TXN_OP_NONE between commands */
    int txn_saved_op;            /* op to go on with once MULTI (or a replayed MULTI) is acknowledged */
    int txn_op_nkeys;            /* keys of the WATCH in flight */
    char txn_cur_name[24];       /* the command in flight inside MULTI, recorded once QUEUED */
    const char *txn_local_reply; /* reply to send once a TXN_OP_CLEANUP's reply is in */
    int txn_local_reply_len;
    /* Names of the commands the backend has QUEUED, for the per-element
     * RESP3 -> RESP2 downgrade of EXEC's reply. */
    char (*txn_cmds)[24];
    int txn_ncmds, txn_cmds_cap;
    /* Replay on -MOVED: the raw bytes of every command the backend has
     * QUEUED, plus the one in flight from txn_cur_start on. */
    char *txn_buf;
    int txn_buf_len, txn_buf_cap, txn_cur_start;
    int txn_replay_off;    /* txn_buf outgrew transaction-replay-buffer-size: no replay */
    int txn_redirects;     /* replays done so far for this transaction */
    int txn_replay_expect; /* replies still owed to a replay in flight */
    int txn_replay_bad;    /* a replayed command came back with something but +QUEUED */
    int txn_replay_moved;  /* node index of a -MOVED seen during the replay, -1 = none */
    int txn_deferred;      /* keyless commands answered +QUEUED before the transaction had a
                            * node: in txn_buf / txn_cmds, not sent anywhere yet */
    /* ── ACL identity (see src/acl.c) ──────────────────────────────────── */
    int acl_authenticated; /* 1 = using a non-default ACL identity */
    char acl_user[64];
    char acl_pass[512];
    int acl_userlen, acl_passlen;
    PoolConn *acl_conns[MAX_NODES]; /* per-node pinned, authenticated conn;
                                            NULL = not yet connected to that node */
    /* Same, per replica (indexed like topo.replicas), for the commands that
     * also go to replicas: CONFIG and SCRIPT FLUSH / LOAD. */
    PoolConn *acl_replica_conns[MAX_REPLICAS];
    int waiting_acl_help;    /* 1 = pending reply is an ACL HELP probe */
    int waiting_admin_check; /* ADMIN_CHECK_LIST / _KILL = pending reply
                                       is that command's admin check probe
                                       (see acl.c); 0 = none */
    /* ── RESP protocol version (see src/hello.c) ────────────────────────── */
    int resp; /* 2 or 3; set at accept() time, changed by HELLO */
};

/* ── fan-out sub-request and context ───────────────────────────────── */
struct FanoutSub {
    FanoutCtx *ctx;
    int sub_idx;
    int node_idx; /* an index into topo.replicas when replica is set */
    int replica;
    int slot; /* picks the POOL_SHARED connection when ctx->req is set */
    PoolConn *conn;
    char *rbuf;
    int rbuf_len, rbuf_cap;
    int done, error;
    /* The command as sent, kept to resend it after a -MOVED/-ASK (see mux.c,
     * fanout_sub_redirect()) or once a pool connection frees up (wait_pool
     * below), and the redirects followed so far. no_redirect: a sub sent to
     * a chosen node (fanout_to_nodes()) keeps cmd only for the wait, and
     * takes a -MOVED/-ASK as TRYAGAIN, as it did before it kept one. */
    char *cmd;
    int cmd_len;
    int redirects;
    int no_redirect;
    /* Waiting in this pool's sub_wait for a connection, to send cmd (after
     * an ASKING when wait_asking is set); NULL otherwise. */
    ConnPool *wait_pool;
    int wait_asking;
};

struct FanoutCtx {
    ClientConn *client; /* NULL once a multiplexed request is orphaned */
    /* Set when this fan-out is a multiplexed request: subs go out over
     * POOL_SHARED connections and the aggregated reply completes req instead
     * of being written to client->wbuf. client->fanout_ctx stays NULL. */
    Req *req;
    int db; /* the client's db when the subs went out */
    char cmd[16];
    int nsubs, ndone, had_error;
    FanoutSub *subs;
    int total_keys;
    int *mget_sub;
    int *mget_pos;
    uint64_t scan_node_cursors[MAX_NODES];
    int scan_ntargets;
    int scan_target_nodes[MAX_NODES];
    int sub_for_node[MAX_NODES];
    int lcs_mode;
    long long slowlog_count; /* SLOWLOG/COMMANDLOG GET: max merged entries, -1 = all */
    uint32_t info_sections;  /* INFO: requested sections, a bit per section (see info.c) */
};

/* ── cluster / config ───────────────────────────────────────────────── */
typedef struct {
    char node_id[64], ip[64];
    int port;
    char flags[128];
    int is_primary;
    /* Primaries only: 1 once this index has been missing from CLUSTER NODES
     * past cluster-node-fail-grace-ms with no other node taking over its
     * slots (deleted from the cluster, or failed and never replaced). The
     * index is kept so the others stay stable, but nothing is sent to it and
     * it is left out of every listing. Cleared if its node_id comes back. */
    int removed;
} ClusterNode;

/* A replica from CLUSTER NODES. Only CONFIG GET/SET use replicas (see
 * handle_config_cmd() in fanout.c); nothing is routed to them. */
typedef struct {
    ClusterNode node; /* is_primary 0 */
    char primary_id[64];
} ReplicaNode;

/* Per-worker frozen view of the cluster topology, refreshed wholesale from
 * the global g_nodes/g_node_gen/g_slot_map/g_node_count/g_topology_version
 * (see worker_sync_topology() in pool.c) whenever g_topology_version moves.
 * A worker reads only its own copy while processing a command, so a single
 * command's routing decisions stay self-consistent even if the background
 * refresh thread publishes a new topology mid-command. */
typedef struct {
    ClusterNode nodes[MAX_NODES];
    int node_gen[MAX_NODES];
    int node_has_slots[MAX_NODES];
    int node_count;
    int slot_map[CLUSTER_SLOTS];
    int version;
    /* Replicas, indexed like g_replicas: a stable index per node_id, gen
     * bumped when its address changes or it comes and goes, alive 0 while
     * it's failed or gone from CLUSTER NODES. */
    ReplicaNode replicas[MAX_REPLICAS];
    int replica_gen[MAX_REPLICAS];
    int replica_alive[MAX_REPLICAS];
    int replica_count;
} TopoSnapshot;

/* A user's answer to the admin check (see acl.c) for one command (kind):
 * allowed, or the -NOPERM reply to send, until until_us. */
#define ADMIN_CACHE_SIZE   16
#define ADMIN_CACHE_TTL_US (5 * 1000000ULL)
#define ADMIN_CHECK_LIST   1 /* CLIENT LIST */
#define ADMIN_CHECK_KILL   2 /* CLIENT KILL */
typedef struct {
    char user[sizeof(((ClientConn *)0)->acl_user)];
    int userlen;
    int kind;
    int allowed;
    char err[256];
    int errlen;
    uint64_t until_us;
} AdminCheck;

/* ── worker ─────────────────────────────────────────────────────────── */
typedef struct {
    int thread_id;
    pthread_t tid;
    EventLoop *el;
    DbGroup *db_groups;
    int db_group_count, db_group_cap;
    pthread_mutex_t db_lock;
    /* Sized at startup to g_config.max_connection (see worker_thread()),
     * since that value is only known once proxy.conf has been parsed. */
    ClientConn **client_map;
    PoolConn **backend_map;
    uint8_t *fd_mask;
    TopoSnapshot topo;
    int topology_version_seen;
    /* g_pool_config_version as of the last worker_apply_pool_config(). */
    int pool_config_seen;
    /* Self-pipe: read end sits in this worker's own event loop like any
     * other fd, write end is used by the topology refresh thread (see
     * reconcile_and_publish()/wake_all_workers() in cluster.c) to kick this
     * worker out of a blocking el_poll(-1) as soon as a new topology is
     * published, instead of waiting for it to next wake up on its own via
     * client/backend traffic. -1 until worker_thread() sets it up. */
    int wake_r, wake_w;
    /* Clients that resumed reading with pipelined commands still buffered.
     * No epoll event reports bytes already read, so the worker runs these (see
     * client_run_buffered_input()). Sized to g_config.max_connection. */
    ClientConn **input_ready;
    int input_ready_len;
    /* Set once worker_thread() has initialized db_lock and db_groups, so
     * PROXY POOLS on another worker knows it's safe to walk this one's
     * pools (see src/metrics.c). */
    atomic_int stats_ready;
    /* Clients assigned to this worker, for INFO clients/proxy and for the
     * main thread's least-connections pick (see accept_loop() in
     * valkey-proxy.c). The main thread adds 1 when it hands a client over --
     * before the worker has even seen it, so a burst of connects spreads out
     * instead of all landing on the same least-loaded worker -- and the
     * worker subtracts 1 when the client closes or fails to set up. */
    atomic_int client_count;
    /* CLIENT LIST requests from other workers waiting for this one's
     * clients (inbox), and this worker's own requests every worker has
     * answered (done), both under list_lock. list_ready is set while the
     * wake pipe is watched, so other workers can hand requests to it (see
     * client_list.c). */
    pthread_mutex_t list_lock;
    struct ClientListReq **list_inbox, *list_done;
    int list_inbox_len, list_inbox_cap;
    atomic_int list_ready;
    /* Highest client_count this worker has reached since startup, for INFO
     * proxy. Only the main thread writes it. */
    atomic_int client_peak;
    /* Pipe the main thread passes accepted client fds through, one int per
     * write (atomic, below PIPE_BUF). Created by main() before the worker
     * starts; read end non-blocking and watched by the worker, write end
     * blocking so a worker that falls far behind back-pressures accept. */
    int handoff_r, handoff_w;
    /* 0 until worker_thread() is watching handoff_r (1) or has given up
     * during setup (-1); the main thread hands this worker nothing until 1. */
    atomic_int handoff_ready;
    AdminCheck admin_cache[ADMIN_CACHE_SIZE];
    /* One POOL_NORMAL pool per replica, db 0, opened when the worker starts
     * and kept for CONFIG GET/SET (see worker_sync_topology()). Its gen as
     * of the last sync is replica_pool_gen[i] - 1; 0 = no pool yet. */
    ConnPool replica_pools[MAX_REPLICAS];
    int replica_pool_gen[MAX_REPLICAS];
    /* POOL_ACL pools of the replicas, made and flushed together with
     * replica_pools: an ACL client's own connections to them. */
    ConnPool replica_acl_pools[MAX_REPLICAS];
} Worker;

typedef struct {
    char server_ip[254]; /* IPv4 address or DNS hostname (up to 253 characters). */
    int server_port;
    char bind_ip[254]; /* same; "*" or empty for every interface. */
    int proxy_port;
    int worker_thread_no, db;
    char unix_socket_path[256];
    /* TLS (see src/tls.c), only settable in a BUILD_TLS=yes build. */
    char tls_cert_file[256], tls_key_file[256];       /* shown to clients */
    char tls_auth_clients[16];                        /* "yes" (default), "optional" or "no", as in Valkey */
    char tls_ca_cert_file[256], tls_ca_cert_dir[256]; /* what clients' certificates are checked against */
    int tls_backend_verify_peer;                      /* 1 (default) = check the node's certificate */
    char tls_backend_ca_cert_file[256], tls_backend_ca_cert_dir[256];
    char tls_backend_cert_file[256], tls_backend_key_file[256];
    char tls_backend_server_name[254]; /* "" = check against the address dialed */
    int max_multikey_payload;
    int max_connection;
    /* Multiplexing (see src/mux.c): single-key and fan-out commands share
     * shared-connection-per-node connections per node instead of checking
     * one out per command, and a client may have up to
     * max-pipeline-inflight of them in flight at once. */
    int backend_multiplexing;
    int shared_connection_per_node;
    int max_pipeline_inflight;
    /* Most bytes of queued commands a transaction keeps for replaying it on
     * the new node after a -MOVED (see src/txn.c); 0 = never replay. */
    int transaction_replay_buffer_size;
    int cluster_refresh_interval_ms; /* 0 = periodic refresh disabled */
    int cluster_node_fail_grace_ms;
    /* Connect timeout for backend connections made *after* startup: pool
     * (re)connects from a worker thread and the periodic topology refresh's
     * own probes. Kept short by default so a momentarily-unreachable node
     * (e.g. a replica still finishing promotion, or a confirmed-dead seed)
     * doesn't tie up a worker thread or stall a whole refresh cycle for
     * seconds -- unlike the one-shot startup discovery, which uses the more
     * generous startup_fetch_timeout_ms since it blocks nothing but its own
     * boot. */
    int backend_connect_timeout_ms;
    /* Bounds both the connect and each read of the startup CLUSTER NODES
     * fetch from server-ip:server-port (fetch_cluster_nodes()). */
    int startup_fetch_timeout_ms;
    /* Overrides for what HELLO and INFO report about the backend; empty
     * means report what the backends say (see src/info.c). */
    char reported_version[32];
    char reported_role[16];
    char reported_modules[448];
    /* Who may run PROXY CONFIG (see src/proxy_config.c): comma-separated
     * ACL user names, from every proxy-config-admin-users /
     * proxy-config-readonly-users line. Admin users may run every
     * subcommand, read-only users GET and HELP. Empty = nobody. */
    char proxy_config_admin_users[1024];
    char proxy_config_readonly_users[1024];
    /* 1 = CONFIG GET/SET are sent to every primary (see handle_config_cmd()
     * in src/fanout.c); 0 = CONFIG is refused. Settable at runtime. */
    int config_command_enable;
    /* Logging (see src/log.h): log-level itself lives in g_log_level.
     * log-path as written in proxy.conf ("" = stderr), fixed at startup. */
    char log_path[256];
} Config;

/* ── globals ────────────────────────────────────────────────────────── */
extern Config g_config;
extern ClusterNode g_nodes[MAX_NODES];
extern int g_node_count;
extern int g_slot_map[CLUSTER_SLOTS];
/* Parallel to g_nodes: bumped whenever index i's identity is reassigned
 * (new shard taking over a free index, failover to a different physical
 * node, or grace-period eviction after an unpromoted primary fail). Workers
 * compare their cached NodePools.gen against this to know which pools need
 * to be flushed/reconnected -- see worker_sync_topology() in pool.c. */
extern int g_node_gen[MAX_NODES];
/* Whether index i owns at least one slot as of the last published topology.
 * False for an index that's been grace-released with no new claimant
 * (scenario 2) -- workers use this to tell that case apart from a failover
 * (scenario 3, gen also bumped but the index *does* still own slots, just
 * under a new address) so they know whether reconnecting is worthwhile. */
extern int g_node_has_slots[MAX_NODES];
/* Replicas, published with the rest of the topology (see TopoSnapshot). */
extern ReplicaNode g_replicas[MAX_REPLICAS];
extern int g_replica_gen[MAX_REPLICAS];
extern int g_replica_alive[MAX_REPLICAS];
extern int g_replica_count;
extern atomic_int g_topology_version;
/* Sticky, process-wide: 0 until the first client's "HELLO 3" successfully
 * probes backend RESP3 support (see resp3_start_probe() in hello.c), then
 * stays 1 for the rest of the process's life -- never reset back to 0. Once
 * set, every PoolConn lazily upgrades itself to RESP3 the next time it's
 * used to forward a command (see resp3_conn_needs_upgrade()/
 * resp3_start_conn_upgrade() in hello.c), regardless of which client's
 * command triggers that. Deliberately much simpler than g_topology_version:
 * there is no "downgrade" to detect, so no per-worker snapshot/diff is
 * needed -- a plain atomic load at the point of use suffices. */
extern atomic_int g_backend_resp3_active;
extern atomic_llong g_next_client_id;
extern pthread_rwlock_t g_topology_lock;
extern Worker g_workers[MAX_WORKERS];
extern int g_tcp_fd, g_unix_fd;

/* ── event mask helpers ─────────────────────────────────────────────── */
void client_queue_buffered_input(Worker *w, ClientConn *client);
int conn_read_pending(int fd); /* see src/tls.c */
/* Input no readable event will report: already in the client's buffer, or
 * decrypted and still held by OpenSSL. */
static inline int client_input_pending(const ClientConn *client) {
    return client->input_off < client->input_len || client->retry_header || conn_read_pending(client->fd) > 0;
}
static inline void fd_watch(Worker *w, int fd, int events) {
    if (fd < 0 || fd >= g_config.max_connection) return;
    w->fd_mask[fd] |= (uint8_t)events;
    el_add(w->el, fd, w->fd_mask[fd]);
    /* Every path that finishes a client command hands the client back to
     * input via fd_watch(EL_READABLE) -- the one choke point where buffered
     * commands can be picked up again. */
    if ((events & EL_READABLE) && w->client_map[fd] && client_input_pending(w->client_map[fd]))
        client_queue_buffered_input(w, w->client_map[fd]);
}
static inline void fd_unwatch(Worker *w, int fd, int events) {
    if (fd < 0 || fd >= g_config.max_connection) return;
    w->fd_mask[fd] &= (uint8_t)~events;
    if (w->fd_mask[fd])
        el_add(w->el, fd, w->fd_mask[fd]);
    else
        el_del(w->el, fd);
}

/* ── config / network ───────────────────────────────────────────────── */
void parse_conf(const char *path);
void set_nonblocking(int fd);
int tcp_connect_timeout(const char *ip, int port, int timeout_ms);
int create_tcp_listener(const char *ip, int port);
int create_unix_listener(const char *path);

/* ── client and backend I/O (see src/tls.c) ───────────────────────────
 * Every client and backend fd is read, written and closed through these:
 * TLS in a BUILD_TLS=yes build (but for Unix socket clients), plain
 * read() / write() / close() otherwise. */
#ifdef USE_TLS
#define PROXY_TLS 1
#else
#define PROXY_TLS 0
#endif
ssize_t conn_read(int fd, void *buf, size_t len);
ssize_t conn_write(int fd, const void *buf, size_t len);
int conn_close(int fd);
int backend_idle_readable_ok(int fd);
#ifdef USE_TLS
int tls_init(void);
int client_tls_start(int fd, const char *addr);
int client_tls_accept(int fd, int *events, char *err, size_t cap);
void client_tls_cert_info(char *serial, size_t cap, long long *expires);
int backend_tls_handshake(int fd, const char *host, int port, int timeout_ms);
void backend_tls_cert_info(char *client_serial, size_t client_cap, long long *client_expires, char *ca_serial,
                           size_t ca_cap, long long *ca_expires);
#endif

/* Monotonic microseconds, for measuring how long clients wait on a pool. */
static inline uint64_t mono_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ULL + (uint64_t)ts.tv_nsec / 1000ULL;
}

/* ── cluster ────────────────────────────────────────────────────────── */
void fetch_cluster_nodes(void);
int key_slot(const char *key, int klen);
/* Starts the topology refresh thread, once: it refreshes every
 * cluster-refresh-interval-ms (never while that is 0) and whenever
 * topology_request_refresh() asks. */
void topology_start_refresh_thread(void);
/* Asks the refresh thread for a CLUSTER NODES fetch now (a -MOVED came
 * back), whatever cluster-refresh-interval-ms is; requests close together
 * share one fetch. Any thread. */
void topology_request_refresh(void);
/* Nudges every worker out of el_poll() (see cluster.c). */
void wake_all_workers(void);
static inline int topology_version_load(void) {
    return atomic_load_explicit(&g_topology_version, memory_order_acquire);
}
static inline int backend_resp3_active_load(void) {
    return atomic_load_explicit(&g_backend_resp3_active, memory_order_acquire);
}

/* ── RESP protocol ──────────────────────────────────────────────────── */
int resp_parse_header(const char *buf, int len, char *cmd, int *cmdlen_out, int *key_off_out, int *keylen_out,
                      int *argc_out, int *total_cmd_len_out);
int resp_response_len(const char *buf, int len);
int resp_get_nth_arg(const char *buf, int len, int n, const char **out, int *out_len);
int resp_extract_keys(const char *buf, int len, const char *cmd, const char **key_ptrs, int *key_lens, int max_keys);
int resp_extract_all_args(const char *buf, int len, const char **args, int *arglens, int max);
int resp_extract_blocking_keys(const char *buf, int len, const char *cmd, const char **kp, int *kl, int max_keys);
int resp_xread_has_block(const char *buf, int len);
char *build_resp_cmd(const char *cmd, int cmdlen, const char **args, const int *arglens, int nargs, int *out_len);
/* ── RESP3 ─────────────────────────────────────────────────────────────
 * Convert a complete RESP3-shaped reply (buf[0..len)) into an equivalent
 * RESP2 byte sequence, written to a newly malloc'd *out (caller frees).
 * nil_array_depth selects which recursion depth (0 = the reply's own
 * outermost element, 1 = an immediate child of it, -1 = never) a bare `_`
 * becomes `*-1\r\n` (nil array) instead of the default `$-1\r\n` (nil bulk)
 * -- see cmd_resp2_nil_array_depth(). Returns 0 on success, -1 if buf isn't
 * valid RESP (treat like any other malformed backend reply). */
int resp3_downgrade(const char *buf, int len, int nil_array_depth, char **out, int *out_len);
/* Same, but for a pub/sub push message: only ever called on a buffer whose
 * outermost type is `>` (push), which becomes `*` (array); no nil case
 * applies to push messages. */
int resp3_downgrade_push(const char *buf, int len, char **out, int *out_len);
/* Structural (non-marker) RESP3→RESP2 fixups for the handful of commands
 * whose RESP3 reply changes nesting depth with no distinguishing type byte
 * at all -- resp3_downgrade() above can't detect these on its own. Call
 * *after* resp3_downgrade() has already run; see cmd_resp3_pair_transform()
 * in cmd.c for which commands need which one. Both return 0 (transformed,
 * out/out_len set, caller frees), 1 (buf isn't in the expected shape --
 * caller keeps using its original, already-downgraded buffer unchanged),
 * or -1 (malformed input -- caller should likewise just fall back to the
 * original buffer rather than treat this as a hard error). */
int resp3_flatten_pairs(const char *buf, int len, char **out, int *out_len);
int resp3_nest_pairs(const char *buf, int len, char **out, int *out_len);

/* Growable byte buffer (see resp.c). Both appenders return 0 on success,
 * -1 on allocation failure; the caller owns and frees buf. */
typedef struct {
    char *buf;
    int len, cap;
} GrowBuf;
int gb_append(GrowBuf *g, const char *data, int len);
int gb_append_fmt(GrowBuf *g, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

/* ── connection pool ────────────────────────────────────────────────── */
void pool_init(Worker *w, ConnPool *p, PoolType type, int node_idx, int db);
void pool_init_sized(Worker *w, ConnPool *p, PoolType type, int node_idx, int db, int max, int min);
const ClusterNode *pool_node(const Worker *w, const ConnPool *p);
int pool_new_fd(Worker *w, ConnPool *p);
PoolConn *pool_acquire_nb(Worker *w, ConnPool *p);
void pool_wait_or_fail(Worker *w, ConnPool *p, ClientConn *client);
void pool_remove_waiter(ConnPool *p, ClientConn *client);
int pool_enqueue_sub(ConnPool *p, FanoutSub *sub);
void pool_remove_sub(ConnPool *p, FanoutSub *sub);
void pool_kick_waiters(Worker *w, ConnPool *p);
void pool_release(Worker *w, PoolConn *c);
void pool_destroy_conn(Worker *w, PoolConn *c);
/* Brings this worker's pools in line with g_pool_min/g_pool_max after PROXY
 * CONFIG SET changed them. Worker thread only, at the top of its event loop,
 * where no PoolConn pointer is held on the stack. */
void worker_apply_pool_config(Worker *w);
DbGroup *db_group_get(Worker *w, int db);
void worker_sync_topology(Worker *w);

/* ── multiplexed requests (see src/mux.c) ───────────────────────────── */
struct Req {
    ClientConn *client; /* NULL = client gone; the reply is dropped on arrival */
    Req *next;
    int done;
    char *reply;
    int reply_len;
    FanoutCtx *fanout; /* set while a fan-out request's subs are out */
    /* Reply shaping, captured when the command was sent rather than read
     * from the client later, since more commands may have run since. */
    int client_resp, nil_array_depth, pair_transform;
    CmdLog cmdlog; /* taken over from the client (see mux_req_new()) */
    /* Set by mux_send_cmd(): the command as sent and where it went, kept to
     * resend it after a -MOVED/-ASK; redirects = how many were followed. */
    char *cmd;
    int cmd_len, db, slot, redirects;
};

void mux_pool_init(Worker *w, ConnPool *p);
void mux_pool_reset(Worker *w, ConnPool *p, int reconnect, const char *msg);
int client_mux_busy(const ClientConn *client);
int client_can_mux(const ClientConn *client, const char *cmd, int total_cmd_len);
int mux_client_output_full(const ClientConn *client);
Req *mux_req_new(ClientConn *client);
void mux_req_complete(Worker *w, Req *req, const char *buf, int len);
void mux_queue_error(ClientConn *client, const char *line, int len);
void mux_input_done(Worker *w, ClientConn *client);
int mux_send_cmd(Worker *w, ClientConn *client, int node_idx, int slot, const char *buf, int len);
int mux_send_sub(Worker *w, FanoutSub *sub, int db, const char *buf, int len);
void mux_client_flush(Worker *w, ClientConn *client);
void mux_client_release(ClientConn *client);
void mux_conn_writable(Worker *w, PoolConn *conn);
void mux_conn_readable(Worker *w, PoolConn *conn);

/* ── -MOVED / -ASK redirects (see src/redirect.c) ──────────────────── */
#define MAX_REDIRECTS 3
enum { REDIR_NONE = 0, REDIR_MOVED, REDIR_ASK };
/* Classifies a reply: REDIR_MOVED / REDIR_ASK with *slot and *target (an
 * index into w->topo.nodes, -1 if the address isn't a known node), or
 * REDIR_NONE. */
int redirect_parse(Worker *w, const char *buf, int len, int *slot, int *target);
/* A -MOVED: points this worker's slot map at target (if known) and asks for
 * a topology refresh. */
void redirect_on_moved(Worker *w, int slot, int target);
/* What a client gets instead of a redirect the proxy can't follow. */
extern const char REDIRECT_TRYAGAIN[];
extern const int REDIRECT_TRYAGAIN_LEN;
/* Logs a redirect the proxy is about to follow, or gives up on. */
void redirect_log(Worker *w, int kind, int slot, int target, int redirects, int giving_up);
/* The non-multiplexed paths (ACL connections, blocking commands): the
 * client's current command is fully buffered and may be resent. */
int client_cmd_resendable(const ClientConn *client);
/* Drops the reply to an ASKING the proxy put ahead of a command
 * (conn->skip_replies) from the front of conn->rbuf. Returns the length of
 * the next complete reply after that, 0 if none yet, -1 on a bad one. */
int backend_skip_replies(PoolConn *conn);
/* A reply of rlen bytes in conn->rbuf for cl's command, on an ACL, a
 * normal or a blocking connection: if it is a -MOVED/-ASK, resends the command to the
 * node it names and returns 1 (conn is done with). Returns 0 to deliver
 * *reply / *reply_len (preset by the caller to conn->rbuf / rlen), which
 * is REDIRECT_TRYAGAIN for a redirect that can't be followed. */
int backend_redirect(Worker *w, ClientConn *cl, PoolConn *conn, int rlen, const char **reply, int *reply_len);

/* ── command routing ────────────────────────────────────────────────── */
PoolType cmd_get_pool_type(const char *cmd);
int cmd_in_list(const char *cmd, const char **list);
int cmd_is_supported(const char *cmd);
int cmd_subcmd_supported(const char *cmd, const char *sub, int sublen);
void str_toupper(char *s);
PoolType route_command(ClientConn *client, const char *cmd);
CmdClass classify_command(const char *cmd, PoolType pt);
int cmd_is_fanout(const char *cmd);
void record_last_cmd(ClientConn *client, const char *cmd, const char *key, int keylen);

/* ── per-command debug log (src/cmdlog.c) ── */
void cmdlog_begin(Worker *w, ClientConn *client, const char *cmd, CmdClass cls, PoolType pt, int argc);
void cmdlog_route(Worker *w, ClientConn *client, int node_idx, int slot);
/* Before bytes are written to client's socket: logs the command in
 * progress, if any, with buf's first reply as its status. */
void cmdlog_on_write(ClientConn *client, const char *buf, int len);
/* Logs l for client (buf NULL: the client went away first). */
void cmdlog_finish(CmdLog *l, const ClientConn *client, const char *buf, int len);
/* Which recursion depth (if any) of cmd's reply is semantically a nil
 * *array* rather than a nil bulk string -- feeds resp3_downgrade()'s
 * nil_array_depth argument directly. -1 = never (the common case). Most
 * affected commands are 0 (their own reply, e.g. a blocking command's
 * timeout); GEOPOS is the one exception needing 1 (see resp.c). Case-
 * insensitive. */
int cmd_resp2_nil_array_depth(const char *cmd);
/* 0 = no structural fixup needed, 1 = resp3_flatten_pairs(), 2 =
 * resp3_nest_pairs() -- see cmd.c for the command lists and resp.c for
 * what each transform does. Case-insensitive. */
int cmd_resp3_pair_transform(const char *cmd);

/* ── client helpers ─────────────────────────────────────────────────── */
void client_send_error(Worker *w, ClientConn *client, const char *msg);
void client_send_crossslot(Worker *w, ClientConn *client);
/* Writes reply[0..len) to client as-is (queued behind earlier multiplexed
 * replies if any are still owed). */
void client_send_raw(Worker *w, ClientConn *client, const char *reply, int len);
#ifdef USE_TLS
void client_tls_handshake(Worker *w, ClientConn *client);
#endif
/* Appends data[0..len) to the client's subscription output (obuf, see
 * ClientConn) and arms it for writing. Returns -1 out of memory. */
int client_obuf_append(Worker *w, ClientConn *client, const char *data, int len);
/* Answers the current command with reply[0..len) without running it: skips
 * whatever of its body is still unread so the next command parses cleanly,
 * and goes back to reading. */
void client_reject_cmd(Worker *w, ClientConn *client, const char *reply, int len);
/* client_reject_cmd() with "-ERR <msg>". */
void client_reject_error(Worker *w, ClientConn *client, const char *msg);
/* Starts collecting the current command in pbuf (CS_BUFFERING_CMD). Returns
 * 1 if it is already whole, 0 if more has to be read, -1 if it was rejected
 * or the client was closed. */
int client_buffer_cmd(Worker *w, ClientConn *client);
void close_client(Worker *w, ClientConn *client);
void resume_client_after_conn(Worker *w, ClientConn *client, PoolConn *conn);
void client_recover_after_backend_error(Worker *w, ClientConn *client, PoolConn *conn, const char *msg);
/* Deliver a complete backend reply (buf[0..len)) to cl: runs it through
 * resp3_downgrade() first when cl is RESP2 but conn has been upgraded to
 * RESP3, otherwise copies it verbatim. Grows cl->wbuf as needed. Returns 0
 * on success (caller proceeds as normal), -1 if resp3_downgrade() rejects
 * buf as malformed (cl/conn still alive -- caller should treat this like
 * any other bad backend response), or -2 if an OOM already forced this
 * function to call client_send_error()+close_client() itself (caller must
 * return immediately without touching cl or conn again). */
int deliver_backend_reply(Worker *w, ClientConn *cl, PoolConn *conn, const char *buf, int len);
/* The RESP3->RESP2 conversion deliver_backend_reply() applies, for a reply to
 * a command with the given cmd_resp2_nil_array_depth() and
 * cmd_resp3_pair_transform(). 0 on success (*out malloc'd, caller frees),
 * -1 if buf is malformed or on allocation failure. */
int resp3_downgrade_reply(const char *buf, int len, int nil_array_depth, int pair_transform, char **out, int *out_len);

/* ── backend / client event handlers ───────────────────────────────── */
void handle_backend_writable(Worker *w, PoolConn *conn);
void handle_backend_readable(Worker *w, PoolConn *conn);
void handle_client_writable(Worker *w, ClientConn *client);
void handle_client_readable(Worker *w, ClientConn *client);
void client_run_buffered_input(Worker *w);

/* ── fan-out handlers ───────────────────────────────────────────────── */
int topo_first_primary(Worker *w);
int topo_all_primaries(Worker *w, int *out);
void fanout_ctx_free(FanoutCtx *ctx);
void handle_fanout_sub_readable(Worker *w, PoolConn *conn);
void fanout_aggregate_and_reply(Worker *w, FanoutCtx *ctx);
void fanout_sub_resume(Worker *w, FanoutSub *sub, PoolConn *conn);
void fanout_sub_abort(Worker *w, FanoutSub *sub);
/* A multiplexed fan-out sub's reply (buf == NULL: it failed). */
void fanout_sub_complete(Worker *w, FanoutSub *sub, const char *buf, int len, int backend_resp3);
void handle_fanout_cmd(Worker *w, ClientConn *client, const char *cmd);
void handle_noslot_cmd(Worker *w, ClientConn *client, const char *cmd, int cmdlen);
void handle_scan_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_multikey_complete(Worker *w, ClientConn *client, const char *cmd);

/* ── pub/sub and blocking ───────────────────────────────────────────── */
void handle_sub_conn_readable(Worker *w, PoolConn *conn);
void pubsub_release_all(Worker *w, ClientConn *cl);
void pubsub_conn_relocated(ClientConn *cl, const PoolConn *old, PoolConn *nw);
void handle_blocking_complete(Worker *w, ClientConn *client, const char *cmd);
/* Sends the client's buffered command (hbuf or pbuf) to node_idx over a
 * pool_type connection, or through its ACL connection, waiting for one if needed. */
void client_dispatch_to_node(Worker *w, ClientConn *client, int node_idx, PoolType pool_type);
void handle_pubsub_cmd(Worker *w, ClientConn *client, int cmdlen, const char *cmd, const char *key, int keylen);
/* Before a command that doesn't go to a subscription connection: if replies
 * are still owed on one, fences it and retains the current header
 * to retry once the earlier replies have been relayed. Returns
 * 1 if held (or the client closed), 0 to go on now. */
int pubsub_hold_before_cmd(Worker *w, ClientConn *client);
void handle_pubsub_inspect_cmd(Worker *w, ClientConn *client);
void handle_slowlog_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_commandlog_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_hotkeys_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_config_cmd(Worker *w, ClientConn *client, int cmdlen);
void config_command_log(int on);
void handle_module_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_script_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_function_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_command_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_client_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_cluster_cmd(Worker *w, ClientConn *client, int cmdlen);
/* CLIENT INFO's flags field, P for a subscribed client as on Valkey; CLIENT
 * LIST's FLAGS filter matches against it. */
static inline const char *client_info_flags(const ClientConn *c) {
    if (c->in_transaction) return "x";
    return c->sub_count + c->psub_count > 0 ? "P" : "N";
}
int format_client_info_line(Worker *w, ClientConn *client, char *out, int cap);
int client_name_check(Worker *w, ClientConn *client, const char *name, int namelen);
int client_set_name(Worker *w, ClientConn *client, const char *name, int namelen);
void send_multibulk_reply(Worker *w, ClientConn *client, const char **lines, int n);
void send_bulk_reply(Worker *w, ClientConn *client, const char *data, int len);
/* Sends resp[0..resp_len) to client as its reply and takes ownership of resp. */
void fanout_send_response(Worker *w, ClientConn *client, char *resp, int resp_len);
/* Sends cmd_buf to each node in targets on its POOL_NORMAL pool and
 * aggregates by ctx->cmd once every node has replied. ctx must already be
 * attached to client (client->fanout_ctx). */
void fanout_to_nodes(Worker *w, ClientConn *client, FanoutCtx *ctx, const char *cmd_buf, int cmd_len,
                     const int *targets, int ntargets);

/* ── CLIENT LIST / CLIENT KILL (see src/client_list.c) ─────────────── */
typedef struct ClientListReq ClientListReq;
void handle_client_list(Worker *w, ClientConn *client);
void handle_client_kill(Worker *w, ClientConn *client);
void client_list_service(Worker *w);
void client_list_forget(ClientConn *client);
void client_list_stop(Worker *w);

/* ── proxy-local commands (see src/metrics.c) ───────────────────────── */
void handle_proxy_cmd(Worker *w, ClientConn *client, int cmdlen);
/* PROXY CONFIG GET|SET|SAVE|HELP (see src/proxy_config.c). */
void handle_proxy_config_cmd(Worker *w, ClientConn *client);
/* Records the settable parameters' startup values, which PROXY CONFIG SAVE
 * compares against. Call once, right after parse_conf(). */
void proxy_config_init(void);
/* Appends the "# Pools" section that PROXY POOLS returns. 0 on success,
 * -1 on allocation failure. */
int proxy_pools_append(Worker *w, GrowBuf *g);

/* ── INFO (see src/info.c) ──────────────────────────────────────────── */
void info_init(const char *argv0, const char *conf_path);
/* Absolute path of the config file the proxy was started with. */
const char *info_config_file(void);
char *wrap_text_reply(int resp3, const char *text, int len, int *out_len);
/* A module the backends have loaded, as HELLO reports it. */
#define MAX_BACKEND_MODULES 32
typedef struct {
    char name[64];
    long long ver;
} BackendModule;
void info_set_backend_info(const char *valkey_version, const char *redis_version, const BackendModule *mods, int nmods);
/* What HELLO and INFO report, with the reported_* config overrides
 * applied. */
void info_get_reported_versions(char *valkey_version, size_t vcap, char *redis_version, size_t rcap);
const char *info_reported_role(void);
int info_get_reported_modules(BackendModule *out, int cap);
void handle_info_cmd(Worker *w, ClientConn *client, int cmdlen);
char *info_aggregate(Worker *w, FanoutCtx *ctx, int *out_len);
void handle_proxy_info_cmd(Worker *w, ClientConn *client, int cmdlen);
char *proxy_info_aggregate(Worker *w, FanoutCtx *ctx, int *out_len);

/* ── ACL / AUTH ──────────────────────────────────────────────────────── */
void handle_auth_cmd(Worker *w, ClientConn *client);
void handle_acl_conn_readable(Worker *w, PoolConn *conn);
int acl_route_business_cmd(Worker *w, ClientConn *client, int node_idx);
void acl_teardown_all(Worker *w, ClientConn *client);
int acl_send_sub(Worker *w, FanoutSub *sub, const char *buf, int len, int asking);
void acl_fanout_conn_fail(Worker *w, PoolConn *conn, const char *why);
int acl_defer_append(PoolConn *conn, const char *data, int len);
char *acl_build_auth(const ClientConn *client, int *len);
PoolConn **acl_conn_slot(ClientConn *client, const ConnPool *p);
void route_to_node(Worker *w, ClientConn *client, int node_idx);
void handle_acl_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_acl_cat(Worker *w, ClientConn *client);
void handle_acl_help_readable(Worker *w, PoolConn *conn);
int acl_admin_check(Worker *w, ClientConn *client, int kind);

/* ── transactions (see src/txn.c) ─────────────────────────────────────── */
/* Handles a command while the client is in MULTI, or one of MULTI / EXEC /
 * DISCARD / WATCH / UNWATCH outside it. */
void txn_dispatch(Worker *w, ClientConn *client, const char *cmd, const char *key, int keylen, int argc);
/* A WATCH, or a command queued inside MULTI, is now whole in pbuf. */
void txn_buffered_complete(Worker *w, ClientConn *client, const char *cmd);
/* resume_client_after_conn() hooks: bind conn to the transaction in flight,
 * then (returns 1 if it took over) send the deferred MULTI first. */
void txn_on_conn(ClientConn *client, PoolConn *conn);
int txn_before_send(Worker *w, ClientConn *client, PoolConn *conn);
/* Copies of a queued command's bytes as they go out, for replay. */
void txn_record(ClientConn *client, const char *buf, int len);
/* Backend reply on a connection with conn->txn_client and a txn_op in flight. */
void txn_conn_readable(Worker *w, PoolConn *conn);
/* pool_destroy_conn() hook: conn (pinned to client) is going away. */
void txn_conn_gone(ClientConn *client, PoolConn *conn);
/* The transaction request in flight never got to (or back from) a backend:
 * forget it, failing the transaction as needed. */
void txn_cmd_failed(Worker *w, ClientConn *client);
/* Called before each new command: clears a txn_op left over by a failure
 * path that couldn't report back. */
void txn_reconcile(Worker *w, ClientConn *client);
/* The client's identity changed (AUTH / HELLO AUTH): its default-identity
 * pinned connection can't be used any more. */
void txn_identity_changed(Worker *w, ClientConn *client);
/* close_client(): releases everything the transaction holds. */
void txn_client_free(Worker *w, ClientConn *client);

/* ── RESP3 (HELLO command + per-connection upgrade handshake) ──────────
 * See src/hello.c. */
int resp3_conn_needs_upgrade(PoolConn *conn);
/* Both return 0 on success, -1 on allocation failure (treat exactly like any
 * other OOM at that call site -- see hello.c for why this can't block). */
int resp3_start_conn_upgrade(Worker *w, PoolConn *conn);
int resp3_start_probe(Worker *w, PoolConn *conn);
int resp3_defer_append(PoolConn *conn, const char *data, int len);
void handle_resp3_handshake_readable(Worker *w, PoolConn *conn);
void handle_hello_cmd(Worker *w, ClientConn *client, int cmdlen);
void handle_hello_auth_reply(Worker *w, PoolConn *conn, ClientConn *cl, int rlen);
void hello_auth_conn_forget(ClientConn *client);

#endif /* PROXY_H */
