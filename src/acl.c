#include "proxy.h"

/* ── ACL / AUTH ──────────────────────────────────────────────────────────
 * Manages per-client, per-node dedicated POOL_ACL connections. Once a client
 * authenticates as a non-default user, every command it sends to a backend
 * runs as that user, as it would on Valkey itself: instead of the shared
 * per-node pools it uses connections that are exclusively its own and
 * already AUTH'd as that user, one per node, lazily opened the first time
 * its traffic touches that node:
 *   - a command for one node (keyed, same-slot multi-key, blocking, keyless
 *     ones sent to the first primary) -- acl_route_business_cmd();
 *   - a fan-out's sub-requests (cross-slot multi-key, every-primary and
 *     replica fan-outs) -- acl_send_sub(), pipelined on the same connection
 *     when one node gets several;
 *   - SUBSCRIBE / PSUBSCRIBE -- its subscription connections log in as the
 *     user before anything else goes out on them (see pubsub.c);
 *   - a transaction pins the connection of its node (see src/txn.c).
 * Only ACL HELP (whose reply the proxy replaces) and the proxy's own RESP3
 * probe still use the default identity. Commands the proxy answers itself
 * (PING, SELECT, CLIENT SETNAME, ACL CAT, PROXY ...) never reach a backend,
 * so no backend ACL applies to them.
 *
 * "HELLO <ver> AUTH user pass" logs in the same way (see hello.c), but
 * atomically: its probe conn stays out of acl_conns[] until it succeeds,
 * so a failed HELLO AUTH keeps whatever identity the client already had. A
 * failed AUTH keeps it only when it fails before the login is sent (e.g. no
 * free ACL connection); once it is sent, a failure leaves the default
 * identity.
 *
 * AUTH default's success is never checked against the backend: there is no
 * "default identity" probe connection to validate it against, and the shared
 * pools never AUTH at all (pool_new_fd() only sends SELECT), so this feature
 * already assumes the backend's default user is nopass.
 */

static void acl_reply_ok(Worker *w, ClientConn *client) {
    static const char OK[] = "+OK\r\n";
    if (client->wbuf_cap < (int)sizeof(OK) - 1) {
        char *tmp = zrealloc(client->wbuf, sizeof(OK));
        if (!tmp) {
            client_send_error(w, client, "out of memory");
            close_client(w, client);
            return;
        }
        client->wbuf = tmp;
        client->wbuf_cap = (int)sizeof(OK);
    }
    memcpy(client->wbuf, OK, sizeof(OK) - 1);
    client->wbuf_len = (int)sizeof(OK) - 1;
    client->wbuf_off = 0;
    client->pbuf_len = 0;
    client->hbuf_len = 0;
    client->using_pbuf = 0;
    client->state = CS_WRITING_RESP;
    fd_watch(w, client->fd, EL_WRITABLE);
}

static void acl_soft_fail(Worker *w, ClientConn *client, const char *msg) {
    client_send_error(w, client, msg);
    client->waiting_admin_check = 0;
    client->pbuf_len = 0;
    client->hbuf_len = 0;
    client->using_pbuf = 0;
    client->state = CS_READING_HDR;
    fd_watch(w, client->fd, EL_READABLE);
}

static void acl_conn_drop(Worker *w, PoolConn **slot) {
    PoolConn *c = *slot;
    if (!c) return;
    c->waiting_client = NULL;
    c->acl_authenticating = 0;
    c->acl_is_login_probe = 0;
    *slot = NULL;
    pool_destroy_conn(w, c);
}

/* Destroys every connection of client's identity. Never returns one to its
 * pool: it is logged in as this user. Fan-out subs still queued on them
 * are gone with the client, or there are none (a client does one thing at
 * a time). */
void acl_teardown_all(Worker *w, ClientConn *client) {
    for (int i = 0; i < w->topo.node_count; i++) acl_conn_drop(w, &client->acl_conns[i]);
    for (int i = 0; i < MAX_REPLICAS; i++) acl_conn_drop(w, &client->acl_replica_conns[i]);
}

/* Where client keeps its own connection from pool p: acl_conns[] for a
 * primary's pool, acl_replica_conns[] for a replica's. */
PoolConn **acl_conn_slot(ClientConn *client, const ConnPool *p) {
    return p->replica ? &client->acl_replica_conns[p->node_idx] : &client->acl_conns[p->node_idx];
}

/* "AUTH <user> <pass>" for client's identity, malloc'd. */
char *acl_build_auth(const ClientConn *client, int *len) {
    const char *args[2] = {client->acl_user, client->acl_pass};
    int arglens[2] = {client->acl_userlen, client->acl_passlen};
    return build_resp_cmd("AUTH", 4, args, arglens, 2, len);
}

/* Takes a connection from pool p (a POOL_ACL pool) and makes it client's
 * own for that node: the AUTH for client's identity goes out first, and
 * acl_authenticating holds everything else back until it has succeeded.
 * -1 if the pool is exhausted, -2 out of memory. */
static int acl_conn_open(Worker *w, ClientConn *client, ConnPool *p, PoolConn **out) {
    PoolConn *conn = pool_acquire_nb(w, p);
    if (!conn) return -1;
    int authlen;
    char *authcmd = acl_build_auth(client, &authlen);
    if (!authcmd) {
        pool_destroy_conn(w, conn);
        return -2;
    }
    if (conn->wbuf_cap < authlen) {
        char *tmp = zrealloc(conn->wbuf, (size_t)authlen);
        if (!tmp) {
            zfree(authcmd);
            pool_destroy_conn(w, conn);
            return -2;
        }
        conn->wbuf = tmp;
        conn->wbuf_cap = authlen;
    }
    memcpy(conn->wbuf, authcmd, (size_t)authlen);
    conn->wbuf_len = authlen;
    conn->wbuf_off = 0;
    zfree(authcmd);

    conn->waiting_client = client;
    conn->acl_authenticating = 1;
    conn->acl_is_login_probe = 0;
    *acl_conn_slot(client, p) = conn;
    if (conn->fd >= 0 && conn->fd < g_config.max_connection) w->backend_map[conn->fd] = conn;
    fd_watch(w, conn->fd, EL_WRITABLE);
    *out = conn;
    return 0;
}

/* Appends a[0..alen) then b[0..blen) to *buf, all or nothing. */
static int buf_append2(char **buf, int *len, int *cap, const char *a, int alen, const char *b, int blen) {
    int need = *len + alen + blen;
    if (*cap < need) {
        int nc = need + 4096;
        char *tmp = zrealloc(*buf, (size_t)nc);
        if (!tmp) return -1;
        *buf = tmp;
        *cap = nc;
    }
    if (alen) memcpy(*buf + *len, a, (size_t)alen);
    if (blen) memcpy(*buf + *len + alen, b, (size_t)blen);
    *len = need;
    return 0;
}

/* Holds data back on conn until its AUTH has succeeded. */
int acl_defer_append(PoolConn *conn, const char *data, int len) {
    return buf_append2(&conn->acl_defer, &conn->acl_defer_len, &conn->acl_defer_cap, data, len, NULL, 0);
}

/* Queues data behind whatever of conn's wbuf is still unsent. */
static int acl_wbuf_append(Worker *w, PoolConn *conn, const char *a, int alen, const char *b, int blen) {
    if (conn->wbuf_off > 0) {
        int remaining = conn->wbuf_len - conn->wbuf_off;
        if (remaining > 0) memmove(conn->wbuf, conn->wbuf + conn->wbuf_off, (size_t)remaining);
        conn->wbuf_len = remaining > 0 ? remaining : 0;
        conn->wbuf_off = 0;
    }
    if (buf_append2(&conn->wbuf, &conn->wbuf_len, &conn->wbuf_cap, a, alen, b, blen) < 0) return -1;
    fd_watch(w, conn->fd, EL_WRITABLE);
    return 0;
}

/* ── fan-out sub-requests on the client's own connections ──────────────
 * A fan-out splits by slot, so one node can get several subs at once, all
 * on the client's single connection to it: they are pipelined, and
 * conn->acl_q says whose each reply is, oldest first. sub->conn stays NULL:
 * the connection belongs to the client (acl_conns[] / acl_replica_conns[]),
 * not to the sub, so close_client()'s fan-out cleanup leaves it alone and
 * acl_teardown_all() destroys it once. */

/* Sends buf as sub's request on the client's own connection to sub's node
 * (a replica's when sub->replica), opening and logging it in first if
 * needed, preceded by an ASKING when asking is set. -1 if it couldn't be
 * sent: no connection free (an ACL client's connection is its own, one per
 * node, so nothing is queued for it), or out of memory. */
int acl_send_sub(Worker *w, FanoutSub *sub, const char *buf, int len, int asking) {
    static const char ASKING[] = "*1\r\n$6\r\nASKING\r\n";
    ClientConn *cl = sub->ctx->client;
    ConnPool *pool;
    if (sub->replica) {
        if (sub->node_idx < 0 || sub->node_idx >= w->topo.replica_count || !w->replica_pool_gen[sub->node_idx])
            return -1;
        pool = &w->replica_acl_pools[sub->node_idx];
    } else {
        if (sub->node_idx < 0 || sub->node_idx >= w->topo.node_count) return -1;
        DbGroup *grp = db_group_get(w, cl->db);
        if (!grp) return -1;
        pool = &grp->node_pools[sub->node_idx].pools[POOL_ACL];
    }

    PoolConn *conn = *acl_conn_slot(cl, pool);
    /* Its node was replaced while it sat idle (see worker_sync_topology()):
     * log in to the new one instead. Not while anything is still owed on
     * it, nor from under acl_fanout_readable(). */
    if (conn && conn->discard_on_release && !conn->acl_reading && !conn->acl_authenticating && conn->acl_q_len == 0) {
        acl_conn_drop(w, acl_conn_slot(cl, pool));
        conn = NULL;
    }
    if (!conn && acl_conn_open(w, cl, pool, &conn) < 0) return -1;

    if (conn->acl_q_len == conn->acl_q_cap) {
        int nc = conn->acl_q_cap ? conn->acl_q_cap * 2 : 8;
        AclQEntry *q = zmalloc((size_t)nc * sizeof(*q));
        if (!q) return -1;
        for (int i = 0; i < conn->acl_q_len; i++) q[i] = conn->acl_q[(conn->acl_q_head + i) % conn->acl_q_cap];
        zfree(conn->acl_q);
        conn->acl_q = q;
        conn->acl_q_head = 0;
        conn->acl_q_cap = nc;
    }

    int ask_len = asking ? (int)sizeof(ASKING) - 1 : 0;
    /* Never behind an AUTH that hasn't answered yet: if it failed, the
     * backend would run the command as the default user. */
    int rc = conn->acl_authenticating
                 ? buf_append2(&conn->acl_defer, &conn->acl_defer_len, &conn->acl_defer_cap, ASKING, ask_len, buf, len)
                 : acl_wbuf_append(w, conn, ASKING, ask_len, buf, len);
    if (rc < 0) return -1;

    conn->acl_q[(conn->acl_q_head + conn->acl_q_len) % conn->acl_q_cap] = (AclQEntry){.sub = sub, .asking = asking};
    conn->acl_q_len++;
    sub->conn = NULL;
    return 0;
}

/* conn, one of a client's own connections with fan-out subs queued on it,
 * is lost (EOF, error, its AUTH refused, node gone): destroys it and fails
 * every sub still owed a reply on it. */
void acl_fanout_conn_fail(Worker *w, PoolConn *conn, const char *why) {
    ClientConn *cl = conn->waiting_client;
    {
        const ClusterNode *nd = pool_node(w, conn->pool);
        LOG_WARN(LC_PROXY,
                 "[worker %d] client=%s: user %.*s's connection to %s:%d failed (%s), failing %d sub-request(s)",
                 w->thread_id, cl ? cl->addr : "?", cl ? cl->acl_userlen : 1, cl ? cl->acl_user : "?", nd->ip, nd->port,
                 why, conn->acl_q_len);
    }
    AclQEntry *q = conn->acl_q;
    int head = conn->acl_q_head, n = conn->acl_q_len, cap = conn->acl_q_cap;
    conn->acl_q = NULL;
    conn->acl_q_head = conn->acl_q_len = conn->acl_q_cap = 0;
    conn->acl_reading = 0;
    if (cl && *acl_conn_slot(cl, conn->pool) == conn) *acl_conn_slot(cl, conn->pool) = NULL;
    conn->waiting_client = NULL;
    conn->acl_authenticating = 0;
    pool_destroy_conn(w, conn);
    int cfd = cl ? cl->fd : -1;
    for (int i = 0; i < n; i++) {
        /* The last one aggregates and replies; the client may close then. */
        if (!cl || w->client_map[cfd] != cl) break;
        fanout_sub_complete(w, q[(head + i) % cap].sub, NULL, 0, 0);
    }
    zfree(q);
}

/* Top-level AUTH command: client->pbuf/pbuf_len holds the fully-buffered
 * "AUTH [user] pass" command. */
void handle_auth_cmd(Worker *w, ClientConn *client) {
    const char *args[8];
    int arglens[8];
    int nargs = resp_extract_all_args(client->pbuf, client->pbuf_len, args, arglens, 8);

    const char *user, *pass;
    int userlen, passlen;
    if (nargs == 1) {
        user = "default";
        userlen = 7;
        pass = args[0];
        passlen = arglens[0];
    } else if (nargs == 2) {
        user = args[0];
        userlen = arglens[0];
        pass = args[1];
        passlen = arglens[1];
    } else {
        acl_soft_fail(w, client, "wrong number of arguments for 'auth' command");
        return;
    }

    if (userlen < 0 || passlen < 0 || userlen >= (int)sizeof(client->acl_user) ||
        passlen >= (int)sizeof(client->acl_pass)) {
        acl_soft_fail(w, client, "invalid username/password length");
        return;
    }

    int is_default = (userlen == 7 && strncasecmp(user, "default", 7) == 0);

    if (is_default) {
        if (client->acl_authenticated) acl_teardown_all(w, client);
        client->acl_authenticated = 0;
        client->acl_userlen = 0;
        client->acl_passlen = 0;
        acl_reply_ok(w, client);
        return;
    }

    if (client->in_subscribe) {
        acl_soft_fail(w, client, "can't AUTH while subscribed to channels");
        return;
    }

    if (client->acl_authenticated) acl_teardown_all(w, client);

    int ni = topo_first_primary(w);

    DbGroup *grp = db_group_get(w, client->db);
    if (!grp) {
        client_send_error(w, client, "db group error");
        close_client(w, client);
        return;
    }
    ConnPool *pool = &grp->node_pools[ni].pools[POOL_ACL];
    PoolConn *conn = pool_acquire_nb(w, pool);
    if (!conn) {
        acl_soft_fail(w, client, "ACL connection pool exhausted");
        return;
    }

    /* Not this user until the backend says so: a login that fails on the
     * way leaves the default identity, not a user nobody logged in as. */
    client->acl_authenticated = 0;
    /* NUL-terminated: CLIENT INFO prints acl_user with %s (fanout.c). */
    memcpy(client->acl_user, user, (size_t)userlen);
    client->acl_user[userlen] = '\0';
    client->acl_userlen = userlen;
    memcpy(client->acl_pass, pass, (size_t)passlen);
    client->acl_passlen = passlen;

    const char *aargs[2] = {client->acl_user, client->acl_pass};
    int aarglens[2] = {userlen, passlen};
    int authlen;
    char *authcmd = build_resp_cmd("AUTH", 4, aargs, aarglens, 2, &authlen);
    if (!authcmd) {
        pool_destroy_conn(w, conn);
        client_send_error(w, client, "out of memory");
        close_client(w, client);
        return;
    }
    if (conn->wbuf_cap < authlen) {
        char *tmp = zrealloc(conn->wbuf, (size_t)authlen);
        if (!tmp) {
            zfree(authcmd);
            pool_destroy_conn(w, conn);
            client_send_error(w, client, "out of memory");
            close_client(w, client);
            return;
        }
        conn->wbuf = tmp;
        conn->wbuf_cap = authlen;
    }
    memcpy(conn->wbuf, authcmd, (size_t)authlen);
    conn->wbuf_len = authlen;
    conn->wbuf_off = 0;
    zfree(authcmd);

    conn->waiting_client = client;
    conn->acl_authenticating = 1;
    conn->acl_is_login_probe = 1;
    client->acl_conns[ni] = conn;
    if (conn->fd >= 0 && conn->fd < g_config.max_connection) w->backend_map[conn->fd] = conn;

    client->pbuf_len = 0;
    client->hbuf_len = 0;
    client->using_pbuf = 0;
    client->state = CS_WAITING_RESP;
    fd_unwatch(w, client->fd, EL_READABLE);
    fd_watch(w, conn->fd, EL_WRITABLE);
}

/* Entry point for every command sent whole to one node (keyed, same-slot
 * multi-key, blocking, keyless -- see route_to_node() in client.c) once
 * client->acl_authenticated is set. Routes through (lazily establishing, if
 * needed) client->acl_conns[node_idx]. Fan-out sub-requests go through
 * acl_send_sub() instead. */
int acl_route_business_cmd(Worker *w, ClientConn *client, int node_idx) {
    if (node_idx < 0 || node_idx >= w->topo.node_count) {
        acl_soft_fail(w, client, "slot not mapped");
        return 0;
    }
    client->node_idx = node_idx;

    PoolConn *conn = client->acl_conns[node_idx];
    /* Its node was replaced while it sat idle (see worker_sync_topology()):
     * log in to the new one instead. */
    if (conn && conn->discard_on_release) {
        pool_destroy_conn(w, conn);
        conn = NULL;
    }
    if (conn) {
        conn->waiting_client = client;
        client->pending_conn = conn;
        resume_client_after_conn(w, client, conn);
        return 1;
    }

    DbGroup *grp = db_group_get(w, client->db);
    if (!grp) {
        client_send_error(w, client, "db group error");
        close_client(w, client);
        return 0;
    }
    ConnPool *pool = &grp->node_pools[node_idx].pools[POOL_ACL];
    int rc = acl_conn_open(w, client, pool, &conn);
    if (rc == -1) {
        acl_soft_fail(w, client, "ACL connection pool exhausted for this node");
        return 0;
    }
    if (rc < 0) {
        client_send_error(w, client, "out of memory");
        close_client(w, client);
        return 0;
    }

    /* client's real business command stays buffered in hbuf/pbuf untouched;
     * handle_acl_conn_readable() forwards it once this handshake succeeds. */
    client->state = CS_WAITING_RESP;
    fd_unwatch(w, client->fd, EL_READABLE);
    return 1;
}

/* ── ACL <subcommand> (top-level command, not to be confused with a
 * client's per-node authenticated business-command connection above) ──
 * CAT is answered by the proxy itself (see acl_cat.c). The other six
 * subcommands are forwarded verbatim to a single node and the reply
 * relayed as-is (same "any one node, relay reply as-is" idiom used elsewhere
 * for RANDOMKEY/INFO/COMMAND HELP/etc.), via this shared, default-identity
 * connection. HELP always uses it regardless of the client's own AUTH state
 * (its reply is proxy-substituted anyway). LIST/USERS/WHOAMI/GETUSER/DRYRUN
 * instead prefer the client's pinned, already-authenticated connection (see
 * acl_route_business_cmd() above) once it has AUTH'd as a non-default user,
 * so WHOAMI/permission-gated replies reflect that identity, not "default". */
static void acl_forward_to_one_node(Worker *w, ClientConn *client) {
    int ni = topo_first_primary(w);
    DbGroup *grp = db_group_get(w, client->db);
    if (!grp) {
        client_send_error(w, client, "db group error");
        close_client(w, client);
        return;
    }
    ConnPool *pool = &grp->node_pools[ni].pools[POOL_NORMAL];
    PoolConn *conn = pool_acquire_nb(w, pool);
    if (!conn) {
        client->node_idx = ni;
        client->state = CS_WAITING_CONN;
        fd_unwatch(w, client->fd, EL_READABLE);
        pool_enqueue_waiter(pool, client);
        return;
    }
    conn->waiting_client = client;
    client->pending_conn = conn;
    resume_client_after_conn(w, client, conn);
}

void handle_acl_cmd(Worker *w, ClientConn *client, int cmdlen) {
    (void)cmdlen;
    const char *sub;
    int sublen;
    if (!resp_get_nth_arg(client->hbuf, client->hbuf_len, 1, &sub, &sublen)) {
        client_send_error(w, client, "wrong number of arguments for 'acl' command");
        client->hbuf_len = 0;
        return;
    }
    char subcmd[32];
    int sclen = sublen < 31 ? sublen : 31;
    memcpy(subcmd, sub, (size_t)sclen);
    subcmd[sclen] = '\0';
    for (int i = 0; subcmd[i]; i++) subcmd[i] = (char)toupper((unsigned char)subcmd[i]);

    if (!strcmp(subcmd, "CAT")) {
        handle_acl_cat(w, client); /* answered locally, see acl_cat.c */
        return;
    }
    if (!strcmp(subcmd, "HELP")) {
        client->waiting_acl_help = 1;
        acl_forward_to_one_node(w, client);
        return;
    }
    if (!strcmp(subcmd, "LIST") || !strcmp(subcmd, "USERS") || !strcmp(subcmd, "WHOAMI") ||
        !strcmp(subcmd, "GETUSER") || !strcmp(subcmd, "DRYRUN")) {
        /* A client that has AUTH'd as a non-default user must see its own
         * identity/permissions reflected (WHOAMI in particular is otherwise
         * meaningless), so route through its pinned, already-authenticated
         * per-node connection instead of the shared default-identity pool. */
        if (client->acl_authenticated) {
            int ni = topo_first_primary(w);
            acl_route_business_cmd(w, client, ni);
            return;
        }
        acl_forward_to_one_node(w, client);
        return;
    }

    client_reject_error(w, client, "unknown ACL subcommand");
}

/* handle_backend_readable()'s "this reply is for an ACL HELP probe" branch:
 * relay a backend error verbatim, otherwise discard the backend's own HELP
 * text and answer with the proxy's fixed ACL HELP array instead. */
void handle_acl_help_readable(Worker *w, PoolConn *conn) {
    ClientConn *cl = conn->waiting_client;
    if (!cl) {
        fd_unwatch(w, conn->fd, EL_READABLE);
        return;
    }

    int rlen;
    for (;;) {
        if (conn->rbuf_cap - conn->rbuf_len < 4096) {
            int nc = conn->rbuf_cap ? conn->rbuf_cap * 2 : 4096;
            if (nc > MAX_RESP_SIZE) {
                client_send_error(w, cl, "response too large");
                close_client(w, cl);
                return;
            }
            char *tmp = zrealloc(conn->rbuf, (size_t)nc);
            if (!tmp) {
                client_send_error(w, cl, "out of memory");
                close_client(w, cl);
                return;
            }
            conn->rbuf = tmp;
            conn->rbuf_cap = nc;
        }
        ssize_t n = conn_read(conn->fd, conn->rbuf + conn->rbuf_len, (size_t)(conn->rbuf_cap - conn->rbuf_len));
        if (n < 0) {
            if (errno == EAGAIN) return;
            close_client(w, cl);
            return;
        }
        if (n == 0) {
            close_client(w, cl);
            return;
        }
        conn->rbuf_len += (int)n;

        rlen = resp_response_len(conn->rbuf, conn->rbuf_len);
        if (rlen < 0) {
            client_send_error(w, cl, "bad backend response");
            close_client(w, cl);
            return;
        }
        if (rlen > 0) break;
    }

    int is_error = (conn->rbuf[0] == '-');

    if (is_error) {
        if (cl->wbuf_cap < rlen) {
            char *tmp = zrealloc(cl->wbuf, (size_t)rlen);
            if (!tmp) {
                client_send_error(w, cl, "out of memory");
                close_client(w, cl);
                return;
            }
            cl->wbuf = tmp;
            cl->wbuf_cap = rlen;
        }
        memcpy(cl->wbuf, conn->rbuf, (size_t)rlen);
        cl->wbuf_len = rlen;
        cl->wbuf_off = 0;
    }

    conn->rbuf_len = 0;
    fd_unwatch(w, conn->fd, EL_READABLE);
    conn->waiting_client = NULL;
    pool_release(w, conn);
    cl->pending_conn = NULL;
    cl->waiting_acl_help = 0;

    if (is_error) {
        cl->state = CS_WRITING_RESP;
        fd_watch(w, cl->fd, EL_WRITABLE);
        return;
    }

    static const char *lines[] = {
        "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CAT [<category>]",
        "    List all commands that belong to <category>, or all command categories",
        "    when no category is specified.",
        "DRYRUN <username> <command> [<arg> ...]",
        "    Returns whether the user can execute the given command without executing the command.",
        "GETUSER <username>",
        "    Get the user's details.",
        "LIST",
        "    Show users details in config file format.",
        "USERS",
        "    List all the registered usernames.",
        "WHOAMI",
        "    Return the current connection username.",
        "HELP",
        "    Print this help.",
    };
    send_multibulk_reply(w, cl, lines, (int)(sizeof(lines) / sizeof(lines[0])));
}

/* ── Admin check for CLIENT LIST / CLIENT KILL ──
 * The proxy answers CLIENT LIST and CLIENT KILL itself, so Valkey's ACL
 * never sees them. For a client logged in as a non-default user, ask Valkey
 * instead: send the same subcommand on the user's own connection, with a
 * filter that matches no client (an id that never exists), so it lists or
 * kills nothing. A reply means the user may run it. Any error refuses it,
 * so it fails closed: -NOPERM, but also errors that say nothing about
 * permissions (e.g. CLIENT renamed away, -BUSY). Each subcommand is probed
 * on its own, since an ACL can allow one and not the other
 * (+client|list). A reply or a -NOPERM is kept per user and subcommand on
 * this worker for ADMIN_CACHE_TTL_US, so polling doesn't probe every time;
 * other errors aren't. Default-identity clients aren't checked. */
static const char ADMIN_PROBE_LIST[] = "*4\r\n$6\r\nCLIENT\r\n$4\r\nLIST\r\n$2\r\nID\r\n$19\r\n9223372036854775807\r\n";
static const char ADMIN_PROBE_KILL[] = "*4\r\n$6\r\nCLIENT\r\n$4\r\nKILL\r\n$2\r\nID\r\n$19\r\n9223372036854775807\r\n";

static AdminCheck *admin_cache_find(Worker *w, const ClientConn *client, int kind) {
    for (int i = 0; i < ADMIN_CACHE_SIZE; i++) {
        AdminCheck *e = &w->admin_cache[i];
        if (e->until_us && e->kind == kind && e->userlen == client->acl_userlen &&
            !memcmp(e->user, client->acl_user, (size_t)e->userlen))
            return e;
    }
    return NULL;
}

/* Returns 1 if the caller may answer CLIENT LIST (kind ADMIN_CHECK_LIST) or
 * CLIENT KILL (ADMIN_CHECK_KILL) now, 0 if not: the client has been
 * refused, or the probe has gone to acl_route_business_cmd() and
 * handle_client_list() / handle_client_kill() runs once it's back (see
 * admin_probe_done()). If the probe couldn't start, that has already sent
 * an error or closed the client. Either way, on 0 the caller must return
 * without touching client. */
int acl_admin_check(Worker *w, ClientConn *client, int kind) {
    if (!client->acl_authenticated) return 1;
    AdminCheck *e = admin_cache_find(w, client, kind);
    if (e && e->until_us > mono_us()) {
        if (e->allowed) return 1;
        client_reject_cmd(w, client, e->err, e->errlen);
        return 0;
    }
    const char *probe = kind == ADMIN_CHECK_KILL ? ADMIN_PROBE_KILL : ADMIN_PROBE_LIST;
    int len = (int)strlen(probe);
    if (client->pbuf_cap < len) {
        /* Left to later multi-key commands too: don't make it tiny. */
        char *tmp = zrealloc(client->pbuf, 4096);
        if (!tmp) {
            client_reject_error(w, client, "out of memory");
            return 0;
        }
        client->pbuf = tmp;
        client->pbuf_cap = 4096;
    }
    memcpy(client->pbuf, probe, (size_t)len);
    client->pbuf_len = len;
    client->using_pbuf = 1;
    client->waiting_admin_check = kind;
    acl_route_business_cmd(w, client, topo_first_primary(w));
    return 0;
}

/* handle_acl_conn_readable()'s branch for the admin check's probe reply. */
static void admin_probe_done(Worker *w, PoolConn *conn, ClientConn *cl, int rlen) {
    int allowed = conn->rbuf[0] != '-';
    int noperm = rlen >= 7 && !memcmp(conn->rbuf, "-NOPERM", 7);

    /* Other errors say nothing about permissions: don't remember them. */
    int kind = cl->waiting_admin_check;
    if ((allowed || noperm) && rlen <= (int)sizeof(w->admin_cache[0].err)) {
        AdminCheck *e = admin_cache_find(w, cl, kind);
        if (!e) {
            e = &w->admin_cache[0];
            for (int i = 1; i < ADMIN_CACHE_SIZE; i++)
                if (w->admin_cache[i].until_us < e->until_us) e = &w->admin_cache[i];
        }
        memcpy(e->user, cl->acl_user, (size_t)cl->acl_userlen);
        e->userlen = cl->acl_userlen;
        e->kind = kind;
        e->allowed = allowed;
        e->errlen = allowed ? 0 : rlen;
        if (!allowed) memcpy(e->err, conn->rbuf, (size_t)rlen);
        e->until_us = mono_us() + ADMIN_CACHE_TTL_US;
    }

    /* The client goes back to its waiting CLIENT LIST / CLIENT KILL. */
    cl->waiting_admin_check = 0;
    cl->pbuf_len = 0;
    cl->using_pbuf = 0;
    cl->pending_conn = NULL;
    conn->rbuf_len = 0;
    fd_unwatch(w, conn->fd, EL_READABLE);
    cl->state = CS_READING_HDR;
    fd_watch(w, cl->fd, EL_READABLE);
    if (!allowed)
        client_reject_cmd(w, cl, conn->rbuf, rlen);
    else if (kind == ADMIN_CHECK_KILL)
        handle_client_kill(w, cl);
    else
        handle_client_list(w, cl);
}

/* One reply for sub, from a client's own connection: followed to another
 * node if it is a -MOVED/-ASK (as fanout_sub_redirect() and mux_redirect()
 * do), else the sub's result. */
static void acl_sub_deliver(Worker *w, FanoutSub *sub, const char *r, int rlen, int resp3) {
    int slot, target;
    int kind = r[0] == '-' ? redirect_parse(w, r, rlen, &slot, &target) : REDIR_NONE;
    if (kind == REDIR_NONE) {
        fanout_sub_complete(w, sub, r, rlen, resp3);
        return;
    }
    if (kind == REDIR_MOVED) redirect_on_moved(w, slot, target);
    if (!sub->cmd || sub->replica || target < 0 || sub->redirects >= MAX_REDIRECTS) {
        redirect_log(w, kind, slot, target, sub->redirects, 1);
        fanout_sub_complete(w, sub, REDIRECT_TRYAGAIN, REDIRECT_TRYAGAIN_LEN, 0);
        return;
    }
    sub->redirects++;
    redirect_log(w, kind, slot, target, sub->redirects, 0);
    sub->node_idx = target;
    if (acl_send_sub(w, sub, sub->cmd, sub->cmd_len, kind == REDIR_ASK) < 0) fanout_sub_complete(w, sub, NULL, 0, 0);
}

/* handle_acl_conn_readable() for a connection with fan-out subs queued on
 * it (see acl_send_sub()): its AUTH's reply first if it was just opened,
 * then one reply per queued sub, in order. */
static void acl_fanout_readable(Worker *w, PoolConn *conn) {
    ClientConn *cl = conn->waiting_client;
    for (;;) {
        if (conn->rbuf_cap - conn->rbuf_len < 4096) {
            int nc = conn->rbuf_cap ? conn->rbuf_cap * 2 : 4096;
            char *tmp = nc > MAX_RESP_SIZE ? NULL : zrealloc(conn->rbuf, (size_t)nc);
            if (!tmp) {
                acl_fanout_conn_fail(w, conn, nc > MAX_RESP_SIZE ? "response too large" : "out of memory");
                return;
            }
            conn->rbuf = tmp;
            conn->rbuf_cap = nc;
        }
        ssize_t n = conn_read(conn->fd, conn->rbuf + conn->rbuf_len, (size_t)(conn->rbuf_cap - conn->rbuf_len));
        if (n < 0 && errno == EAGAIN) break;
        if (n <= 0) {
            acl_fanout_conn_fail(w, conn, n == 0 ? "backend connection closed" : "backend connection error");
            return;
        }
        conn->rbuf_len += (int)n;
    }

    /* Delivering a reply can run a lot (the last one aggregates and replies
     * to the client, a redirect sends on another connection), so the bytes
     * are taken off conn first and conn is looked up again after each one:
     * the client may have closed (taking conn with it), or conn moved
     * within its pool. acl_reading keeps acl_send_sub() from replacing it
     * meanwhile. */
    PoolConn **slot = acl_conn_slot(cl, conn->pool);
    int cfd = cl->fd;
    char *buf = conn->rbuf;
    int blen = conn->rbuf_len, bcap = conn->rbuf_cap, off = 0;
    conn->rbuf = NULL;
    conn->rbuf_len = conn->rbuf_cap = 0;
    conn->acl_reading = 1;
    while (off < blen) {
        int rlen = resp_response_len(buf + off, blen - off);
        if (rlen == 0) break;
        const char *r = buf + off;
        const char *bad = rlen < 0 ? "bad backend response" : NULL;
        if (!bad && conn->acl_authenticating) {
            off += rlen;
            conn->acl_authenticating = 0;
            if (r[0] != '+') {
                bad = "its AUTH was refused";
            } else if (conn->acl_defer_len > 0) {
                if (acl_wbuf_append(w, conn, conn->acl_defer, conn->acl_defer_len, NULL, 0) < 0) bad = "out of memory";
                conn->acl_defer_len = 0;
            }
            if (!bad) continue;
        }
        if (!bad && conn->acl_q_len == 0) bad = "unexpected reply";
        if (bad) {
            zfree(buf);
            acl_fanout_conn_fail(w, conn, bad);
            return;
        }
        off += rlen;
        AclQEntry *e = &conn->acl_q[conn->acl_q_head];
        if (e->asking) {
            /* The ASKING's own reply; a refusal shows in the next one. */
            e->asking = 0;
            continue;
        }
        FanoutSub *sub = e->sub;
        conn->acl_q_head = (conn->acl_q_head + 1) % conn->acl_q_cap;
        conn->acl_q_len--;
        acl_sub_deliver(w, sub, r, rlen, conn->resp3);
        if (w->client_map[cfd] != cl || !*slot || !(*slot)->acl_reading) {
            zfree(buf);
            return;
        }
        conn = *slot;
    }
    conn->acl_reading = 0;

    /* Keep what's left of an incomplete reply for the next read. */
    if (off < blen && off > 0) memmove(buf, buf + off, (size_t)(blen - off));
    conn->rbuf = buf;
    conn->rbuf_len = blen - off;
    conn->rbuf_cap = bcap;
    /* Idle again: it stays the client's, unwatched like any idle one. */
    if (conn->acl_q_len == 0 && !conn->acl_authenticating && conn->rbuf_len == 0) fd_unwatch(w, conn->fd, EL_READABLE);
}

/* handle_backend_readable()'s POOL_ACL special case. */
void handle_acl_conn_readable(Worker *w, PoolConn *conn) {
    ClientConn *cl = conn->waiting_client;
    if (!cl) {
        fd_unwatch(w, conn->fd, EL_READABLE);
        return;
    }
    if (conn->acl_q_len > 0) {
        acl_fanout_readable(w, conn);
        return;
    }

    /* Drain everything already buffered on this backend fd in one go
     * (edge-triggered epoll won't re-notify for a burst that already
     * arrived just because our per-call cap didn't fully consume it). */
    int rlen;
    for (;;) {
        if (conn->rbuf_cap - conn->rbuf_len < 4096) {
            int nc = conn->rbuf_cap ? conn->rbuf_cap * 2 : 4096;
            if (nc > MAX_RESP_SIZE) {
                client_send_error(w, cl, "response too large");
                close_client(w, cl);
                return;
            }
            char *tmp = zrealloc(conn->rbuf, (size_t)nc);
            if (!tmp) {
                client_send_error(w, cl, "out of memory");
                close_client(w, cl);
                return;
            }
            conn->rbuf = tmp;
            conn->rbuf_cap = nc;
        }

        ssize_t n = conn_read(conn->fd, conn->rbuf + conn->rbuf_len, (size_t)(conn->rbuf_cap - conn->rbuf_len));
        if (n < 0 && errno == EAGAIN) return;
        if (n <= 0) {
            /* The probe's connection (e.g. closed by the backend while
             * idle): fail just this command, and let the next one open a
             * new connection. */
            if (cl->waiting_admin_check)
                client_recover_after_backend_error(w, cl, conn, "backend connection closed");
            else
                close_client(w, cl);
            return;
        }
        conn->rbuf_len += (int)n;

        rlen = backend_skip_replies(conn);
        if (rlen < 0) {
            client_send_error(w, cl, "bad backend response");
            close_client(w, cl);
            return;
        }
        if (rlen > 0) break;
    }

    int ok = (conn->rbuf[0] == '+');

    if (conn->acl_authenticating && conn->acl_hello_login) {
        handle_hello_auth_reply(w, conn, cl, rlen);
        return;
    }

    if (conn->acl_authenticating) {
        int is_login_probe = conn->acl_is_login_probe;
        int node_idx = conn->pool->node_idx;
        conn->acl_authenticating = 0;
        conn->acl_is_login_probe = 0;

        if (!ok) {
            {
                /* The user name only, never the password. A failed login is
                 * the client's business; a node refusing credentials that
                 * already worked on another one is worth a warning. */
                const ClusterNode *nd = pool_node(w, conn->pool);
                if (is_login_probe)
                    LOG_DEBUG(LC_PROXY, "[worker %d] client=%s: AUTH as user %.*s refused by %s:%d", w->thread_id,
                              cl->addr, cl->acl_userlen, cl->acl_user, nd->ip, nd->port);
                else
                    LOG_WARN(LC_PROXY, "[worker %d] client=%s: user %.*s logged in, but %s:%d refused its credentials",
                             w->thread_id, cl->addr, cl->acl_userlen, cl->acl_user, nd->ip, nd->port);
            }
            /* Login probe: relay the real backend error (WRONGPASS/etc.)
             * verbatim so the client sees the authoritative reason. A lazy
             * per-node reconnect failure is NOT something the client asked
             * for (their in-flight command is e.g. GET, not AUTH), so it
             * gets a synthesized error instead of a raw AUTH rejection. */
            if (is_login_probe) {
                if (cl->wbuf_cap < rlen) {
                    char *tmp = zrealloc(cl->wbuf, (size_t)rlen);
                    if (!tmp) {
                        client_send_error(w, cl, "out of memory");
                        close_client(w, cl);
                        return;
                    }
                    cl->wbuf = tmp;
                    cl->wbuf_cap = rlen;
                }
                memcpy(cl->wbuf, conn->rbuf, (size_t)rlen);
                cl->wbuf_len = rlen;
                cl->wbuf_off = 0;
                cl->acl_authenticated = 0;
                cl->acl_userlen = 0;
                cl->acl_passlen = 0;
            }
            conn->rbuf_len = 0;
            cl->acl_conns[node_idx] = NULL;
            conn->waiting_client = NULL;
            pool_destroy_conn(w, conn);

            if (is_login_probe) {
                cl->pbuf_len = 0;
                cl->hbuf_len = 0;
                cl->using_pbuf = 0;
                cl->state = CS_WRITING_RESP;
                fd_watch(w, cl->fd, EL_WRITABLE);
            } else {
                acl_soft_fail(w, cl, "ACL authentication to backend node failed");
            }
            return;
        }

        conn->rbuf_len = 0;
        if (is_login_probe) {
            txn_identity_changed(w, cl);
            cl->acl_authenticated = 1;
            fd_unwatch(w, conn->fd, EL_READABLE);
            acl_reply_ok(w, cl);
        } else {
            cl->pending_conn = conn;
            resume_client_after_conn(w, cl, conn);
        }
        return;
    }

    if (cl->waiting_admin_check) {
        admin_probe_done(w, conn, cl, rlen);
        return;
    }

    /* Genuine business-command reply on an already-authenticated, pinned
     * connection: relay it, but -- unlike the generic handle_backend_readable
     * path -- never pool_release() it; it stays pinned to cl. */
    {
        const char *reply = conn->rbuf;
        int reply_len = rlen;
        if (reply[0] == '-' && backend_redirect(w, cl, conn, rlen, &reply, &reply_len)) return;
        int dr = deliver_backend_reply(w, cl, conn, reply, reply_len);
        if (dr == -2) return; /* already client_send_error()+close_client()'d */
        if (dr < 0) {
            client_send_error(w, cl, "bad backend response");
            close_client(w, cl);
            return;
        }
    }
    conn->rbuf_len = 0;

    fd_unwatch(w, conn->fd, EL_READABLE);
    cl->pending_conn = NULL;
    cl->state = CS_WRITING_RESP;
    fd_watch(w, cl->fd, EL_WRITABLE);
}
