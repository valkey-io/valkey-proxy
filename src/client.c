#include "proxy.h"

/* ── client helpers ─────────────────────────────────────────────────── */
/* Every out-of-memory failure of a client command ends in one of the error
 * replies below with this exact message, so it is logged here instead of at
 * each of the many allocation sites. */
static void log_if_oom(const ClientConn *client, const char *msg) {
    if (strcmp(msg, "out of memory") != 0) return;
    LOG_ERROR(LC_PROXY, "client=%s id=%llu cmd=%s: out of memory, failing the command", client->addr,
              (unsigned long long)client->id, client->cmdlog.active ? client->cmdlog.name : "?");
}

/* Stores data[0..len) at the end of obuf. -1 out of memory. */
static int client_obuf_put(ClientConn *client, const char *data, int len) {
    if (client->obuf_cap < client->obuf_len + len) {
        int nc = client->obuf_len + len + 4096;
        char *tmp = realloc(client->obuf, (size_t)nc);
        if (!tmp) return -1;
        client->obuf = tmp;
        client->obuf_cap = nc;
    }
    memcpy(client->obuf + client->obuf_len, data, (size_t)len);
    client->obuf_len += len;
    return 0;
}

int client_obuf_append(Worker *w, ClientConn *client, const char *data, int len) {
    if (client_obuf_put(client, data, len) < 0) return -1;
    fd_watch(w, client->fd, EL_WRITABLE);
    return 0;
}

void client_send_raw(Worker *w, ClientConn *client, const char *reply, int len) {
    /* Replies to earlier multiplexed commands still owed: get in line. */
    if (client_mux_busy(client)) {
        mux_queue_error(client, reply, len);
        return;
    }
    cmdlog_on_write(client, reply, len);
    /* Subscription output still unsent: go behind it, never inside one of
     * its frames. obuf is already watched for writing. */
    if (client->obuf_len > 0) {
        (void)client_obuf_put(client, reply, len);
        return;
    }
    ssize_t n = conn_write(client->fd, reply, (size_t)len);
    if (n < 0 && errno != EAGAIN) return; /* the next read or write sees it too */
    /* The socket is full: the rest goes out from obuf once it isn't. */
    if (n < 0) n = 0;
    if (n < len) (void)client_obuf_append(w, client, reply + n, len - (int)n);
}

void client_send_error(Worker *w, ClientConn *client, const char *msg) {
    log_if_oom(client, msg);
    char buf[256];
    int n = snprintf(buf, sizeof(buf), "-ERR %s\r\n", msg);
    if (n >= (int)sizeof(buf)) n = (int)sizeof(buf) - 1;
    client_send_raw(w, client, buf, n);
}

void client_send_crossslot(Worker *w, ClientConn *client) {
    const char *err = "-CROSSSLOT Keys in request don't hash to the same slot\r\n";
    client_send_raw(w, client, err, (int)strlen(err));
}

void client_reject_cmd(Worker *w, ClientConn *client, const char *reply, int len) {
    client_send_raw(w, client, reply, len);
    /* Only a command read through hbuf can still have unread bytes: one in
     * pbuf (using_pbuf) was buffered whole. */
    long long rest = client->using_pbuf ? 0 : (long long)client->total_cmd_len - client->hbuf_len;
    client->hbuf_len = 0;
    client->pbuf_len = 0;
    client->using_pbuf = 0;
    if (rest > 0) {
        client->cmd_remaining = rest;
        client->state = CS_DISCARDING_CMD;
    } else {
        client->state = CS_READING_HDR;
    }
    fd_watch(w, client->fd, EL_READABLE);
}

void client_reject_error(Worker *w, ClientConn *client, const char *msg) {
    log_if_oom(client, msg);
    char buf[256];
    int n = snprintf(buf, sizeof(buf), "-ERR %s\r\n", msg);
    if (n >= (int)sizeof(buf)) n = (int)sizeof(buf) - 1;
    client_reject_cmd(w, client, buf, n);
}

int client_buffer_cmd(Worker *w, ClientConn *client) {
    int max_payload = __atomic_load_n(&g_config.max_multikey_payload, __ATOMIC_RELAXED);
    if (client->total_cmd_len > max_payload) {
        if (client->in_transaction) client->txn_dirty = 1;
        client_reject_error(w, client, "command too large");
        return -1;
    }
    client->state = CS_BUFFERING_CMD;
    if (client->pbuf_cap < client->hbuf_len) {
        char *tmp = realloc(client->pbuf, (size_t)client->hbuf_len + 4096);
        if (!tmp) {
            close_client(w, client);
            return -1;
        }
        client->pbuf = tmp;
        client->pbuf_cap = client->hbuf_len + 4096;
    }
    memcpy(client->pbuf, client->hbuf, (size_t)client->hbuf_len);
    client->pbuf_len = client->hbuf_len;
    return resp_response_len(client->pbuf, client->pbuf_len) > 0;
}

/* ── pipelined input ────────────────────────────────────────────────── */
/* conn_read() for client input: serves bytes pushed back by client_unread()
 * first, and only touches the socket once qbuf has been drained. */
static ssize_t client_read(ClientConn *client, char *buf, size_t len) {
    if (client->qbuf_len > 0) {
        int queued = client->qbuf_len - client->qbuf_off;
        int n = (size_t)queued < len ? queued : (int)len;
        memcpy(buf, client->qbuf + client->qbuf_off, (size_t)n);
        client->qbuf_off += n;
        if (client->qbuf_off == client->qbuf_len) client->qbuf_off = client->qbuf_len = 0;
        return n;
    }
    ssize_t n = conn_read(client->fd, buf, len);
    client->read_eagain = n < 0 && errno == EAGAIN;
    /* TLS: the rest of the record just read has left the socket, so no event
     * would ever report it if the client stops reading here. Keep it in qbuf
     * (empty at this point), which is picked up again like any pipelined
     * input. */
    int rest = n > 0 ? conn_read_pending(client->fd) : 0;
    if (rest > 0) {
        if (client->qbuf_cap < rest) {
            char *tmp = realloc(client->qbuf, (size_t)rest);
            if (!tmp) {
                errno = ENOMEM;
                return -1;
            }
            client->qbuf = tmp;
            client->qbuf_cap = rest;
        }
        ssize_t r = conn_read(client->fd, client->qbuf, (size_t)rest);
        if (r < 0) return -1;
        client->qbuf_off = 0;
        client->qbuf_len = (int)r;
    }
    return n;
}

/* Push data[0..len) back in front of whatever is still queued, so the next
 * client_read() returns it first. Returns -1 on allocation failure. */
int client_unread(ClientConn *client, const char *data, int len) {
    if (len <= 0) return 0;
    if (client->qbuf_off >= len) {
        client->qbuf_off -= len;
        memcpy(client->qbuf + client->qbuf_off, data, (size_t)len);
        return 0;
    }
    int queued = client->qbuf_len - client->qbuf_off;
    if (client->qbuf_cap < queued + len) {
        char *tmp = realloc(client->qbuf, (size_t)(queued + len));
        if (!tmp) return -1;
        client->qbuf = tmp;
        client->qbuf_cap = queued + len;
    }
    memmove(client->qbuf + len, client->qbuf + client->qbuf_off, (size_t)queued);
    memcpy(client->qbuf, data, (size_t)len);
    client->qbuf_off = 0;
    client->qbuf_len = queued + len;
    return 0;
}

/* Only these states consume client input; in any other one the current
 * command (or its reply) is still in flight, and reading the next one now
 * would clobber it. Fan-out is the exception that never leaves its input
 * state (nor unwatches EL_READABLE) while its sub-requests are out, so it
 * is told apart by fanout_ctx instead; likewise a subscribed client waiting
 * on its fences (see pubsub.c). */
static int client_wants_input(ClientConn *client) {
    if (client->fanout_ctx) return 0;
    if (client->sub_fences_pending) return 0;
    /* Waiting for earlier multiplexed replies (see mux.c). */
    if (client->mux_barrier) return 0;
    if (mux_client_output_full(client)) {
        client->mux_throttled = 1;
        return 0;
    }
    return client->state == CS_READING_HDR || client->state == CS_BUFFERING_CMD || client->state == CS_STREAMING_CMD ||
           client->state == CS_DISCARDING_CMD;
}

static int client_has_buffered_input(ClientConn *client) {
    return client->qbuf_len > 0 && client_wants_input(client);
}

void client_queue_buffered_input(Worker *w, ClientConn *client) {
    if (client->input_queued) return;
    client->input_queued = 1;
    w->input_ready[w->input_ready_len++] = client;
}

static void client_unqueue_buffered_input(Worker *w, ClientConn *client) {
    if (!client->input_queued) return;
    for (int i = 0; i < w->input_ready_len; i++) {
        if (w->input_ready[i] == client) {
            w->input_ready[i] = w->input_ready[--w->input_ready_len];
            break;
        }
    }
    client->input_queued = 0;
}

/* Called once per worker loop iteration: resumes every client that went
 * back to reading while pipelined commands were still queued in its qbuf.
 * Bounded to the clients queued when the pass started, so one client's
 * long pipeline can't starve the event loop. */
void client_run_buffered_input(Worker *w) {
    for (int budget = w->input_ready_len; budget > 0 && w->input_ready_len > 0; budget--) {
        ClientConn *client = w->input_ready[--w->input_ready_len];
        client->input_queued = 0;
        if (client_has_buffered_input(client)) handle_client_readable(w, client);
    }
}

void close_client(Worker *w, ClientConn *client) {
    int fd = client->fd;
    LOG_INFO(LC_PROXY, "[worker %d] client disconnected: %s fd=%d id=%llu age=%llds", w->thread_id, client->addr, fd,
             (unsigned long long)client->id, (long long)(time(NULL) - client->connect_time));
    cmdlog_finish(&client->cmdlog, client, NULL, 0); /* closed before its reply */
    fd_unwatch(w, fd, EL_READABLE | EL_WRITABLE);
    if (fd >= 0 && fd < g_config.max_connection) w->client_map[fd] = NULL;
    if (client->state == CS_WAITING_CONN && client->waiting_pool) {
        pool_remove_waiter(client->waiting_pool, client);
        client->waiting_pool = NULL;
    }
    if (client->hello_auth_conn) {
        /* In-flight HELLO ... AUTH login probe (see hello.c); never aliased
         * by pending_conn or acl_conns[], so it's destroyed here only. */
        PoolConn *hc = client->hello_auth_conn;
        hello_auth_conn_forget(client);
        pool_destroy_conn(w, hc);
    }
    if (client->acl_authenticated && client->pending_conn) {
        /* pending_conn is transiently aliasing one of client->acl_conns[]
         * while a request is in flight on it -- let acl_teardown_all() below
         * destroy it exactly once instead of double-destroying it here. */
        client->pending_conn = NULL;
    }
    if (client->pending_conn) {
        /* Protocol state on this connection is unknown (request may be
         * half-sent, reply may be half-read) -- destroy it rather than
         * releasing it, so it can't be handed to an unrelated client. */
        pool_destroy_conn(w, client->pending_conn);
        client->pending_conn = NULL;
    }
    txn_client_free(w, client);
    if (client->fanout_ctx) {
        FanoutCtx *ctx = client->fanout_ctx;
        /* First take its subs out of the pools they wait in, so the
         * connections destroyed below can't be handed to one of them. */
        for (int i = 0; i < ctx->nsubs; i++)
            if (ctx->subs[i].wait_pool) pool_remove_sub(ctx->subs[i].wait_pool, &ctx->subs[i]);
        for (int i = 0; i < ctx->nsubs; i++) {
            FanoutSub *sub = &ctx->subs[i];
            if (sub->conn) {
                sub->conn->fanout_sub = NULL;
                pool_destroy_conn(w, sub->conn);
                sub->conn = NULL;
            }
        }
        fanout_ctx_free(ctx);
        client->fanout_ctx = NULL;
    }
    pubsub_release_all(w, client);
    client_list_forget(client);
    acl_teardown_all(w, client);
    mux_client_release(client);
    client_unqueue_buffered_input(w, client);
    atomic_fetch_sub_explicit(&w->client_count, 1, memory_order_relaxed);
    free(client->wbuf);
    free(client->obuf);
    free(client->pbuf);
    free(client->qbuf);
    conn_close(fd);
    free(client);
}

/* A backend connection just failed (write error, read error/EOF, garbled
 * reply, etc.) while `client` was waiting on it for a plain business
 * command's reply. Rather than tearing down the client's own connection
 * over what is, from the client's point of view, just one failed request
 * (killing a long-lived connection -- a benchmark tool, a persistent
 * application connection -- on every backend hiccup or failover is far
 * more disruptive than the one command failing), send it a RESP error and
 * put it back in CS_READING_HDR so it can keep sending commands on the
 * same connection; only the broken backend connection itself is destroyed.
 *
 * CS_STREAMING_CMD is the one exception: part of this command's body may
 * still be in flight from the client and hasn't been read off its socket
 * yet, so there's no safe way to resync framing here -- closing the client
 * is the only option that can't desync the next command's parsing. */
void client_recover_after_backend_error(Worker *w, ClientConn *client, PoolConn *conn, const char *msg) {
    {
        const ClusterNode *nd = pool_node(w, conn->pool);
        LOG_WARN(LC_PROXY, "[worker %d] client=%s id=%llu: backend %s:%d fd=%d failed (%s), %s", w->thread_id,
                 client->addr, (unsigned long long)client->id, nd->ip, nd->port, conn->fd, msg,
                 client->state == CS_STREAMING_CMD ? "closing the client" : "failing the command");
    }
    if (client->state == CS_STREAMING_CMD) {
        close_client(w, client);
        return;
    }
    /* A failed HELLO ... AUTH login probe just fails the whole HELLO. */
    if (conn == client->hello_auth_conn) hello_auth_conn_forget(client);
    client_send_error(w, client, msg);
    client->waiting_admin_check = 0;
    client->pending_conn = NULL;
    client->hbuf_len = 0;
    client->pbuf_len = 0;
    client->using_pbuf = 0;
    client->state = CS_READING_HDR;
    fd_watch(w, client->fd, EL_READABLE);
    pool_destroy_conn(w, conn);
}

/* Copies buf[0..len) into cl->wbuf, downgrading it from RESP3 to RESP2 wire
 * format first if cl itself is RESP2 but conn has been upgraded to RESP3
 * (see resp3_conn_needs_upgrade()/resp3_start_conn_upgrade() in hello.c) --
 * otherwise a plain byte-for-byte copy, identical to what every call site
 * used to do inline. Grows cl->wbuf as needed like those call sites did.
 *
 * Returns 0 on success (cl->wbuf now holds the reply; caller proceeds as
 * normal -- release conn, set cl->state, etc). Returns -1 if
 * resp3_downgrade() rejected buf as malformed RESP3: cl and conn are both
 * still alive, and the caller should react exactly like any other bad
 * backend response (e.g. client_recover_after_backend_error()). Returns -2
 * if an allocation failure forced this function to already call
 * client_send_error()+close_client() itself: the caller must return
 * immediately without touching cl or conn again (both may already be
 * freed) -- this mirrors what every one of these call sites already did
 * inline before this helper existed. */
int resp3_downgrade_reply(const char *buf, int len, int nil_array_depth, int pair_transform, char **out, int *out_len) {
    if (resp3_downgrade(buf, len, nil_array_depth, out, out_len) < 0) return -1;

    /* Marker-level downgrade is done; some commands additionally need a
     * pure nesting-depth fixup that no type byte can reveal (see
     * cmd_resp3_pair_transform() in cmd.c) -- both transforms verify
     * the shape first and report "not applicable" (1) rather than force
     * anything, so a malformed-input (-1) result here is treated the
     * same conservative way: just keep using the already-correct
     * marker-level output instead of failing the whole reply over it. */
    if (pair_transform != 0) {
        char *out2;
        int out2_len;
        int rc = (pair_transform == 1) ? resp3_flatten_pairs(*out, *out_len, &out2, &out2_len)
                                       : resp3_nest_pairs(*out, *out_len, &out2, &out2_len);
        if (rc == 0) {
            free(*out);
            *out = out2;
            *out_len = out2_len;
        }
    }
    return 0;
}

int deliver_backend_reply(Worker *w, ClientConn *cl, PoolConn *conn, const char *buf, int len) {
    if (cl->resp == 2 && conn->resp3) {
        char *out;
        int out_len;
        if (resp3_downgrade_reply(buf, len, cmd_resp2_nil_array_depth(cl->last_cmd),
                                  cmd_resp3_pair_transform(cl->last_cmd), &out, &out_len) < 0)
            return -1;

        if (cl->wbuf_cap < out_len) {
            char *tmp = realloc(cl->wbuf, (size_t)out_len);
            if (!tmp) {
                free(out);
                client_send_error(w, cl, "out of memory");
                close_client(w, cl);
                return -2;
            }
            cl->wbuf = tmp;
            cl->wbuf_cap = out_len;
        }
        memcpy(cl->wbuf, out, (size_t)out_len);
        cl->wbuf_len = out_len;
        cl->wbuf_off = 0;
        free(out);
        return 0;
    }
    if (cl->wbuf_cap < len) {
        char *tmp = realloc(cl->wbuf, (size_t)len);
        if (!tmp) {
            client_send_error(w, cl, "out of memory");
            close_client(w, cl);
            return -2;
        }
        cl->wbuf = tmp;
        cl->wbuf_cap = len;
    }
    memcpy(cl->wbuf, buf, (size_t)len);
    cl->wbuf_len = len;
    cl->wbuf_off = 0;
    return 0;
}

/* Sends the client's current command (hbuf, or pbuf when using_pbuf) to
 * node_idx as it is and relays the reply: on the client's own logged-in
 * connection there once it has AUTH'd as a non-default user (see acl.c),
 * else on a shared POOL_NORMAL one, waiting for one to free up if need be. */
void route_to_node(Worker *w, ClientConn *client, int node_idx) {
    client->node_idx = node_idx;
    if (client->acl_authenticated) {
        acl_route_business_cmd(w, client, node_idx);
        return;
    }
    DbGroup *grp = db_group_get(w, client->db);
    if (!grp) {
        client_send_error(w, client, "db group error");
        close_client(w, client);
        return;
    }
    ConnPool *pool = &grp->node_pools[node_idx].pools[POOL_NORMAL];
    PoolConn *conn = pool_acquire_nb(w, pool);
    if (!conn) {
        client->state = CS_WAITING_CONN;
        fd_unwatch(w, client->fd, EL_READABLE);
        pool_enqueue_waiter(pool, client);
        return;
    }
    conn->waiting_client = client;
    client->pending_conn = conn;
    resume_client_after_conn(w, client, conn);
}

/* ── resume client after getting a pool connection ──────────────────── */
void resume_client_after_conn(Worker *w, ClientConn *client, PoolConn *conn) {
    /* Before the RESP3 upgrade: a failed handshake destroys conn, and the
     * transaction must already own it to hear about that. */
    txn_on_conn(client, conn);
    if (resp3_conn_needs_upgrade(conn)) {
        if (resp3_start_conn_upgrade(w, conn) < 0) {
            /* client->pending_conn is already conn at every call site (set
             * right before calling this function) -- close_client()'s
             * existing pending_conn cleanup destroys it correctly. */
            client_send_error(w, client, "out of memory");
            close_client(w, client);
            return;
        }
        client->state = CS_WAITING_RESP;
        fd_unwatch(w, client->fd, EL_READABLE);
        return;
    }
    /* A transaction's deferred MULTI goes out (and is acknowledged) first;
     * this runs again once it has been. */
    if (txn_before_send(w, client, conn)) return;
    const ClusterNode *nd = pool_node(w, conn->pool);
    LOG_DEBUG(LC_POOL, "[worker %d] [pool:%s] acquire fd=%d node=%s:%d db=%d in-use=%d/%d client-fd=%d", w->thread_id,
              POOL_NAME[conn->pool->type], conn->fd, nd->ip, nd->port, conn->db, conn->pool->count, conn->pool->max,
              client->fd);

    char *src_buf = client->using_pbuf ? client->pbuf : client->hbuf;
    int src_len = client->using_pbuf ? client->pbuf_len : client->hbuf_len;

    /* Resending after a -ASK (see redirect.c): ASKING goes right ahead of
     * the command, and its +OK is dropped on arrival. */
    static const char ASKING[] = "*1\r\n$6\r\nASKING\r\n";
    int ask_len = client->asking_next ? (int)sizeof(ASKING) - 1 : 0;
    if (conn->wbuf_cap < ask_len + src_len) {
        char *tmp = realloc(conn->wbuf, (size_t)(ask_len + src_len));
        if (!tmp) {
            client_send_error(w, client, "out of memory");
            close_client(w, client);
            return;
        }
        conn->wbuf = tmp;
        conn->wbuf_cap = ask_len + src_len;
    }
    if (ask_len) {
        memcpy(conn->wbuf, ASKING, (size_t)ask_len);
        conn->skip_replies++;
        client->asking_next = 0;
    }
    memcpy(conn->wbuf + ask_len, src_buf, src_len);
    conn->wbuf_len = ask_len + src_len;
    conn->wbuf_off = 0;
    txn_record(client, src_buf, src_len);

    if (client->using_pbuf) {
        client->cmd_remaining = 0;
    } else {
        client->cmd_remaining = client->total_cmd_len - src_len;
        if (client->cmd_remaining < 0) client->cmd_remaining = 0;
    }

    client->state = (client->cmd_remaining > 0) ? CS_STREAMING_CMD : CS_WAITING_RESP;

    if (conn->fd >= 0 && conn->fd < g_config.max_connection) w->backend_map[conn->fd] = conn;
    fd_watch(w, conn->fd, EL_WRITABLE);

    if (client->state == CS_STREAMING_CMD)
        fd_watch(w, client->fd, EL_READABLE);
    else
        fd_unwatch(w, client->fd, EL_READABLE);
}

/* ── backend event handlers ─────────────────────────────────────────── */
void handle_backend_writable(Worker *w, PoolConn *conn) {
    if (conn->pool->type == POOL_SHARED) {
        mux_conn_writable(w, conn);
        return;
    }
    if (!conn->wbuf || conn->wbuf_len == 0) {
        fd_unwatch(w, conn->fd, EL_WRITABLE);
        return;
    }
    ssize_t n = conn_write(conn->fd, conn->wbuf + conn->wbuf_off, (size_t)(conn->wbuf_len - conn->wbuf_off));
    if (n < 0) {
        if (errno == EAGAIN) return;
        if (conn->acl_q_len > 0) {
            /* An ACL client's own connection with fan-out subs on it. */
            acl_fanout_conn_fail(w, conn, "backend connection error");
            return;
        }
        if (conn->fanout_sub) {
            FanoutSub *sub = conn->fanout_sub;
            FanoutCtx *ctx = sub->ctx;
            sub->error = 1;
            sub->done = 1;
            conn->fanout_sub = NULL;
            /* conn just failed to write -- destroy it, don't recycle a dead fd. */
            conn->waiting_client = NULL;
            pool_destroy_conn(w, conn);
            sub->conn = NULL;
            ctx->had_error = 1;
            ctx->ndone++;
            if (ctx->ndone == ctx->nsubs) fanout_aggregate_and_reply(w, ctx);
            return;
        }
        ClientConn *cl = conn->waiting_client;
        if (cl && conn->pool->type == POOL_SUBSCRIPTION)
            close_client(w, cl); /* the subscriptions on it are gone */
        else if (cl)
            client_recover_after_backend_error(w, cl, conn, "backend connection error");
        else
            pool_destroy_conn(w, conn);
        return;
    }
    conn->wbuf_off += (int)n;
    if (conn->wbuf_off >= conn->wbuf_len) {
        conn->wbuf_len = 0;
        conn->wbuf_off = 0;
        fd_unwatch(w, conn->fd, EL_WRITABLE);

        if (conn->fanout_sub || conn->acl_q_len > 0) {
            fd_watch(w, conn->fd, EL_READABLE);
            return;
        }

        if (conn->pool->type == POOL_SUBSCRIPTION) {
            fd_watch(w, conn->fd, EL_READABLE);
            ClientConn *cl2 = conn->waiting_client;
            if (cl2) fd_watch(w, cl2->fd, EL_READABLE);
            return;
        }

        ClientConn *cl = conn->waiting_client;
        if (!cl) return;

        if (cl->state == CS_STREAMING_CMD && cl->cmd_remaining > 0) {
            fd_watch(w, cl->fd, EL_READABLE);
        } else {
            cl->state = CS_WAITING_RESP;
            fd_watch(w, conn->fd, EL_READABLE);
        }
    }
}

void handle_backend_readable(Worker *w, PoolConn *conn) {
    /* Shared connections run their own HELLO 3 handshake in line with the
     * requests (see mux.c), so this goes before the resp3_handshake check. */
    if (conn->pool->type == POOL_SHARED) {
        mux_conn_readable(w, conn);
        return;
    }
    /* Checked first, regardless of pool type or conn->fanout_sub: a RESP3
     * handshake (lazy per-connection upgrade or the one-time global probe --
     * see hello.c) can be in flight on any kind of connection, including one
     * that already has conn->fanout_sub set (fan-out sub-dispatch defers its
     * real command and starts the upgrade without ever clearing fanout_sub --
     * see resp3_conn_needs_upgrade()'s callers in fanout.c). Putting this
     * check first means those calls don't need any "assign fanout_sub late"
     * trick: the handshake's own reply is always intercepted here before it
     * could ever reach handle_fanout_sub_readable(). */
    if (conn->resp3_handshake) {
        handle_resp3_handshake_readable(w, conn);
        return;
    }
    if (conn->fanout_sub) {
        handle_fanout_sub_readable(w, conn);
        return;
    }
    /* A transaction request in flight on its pinned connection (anything
     * else on it -- an ACL user's ordinary command, or EOF on an idle pinned
     * connection -- takes the usual paths below). */
    if (conn->txn_client && conn->txn_client->txn_op != TXN_OP_NONE && !conn->acl_authenticating) {
        txn_conn_readable(w, conn);
        return;
    }
    if (conn->pool->type == POOL_SUBSCRIPTION) {
        handle_sub_conn_readable(w, conn);
        return;
    }
    if (conn->pool->type == POOL_ACL) {
        handle_acl_conn_readable(w, conn);
        return;
    }
    ClientConn *cl = conn->waiting_client;
    /* Idle CONN_AVAILABLE connection (nobody's waiting on a reply) turned
     * readable. Over TLS that may be just a session ticket (see
     * backend_idle_readable_ok()); otherwise it got EOF/error from the
     * backend -- destroy it instead of merely unwatching: leaving it in
     * p->conns[] still marked CONN_AVAILABLE would make the next
     * pool_acquire_nb() hand out a connection that's already dead. */
    if (!cl) {
        if (!backend_idle_readable_ok(conn->fd)) pool_destroy_conn(w, conn);
        return;
    }
    if (cl->waiting_acl_help) {
        handle_acl_help_readable(w, conn);
        return;
    }

    /* epoll is edge-triggered (see el_epoll.c's EPOLLET), which only
     * re-notifies on *new* arrivals. A reply that lands in one network
     * burst larger than a single read() must be drained in a loop here --
     * returning after one partial read could leave the rest sitting in
     * the kernel buffer with no further event ever firing for it. */
    int rlen;
    for (;;) {
        if (conn->rbuf_cap - conn->rbuf_len < 4096) {
            int nc = conn->rbuf_cap ? conn->rbuf_cap * 2 : 4096;
            if (nc > MAX_RESP_SIZE) {
                client_recover_after_backend_error(w, cl, conn, "response too large");
                return;
            }
            char *tmp = realloc(conn->rbuf, (size_t)nc);
            if (!tmp) {
                client_recover_after_backend_error(w, cl, conn, "out of memory");
                return;
            }
            conn->rbuf = tmp;
            conn->rbuf_cap = nc;
        }

        ssize_t n = conn_read(conn->fd, conn->rbuf + conn->rbuf_len, (size_t)(conn->rbuf_cap - conn->rbuf_len));
        if (n < 0) {
            if (errno == EAGAIN) return;
            client_recover_after_backend_error(w, cl, conn, "backend connection error");
            return;
        }
        if (n == 0) {
            client_recover_after_backend_error(w, cl, conn, "backend connection closed");
            return;
        }
        conn->rbuf_len += (int)n;

        rlen = backend_skip_replies(conn);
        if (rlen < 0) {
            client_recover_after_backend_error(w, cl, conn, "bad backend response");
            return;
        }
        if (rlen > 0) break;
        /* rlen==0: incomplete, keep draining the socket */
    }

    {
        const char *reply = conn->rbuf;
        int reply_len = rlen;
        /* A -MOVED/-ASK for a keyed command, or for a blocking one whose
         * slot moved while it waited: followed here (see redirect.c). */
        if ((conn->pool->type == POOL_NORMAL || conn->pool->type == POOL_BLOCKING) && reply[0] == '-' &&
            backend_redirect(w, cl, conn, rlen, &reply, &reply_len))
            return;
        int dr = deliver_backend_reply(w, cl, conn, reply, reply_len);
        if (dr == -2) return; /* already client_send_error()+close_client()'d */
        if (dr < 0) {
            client_recover_after_backend_error(w, cl, conn, "bad backend response");
            return;
        }
    }

    conn->rbuf_len = 0;

    fd_unwatch(w, conn->fd, EL_READABLE);
    conn->waiting_client = NULL;
    pool_release(w, conn);

    cl->pending_conn = NULL;
    cl->state = CS_WRITING_RESP;
    fd_watch(w, cl->fd, EL_WRITABLE);
}

/* ── client writable: flush response buffer ─────────────────────────── */
/* Writes obuf out one batch at a time (each the whole of obuf when it
 * starts, so it ends on a frame boundary), letting a reply waiting in wbuf
 * go between batches. Returns 1 when obuf is empty or yields to wbuf, 0 if
 * the socket is full, -1 if the client was closed. */
static int client_obuf_flush(Worker *w, ClientConn *client) {
    while (client->obuf_len > 0) {
        if (client->obuf_off == 0) client->obuf_mark = client->obuf_len;
        while (client->obuf_off < client->obuf_mark) {
            const char *p = client->obuf + client->obuf_off;
            int left = client->obuf_mark - client->obuf_off;
            /* Pushed messages aren't the reply of a command logged as
             * going elsewhere. */
            if (client->cmdlog.sub_path) cmdlog_on_write(client, p, left);
            ssize_t n = conn_write(client->fd, p, (size_t)left);
            if (n < 0) {
                if (errno == EAGAIN) return 0;
                close_client(w, client);
                return -1;
            }
            client->obuf_off += (int)n;
        }
        int rest = client->obuf_len - client->obuf_mark;
        if (rest > 0) memmove(client->obuf, client->obuf + client->obuf_mark, (size_t)rest);
        client->obuf_len = rest;
        client->obuf_off = client->obuf_mark = 0;
        if (client->wbuf_off < client->wbuf_len) return 1;
    }
    return 1;
}

static void client_write_wbuf(Worker *w, ClientConn *client);

void handle_client_writable(Worker *w, ClientConn *client) {
    int fd = client->fd;
    /* Subscription output goes first: it holds nothing owed for a later
     * command than wbuf's (see pubsub_hold_before_cmd()). */
    if (client->obuf_len > 0 && !client->wbuf_started && client_obuf_flush(w, client) <= 0) return;
    /* Every one-command-at-a-time reply is written in CS_WRITING_RESP;
     * anything else is multiplexed replies, written while input continues. */
    if (client->state != CS_WRITING_RESP) {
        mux_client_flush(w, client);
    } else if (!client->wbuf || client->wbuf_len == 0) {
        if (client->obuf_len == 0) fd_unwatch(w, client->fd, EL_WRITABLE);
        fd_watch(w, client->fd, EL_READABLE);
        client->state = CS_READING_HDR;
    } else {
        client_write_wbuf(w, client);
    }
    /* What's left of obuf after a batch yielded to wbuf: re-arming makes
     * edge-triggered epoll report the socket writable again. */
    if (w->client_map[fd] == client && client->obuf_len > 0) fd_watch(w, fd, EL_WRITABLE);
}

static void client_write_wbuf(Worker *w, ClientConn *client) {
    cmdlog_on_write(client, client->wbuf + client->wbuf_off, client->wbuf_len - client->wbuf_off);
    ssize_t n = conn_write(client->fd, client->wbuf + client->wbuf_off, (size_t)(client->wbuf_len - client->wbuf_off));
    if (n < 0 && errno != EAGAIN) {
        close_client(w, client);
        return;
    }
    client->wbuf_started = 1;
    if (n < 0) return;
    client->wbuf_off += (int)n;
    if (client->wbuf_off >= client->wbuf_len) {
        /* QUIT's +OK, written out after everything owed before it. */
        if (client->close_after_reply) {
            close_client(w, client);
            return;
        }
        client->wbuf_len = 0;
        client->wbuf_off = 0;
        client->wbuf_started = 0;
        if (client->obuf_len == 0) fd_unwatch(w, client->fd, EL_WRITABLE);
        fd_watch(w, client->fd, EL_READABLE);
        client->state = CS_READING_HDR;
        client->hbuf_len = 0;
        client->using_pbuf = 0;
        client->pbuf_len = 0;
    }
}

/* QUIT: answers +OK and closes this client's connection once the reply is
 * written out. Only the client side closes: the backend connections it was
 * using go back to their pools or are torn down by close_client() as on any
 * disconnect. Run as soon as it's read, like Valkey: never queued inside
 * MULTI, and allowed to a RESP2 subscriber. Anything pipelined after it is
 * never read. Every reply owed for earlier commands is written first: the
 * multiplexed ones by the mux barrier (QUIT never multiplexes), those still
 * owed on a subscription connection by holding QUIT back until they're in
 * obuf, and obuf itself goes out before wbuf (handle_client_writable()). */
static void client_quit(Worker *w, ClientConn *client, int argc, int total_cmd_len) {
    static const char OK[] = "+OK\r\n";
    if (client->sub_inflight && pubsub_hold_before_cmd(w, client)) return;
    client->total_cmd_len = total_cmd_len;
    cmdlog_begin(w, client, "QUIT", CMD_CLASS_NO_SLOT, POOL_NORMAL, argc);
    client->last_interaction = time(NULL);
    record_last_cmd(client, "QUIT", "", 0);
    if (client->wbuf_cap < (int)sizeof(OK) - 1) {
        char *tmp = realloc(client->wbuf, sizeof(OK));
        if (!tmp) {
            close_client(w, client);
            return;
        }
        client->wbuf = tmp;
        client->wbuf_cap = (int)sizeof(OK);
    }
    memcpy(client->wbuf, OK, sizeof(OK) - 1);
    client->wbuf_len = (int)sizeof(OK) - 1;
    client->wbuf_off = 0;
    client->hbuf_len = 0;
    client->pbuf_len = 0;
    client->using_pbuf = 0;
    client->close_after_reply = 1;
    client->state = CS_WRITING_RESP;
    fd_unwatch(w, client->fd, EL_READABLE);
    fd_watch(w, client->fd, EL_WRITABLE);
}

/* ── inline protocol ────────────────────────────────────────────────── */
/* Any command may be sent inline (telnet-style): the line is rewritten to
 * RESP and takes the same path as any other command. A line is at most
 * HDR_BUF_SIZE bytes, and every argument takes at least one byte plus a
 * separator, so this many arguments always fit. */
#define INLINE_MAX_ARGS (HDR_BUF_SIZE / 2 + 1)

/* Split an inline command line in place following valkey's sdssplitargs()
 * rules: whitespace-separated, "..." with \n \r \t \b \a \xHH escapes, and
 * '...' with \' escapes. Stores up to max arguments in argv/argl and returns
 * the total argument count, or -1 on unbalanced quotes. */
static int inline_split_args(char *line, int len, const char **argv, int *argl, int max) {
    int argc = 0, r = 0;
    for (;;) {
        while (r < len && isspace((unsigned char)line[r])) r++;
        if (r >= len) return argc;
        int start = r, wpos = r, inq = 0, insq = 0, done = 0;
        while (!done) {
            if (inq) {
                if (r >= len) return -1;
                if (line[r] == '\\' && r + 3 < len && line[r + 1] == 'x' && isxdigit((unsigned char)line[r + 2]) &&
                    isxdigit((unsigned char)line[r + 3])) {
                    char hex[3] = {line[r + 2], line[r + 3], '\0'};
                    line[wpos++] = (char)strtol(hex, NULL, 16);
                    r += 4;
                } else if (line[r] == '\\' && r + 1 < len) {
                    char c = line[r + 1];
                    line[wpos++] = c == 'n'   ? '\n'
                                   : c == 'r' ? '\r'
                                   : c == 't' ? '\t'
                                   : c == 'b' ? '\b'
                                   : c == 'a' ? '\a'
                                              : c;
                    r += 2;
                } else if (line[r] == '"') {
                    /* closing quote must be followed by a space or nothing */
                    if (r + 1 < len && !isspace((unsigned char)line[r + 1])) return -1;
                    done = 1;
                    r++;
                } else {
                    line[wpos++] = line[r++];
                }
            } else if (insq) {
                if (r >= len) return -1;
                if (line[r] == '\\' && r + 1 < len && line[r + 1] == '\'') {
                    line[wpos++] = '\'';
                    r += 2;
                } else if (line[r] == '\'') {
                    if (r + 1 < len && !isspace((unsigned char)line[r + 1])) return -1;
                    done = 1;
                    r++;
                } else {
                    line[wpos++] = line[r++];
                }
            } else if (r >= len || isspace((unsigned char)line[r])) {
                done = 1;
            } else if (line[r] == '"') {
                inq = 1;
                r++;
            } else if (line[r] == '\'') {
                insq = 1;
                r++;
            } else {
                line[wpos++] = line[r++];
            }
        }
        if (argc < max) {
            argv[argc] = line + start;
            argl[argc] = wpos - start;
        }
        argc++;
    }
}

/* hbuf starts with an inline command (anything but '*'). Once its whole
 * line has arrived, rewrite hbuf to the equivalent RESP command so the
 * normal RESP path can take over; bytes after the line go back to qbuf.
 * Returns 1 if hbuf now holds a RESP command, 0 if there is nothing to
 * dispatch yet (line incomplete, empty, or rejected with an error reply),
 * -1 if the client was closed. */
static int client_inline_to_resp(Worker *w, ClientConn *client) {
    char *nl = memchr(client->hbuf, '\n', (size_t)client->hbuf_len);
    if (!nl) return 0;
    int linelen = (int)(nl - client->hbuf);
    if (client_unread(client, nl + 1, client->hbuf_len - linelen - 1) < 0) {
        client_send_error(w, client, "out of memory");
        close_client(w, client);
        return -1;
    }
    client->hbuf_len = 0;
    if (linelen > 0 && client->hbuf[linelen - 1] == '\r') linelen--;

    static __thread const char *argv[INLINE_MAX_ARGS];
    static __thread int argl[INLINE_MAX_ARGS];
    int argc = inline_split_args(client->hbuf, linelen, argv, argl, INLINE_MAX_ARGS);
    if (argc < 0) {
        client_send_error(w, client, "Protocol error: unbalanced quotes in request");
        close_client(w, client);
        return -1;
    }
    if (argc == 0) return 0; /* empty line: ignored, like valkey does */

    /* The name is passed through as typed: an unsupported one is turned
     * away by cmd_is_supported() like any RESP command. */
    int resp_len;
    char *resp = build_resp_cmd(argv[0], argl[0], argv + 1, argl + 1, argc - 1, &resp_len);
    if (!resp || resp_len > HDR_BUF_SIZE) {
        free(resp);
        client_send_error(w, client, resp ? "command header too large" : "out of memory");
        close_client(w, client);
        return -1;
    }
    memcpy(client->hbuf, resp, (size_t)resp_len);
    client->hbuf_len = resp_len;
    free(resp);
    return 1;
}

/* hbuf may hold more than the command just parsed (a pipelining client
 * writes several at once): keep exactly this command in hbuf and push the
 * rest back to qbuf for the next round. Returns -1 if the client was
 * closed. */
static int client_trim_hbuf(Worker *w, ClientConn *client, int total_cmd_len) {
    if (client->hbuf_len <= total_cmd_len) return 0;
    if (client_unread(client, client->hbuf + total_cmd_len, client->hbuf_len - total_cmd_len) < 0) {
        client_send_error(w, client, "out of memory");
        close_client(w, client);
        return -1;
    }
    client->hbuf_len = total_cmd_len;
    return 0;
}

/* ── client readable: parse and dispatch ────────────────────────────── */
static void client_process_input(Worker *w, ClientConn *client);

#ifdef USE_TLS
/* An event on a client whose handshake isn't done yet. Nothing else touches
 * its socket until it is. */
void client_tls_handshake(Worker *w, ClientConn *client) {
    char err[256];
    int events = 0;
    int rc = client_tls_accept(client->fd, &events, err, sizeof(err));
    if (rc < 0) {
        LOG_WARN(LC_PROXY, "[worker %d] TLS handshake with client %s fd=%d id=%llu failed: %s", w->thread_id,
                 client->addr, client->fd, (unsigned long long)client->id, err);
        close_client(w, client);
        return;
    }
    if (events & EL_WRITABLE)
        fd_watch(w, client->fd, EL_WRITABLE);
    else if (w->fd_mask[client->fd] & EL_WRITABLE)
        fd_unwatch(w, client->fd, EL_WRITABLE);
    if (rc == 0) return;
    client->tls_handshaking = 0;
    LOG_DEBUG(LC_PROXY, "[worker %d] TLS handshake with client %s fd=%d done", w->thread_id, client->addr, client->fd);
    /* Its first command may have come along with the end of the handshake:
     * the edge for it has already been used up. */
    handle_client_readable(w, client);
}
#endif

void handle_client_readable(Worker *w, ClientConn *client) {
    int fd = client->fd;
    /* Commands that complete synchronously (local replies, errors) leave the
     * client reading again right away -- keep going while the next pipelined
     * command is already buffered. Each round consumes queued input, so this
     * always terminates. */
    do {
        client_process_input(w, client);
        if (w->client_map[fd] != client) return; /* closed */
        /* A multiplexed command leaves the client reading right away too,
         * and the socket may not have been drained yet: edge-triggered epoll
         * won't report what's left, so keep reading until EAGAIN. */
    } while (client_has_buffered_input(client) || (!client->read_eagain && client_wants_input(client)));
}

/* Keyless commands collected whole in pbuf before being handled: a script,
 * a library or COMMAND GETKEYS's arguments can be bigger than hbuf. */
static const char *NOSLOT_BUFFERED_CMDS[] = {"COMMAND", "FUNCTION", "SCRIPT", NULL};

/* Keyless commands only ever sent on to one node as they are, by
 * route_to_node(), which streams whatever hasn't arrived yet. */
static const char *NOSLOT_STREAMED_CMDS[] = {"FT.AGGREGATE", "FT.CREATE", "FT.CURSOR", "FT.DROPINDEX",
                                             "FT.HYBRID",    "FT.SEARCH", NULL};

/* 1 if this keyless command is handled straight from hbuf, so all of it has
 * to be there first. That is the default: a new keyless command is safe
 * unless it is listed above. PUBSUB collects itself in pbuf, and inside
 * MULTI src/txn.c does its own buffering. */
static int noslot_needs_whole(const ClientConn *client, const char *cmd) {
    return !client->in_transaction && strcmp(cmd, "PUBSUB") != 0 && !cmd_in_list(cmd, NOSLOT_BUFFERED_CMDS) &&
           !cmd_in_list(cmd, NOSLOT_STREAMED_CMDS);
}

static void client_process_input(Worker *w, ClientConn *client) {
    /* E.g. a readable event racing a reply still being written: leave the
     * bytes in the socket -- going back to reading always re-arms EL_READABLE
     * via fd_watch(), which reports them again. */
    if (!client_wants_input(client)) return;

    /* ── CS_DISCARDING_CMD: skip the rest of a rejected command ── */
    if (client->state == CS_DISCARDING_CMD) {
        char scratch[16384];
        while (client->cmd_remaining > 0) {
            ssize_t n = client_read(client, scratch, sizeof(scratch));
            if (n < 0) {
                if (errno == EAGAIN) return;
                close_client(w, client);
                return;
            }
            if (n == 0) {
                close_client(w, client);
                return;
            }
            /* Bytes past this command belong to the next pipelined one. */
            if (n > client->cmd_remaining) {
                if (client_unread(client, scratch + client->cmd_remaining, (int)(n - client->cmd_remaining)) < 0) {
                    close_client(w, client);
                    return;
                }
                n = (ssize_t)client->cmd_remaining;
            }
            client->cmd_remaining -= n;
        }
        client->state = CS_READING_HDR;
        fd_watch(w, client->fd, EL_READABLE);
        return;
    }

    /* ── CS_STREAMING_CMD: forward cmd body bytes to backend ── */
    if (client->state == CS_STREAMING_CMD) {
        if (!client->pending_conn) {
            close_client(w, client);
            return;
        }
        PoolConn *conn = client->pending_conn;

        /* Drain everything already buffered for this client fd in one go
         * (edge-triggered epoll won't re-notify for a burst that already
         * arrived just because our per-call cap didn't fully consume it). */
        while (client->cmd_remaining > 0) {
            int want = (int)(client->cmd_remaining < 65536 ? client->cmd_remaining : 65536);
            if (conn->wbuf_cap < conn->wbuf_len + want) {
                int nc = conn->wbuf_len + conn->wbuf_len / 2 + want + 4096;
                char *tmp = realloc(conn->wbuf, (size_t)nc);
                if (!tmp) {
                    close_client(w, client);
                    return;
                }
                conn->wbuf = tmp;
                conn->wbuf_cap = nc;
            }
            ssize_t n = client_read(client, conn->wbuf + conn->wbuf_len, (size_t)want);
            if (n < 0) {
                if (errno == EAGAIN) {
                    fd_watch(w, conn->fd, EL_WRITABLE);
                    return;
                }
                close_client(w, client);
                return;
            }
            if (n == 0) {
                close_client(w, client);
                return;
            }
            txn_record(client, conn->wbuf + conn->wbuf_len, (int)n);
            conn->wbuf_len += (int)n;
            client->cmd_remaining -= n;
        }

        fd_watch(w, conn->fd, EL_WRITABLE);
        client->state = CS_WAITING_RESP;
        fd_unwatch(w, client->fd, EL_READABLE);
        return;
    }

    /* ── CS_BUFFERING_CMD: accumulate multi-key command ── */
    if (client->state == CS_BUFFERING_CMD) {
        int max_payload = __atomic_load_n(&g_config.max_multikey_payload, __ATOMIC_RELAXED);
        if (client->total_cmd_len > max_payload) {
            /* pbuf may hold bytes read after the initial hbuf prefix. */
            client->hbuf_len = client->pbuf_len;
            if (client->in_transaction) client->txn_dirty = 1;
            client_reject_error(w, client, "command too large");
            return;
        }
        /* Drain everything already buffered for this client fd in one go
         * (edge-triggered epoll won't re-notify for a burst that already
         * arrived just because our per-call cap didn't fully consume it). */
        int rlen;
        for (;;) {
            if (client->pbuf_cap - client->pbuf_len < 4096 && client->pbuf_cap < max_payload) {
                long long grown = client->pbuf_cap ? (long long)client->pbuf_cap * 2 : 4096;
                int nc = grown > max_payload ? max_payload : (int)grown;
                char *tmp = realloc(client->pbuf, (size_t)nc);
                if (!tmp) {
                    close_client(w, client);
                    return;
                }
                client->pbuf = tmp;
                client->pbuf_cap = nc;
            }
            if (client->pbuf_len >= client->pbuf_cap) {
                client_send_error(w, client, "protocol error");
                close_client(w, client);
                return;
            }
            ssize_t n =
                client_read(client, client->pbuf + client->pbuf_len, (size_t)(client->pbuf_cap - client->pbuf_len));
            if (n < 0) {
                if (errno == EAGAIN) return;
                close_client(w, client);
                return;
            }
            if (n == 0) {
                close_client(w, client);
                return;
            }
            client->pbuf_len += (int)n;

            rlen = resp_response_len(client->pbuf, client->pbuf_len);
            if (rlen != 0) break;
            /* rlen==0: incomplete, keep draining the socket */
        }

        if (rlen > 0) {
            /* Bytes past this command belong to the next pipelined one. */
            if (client->pbuf_len > rlen) {
                if (client_unread(client, client->pbuf + rlen, client->pbuf_len - rlen) < 0) {
                    client_send_error(w, client, "out of memory");
                    close_client(w, client);
                    return;
                }
                client->pbuf_len = rlen;
            }
            char cmd2[64] = "";
            const char *key2 = "";
            int cl2 = 0, kl2 = 0, ac2 = 0, tc2 = 0;
            resp_parse_header(client->pbuf, client->pbuf_len, cmd2, &cl2, &key2, &kl2, &ac2, &tc2);
            str_toupper(cmd2);
            PoolType pt2 = cmd_get_pool_type(cmd2);
            if (client->in_transaction || pt2 == POOL_TRANSACTION)
                txn_buffered_complete(w, client, cmd2);
            else if (pt2 == POOL_BLOCKING)
                handle_blocking_complete(w, client, cmd2);
            else if (pt2 == POOL_ACL)
                handle_auth_cmd(w, client);
            else if (!strcmp(cmd2, "PUBSUB"))
                handle_pubsub_inspect_cmd(w, client);
            else if (cmd_in_list(cmd2, NOSLOT_BUFFERED_CMDS))
                handle_noslot_cmd(w, client, cmd2, client->pbuf_len);
            else
                handle_multikey_complete(w, client, cmd2);
        }
        return;
    }

    /* ── CS_READING_HDR: read and parse command header ── */
    /* Drain everything already buffered for this client fd in one go
     * (edge-triggered epoll won't re-notify for a burst that already
     * arrived just because our per-call cap didn't fully consume it). */
    char cmd[64] = "";
    const char *key = "";
    int cmdlen = 0, keylen = 0, argc = 0, total_cmd_len = 0;
    int consumed;
    for (;;) {
        int avail = HDR_BUF_SIZE - client->hbuf_len;
        if (avail <= 0) {
            client_send_error(w, client, "command header too large");
            close_client(w, client);
            return;
        }

        ssize_t n = client_read(client, client->hbuf + client->hbuf_len, (size_t)avail);
        if (n < 0) {
            if (errno == EAGAIN) return;
            close_client(w, client);
            return;
        }
        if (n == 0) {
            close_client(w, client);
            return;
        }
        client->hbuf_len += (int)n;

        if (client->hbuf[0] != '*') {
            int r = client_inline_to_resp(w, client);
            if (r < 0) return;
            if (r == 0) continue; /* need the rest of the line, or nothing to run */
        }
        consumed =
            resp_parse_header(client->hbuf, client->hbuf_len, cmd, &cmdlen, &key, &keylen, &argc, &total_cmd_len);
        if (consumed != 0) break;
        /* consumed==0: header incomplete, keep draining the socket */
    }
    if (consumed < 0) {
        client_send_error(w, client, "protocol error");
        close_client(w, client);
        return;
    }
    if (client_trim_hbuf(w, client, total_cmd_len) < 0) return;

    str_toupper(cmd);
    txn_reconcile(w, client);

    /* Must come before route_command(), which has side effects: a command
     * held back by the barrier is parsed again from scratch later. */
    int mux_ok = client_can_mux(client, cmd, total_cmd_len);
    if (!mux_ok && client_mux_busy(client)) {
        /* Not multiplexable while earlier multiplexed replies are still
         * owed: put it back and wait for those to be written out, then run
         * it the one-at-a-time way below as if it were alone. */
        if (client_unread(client, client->hbuf, client->hbuf_len) < 0) {
            close_client(w, client);
            return;
        }
        client->hbuf_len = 0;
        client->mux_barrier = 1;
        return;
    }
    client->mux_cmd = mux_ok;

    if (!strcmp(cmd, "QUIT")) {
        client_quit(w, client, argc, total_cmd_len);
        return;
    }

    PoolType pt = route_command(client, cmd);
    /* A RESP3 subscriber's command taking the usual route: the replies it
     * still owes on its subscription connection come first. */
    if (pt != POOL_SUBSCRIPTION && client->sub_inflight && pubsub_hold_before_cmd(w, client)) return;
    CmdClass cls = classify_command(cmd, pt);
    client->total_cmd_len = total_cmd_len;
    client->redirects = 0;
    client->asking_next = 0;
    cmdlog_begin(w, client, cmd, cls, pt, argc);

    if (!cmd_is_supported(cmd)) {
        /* Inside MULTI this fails the transaction, as on Valkey. */
        if (client->in_transaction) client->txn_dirty = 1;
        client_reject_error(w, client, "unsupport command");
        return;
    }

    /* HELLO's AUTH/SETNAME clauses end the command, and resp_parse_header()
     * doesn't wait for the last argument's bytes -- read until the whole
     * (always small) command is in hbuf before dispatching it. PROXY and
     * INFO parse all their arguments from hbuf too, so they need the same,
     * and so does CLIENT (CLIENT LIST's filters), and ACL CAT (its category).
     * CONFIG GET/SET are forwarded whole from hbuf to every primary, and
     * the other keyless commands (SCAN, SLOWLOG, ...) are read or copied from
     * it by their full length too, see noslot_needs_whole(). */
    /* A multiplexed single-key command is likewise sent whole from hbuf
     * (client_can_mux() made sure it fits), and so is every command bound
     * for a subscription connection (handle_pubsub_cmd()). */
    int need_whole = !strcmp(cmd, "HELLO") || !strcmp(cmd, "PROXY") || !strcmp(cmd, "INFO") || !strcmp(cmd, "CLIENT") ||
                     !strcmp(cmd, "CLUSTER") || !strcmp(cmd, "CONFIG") ||
                     (client->mux_cmd && cls == CMD_CLASS_SINGLE_KEY) ||
                     (!strcmp(cmd, "ACL") && keylen == 3 && !strncasecmp(key, "CAT", 3)) || cls == CMD_CLASS_PUBSUB ||
                     (cls == CMD_CLASS_NO_SLOT && noslot_needs_whole(client, cmd));
    if (need_whole && client->hbuf_len < total_cmd_len) {
        /* Too big to hold: reply with an error and skip the command's
         * bytes, so the connection and anything pipelined after it survive. */
        if (total_cmd_len > HDR_BUF_SIZE) {
            client_send_error(w, client, "command too large");
            client->cmd_remaining = total_cmd_len - client->hbuf_len;
            client->hbuf_len = 0;
            client->state = CS_DISCARDING_CMD;
            client_process_input(w, client);
            return;
        }
        while (client->hbuf_len < total_cmd_len) {
            ssize_t n = client_read(client, client->hbuf + client->hbuf_len, (size_t)(HDR_BUF_SIZE - client->hbuf_len));
            if (n < 0) {
                if (errno == EAGAIN) return;
                close_client(w, client);
                return;
            }
            if (n == 0) {
                close_client(w, client);
                return;
            }
            client->hbuf_len += (int)n;
        }
        if (client_trim_hbuf(w, client, total_cmd_len) < 0) return;
    }

    /* ── CLIENT INFO bookkeeping: this is the single dispatch point shared by
     * every command class, so it's the right place to record the client's
     * last command/last-interaction time and the WATCH/SUBSCRIBE-family
     * counters that have no other tracking anywhere in the codebase. ── */
    client->last_interaction = time(NULL);
    record_last_cmd(client, cmd, key, keylen);

    /* MULTI / EXEC / DISCARD / WATCH / UNWATCH, and every command inside
     * MULTI: src/txn.c owns all of them, the multi=/watch= counters too. */
    if (pt == POOL_TRANSACTION || client->in_transaction) {
        txn_dispatch(w, client, cmd, key, keylen, argc);
        return;
    }

    /* These paths keep the entire command in pbuf; the limit is on the
     * command length, not the next allocation's doubled capacity. */
    int max_payload = __atomic_load_n(&g_config.max_multikey_payload, __ATOMIC_RELAXED);
    if (total_cmd_len > max_payload &&
        (!strcmp(cmd, "AUTH") || (cls == CMD_CLASS_NO_SLOT && !strcmp(cmd, "PUBSUB")) || cls == CMD_CLASS_MULTI_KEY ||
         (cls == CMD_CLASS_BLOCKING && strcmp(cmd, "WAIT") != 0 && strcmp(cmd, "WAITAOF") != 0))) {
        client_reject_error(w, client, "command too large");
        return;
    }

    if (!strcmp(cmd, "SUBSCRIBE") || !strcmp(cmd, "PSUBSCRIBE")) {
        int *n = !strcmp(cmd, "SUBSCRIBE") ? &client->sub_count : &client->psub_count;
        *n += argc - 1;
    } else if (!strcmp(cmd, "UNSUBSCRIBE") || !strcmp(cmd, "PUNSUBSCRIBE")) {
        int *n = !strcmp(cmd, "UNSUBSCRIBE") ? &client->sub_count : &client->psub_count;
        *n = (argc > 1 && *n > argc - 1) ? *n - (argc - 1) : 0;
    }

    if (!strcmp(cmd, "AUTH")) {
        if (client->in_subscribe) {
            client_reject_error(w, client, "can't AUTH while subscribed to channels");
            return;
        }
        /* password may be the 3rd RESP arg, which resp_parse_header() does
         * not guarantee is fully buffered yet -- fully buffer like
         * MULTI_KEY/BLOCKING commands before handling it. */
        client->state = CS_BUFFERING_CMD;
        if (client->pbuf_cap < client->hbuf_len) {
            char *tmp = realloc(client->pbuf, (size_t)client->hbuf_len + 4096);
            if (!tmp) {
                close_client(w, client);
                return;
            }
            client->pbuf = tmp;
            client->pbuf_cap = client->hbuf_len + 4096;
        }
        memcpy(client->pbuf, client->hbuf, client->hbuf_len);
        client->pbuf_len = client->hbuf_len;
        int rlen = resp_response_len(client->pbuf, client->pbuf_len);
        if (rlen > 0) handle_auth_cmd(w, client);
        return;
    }

    if (cls == CMD_CLASS_SINGLE_KEY) {
        if (!strcmp(cmd, "OBJECT")) {
            if (keylen == 4 && !strncasecmp(key, "HELP", 4)) {
                int ni = topo_first_primary(w);
                route_to_node(w, client, ni);
                return;
            }
            const char *obj_key;
            int obj_keylen;
            if (!resp_get_nth_arg(client->hbuf, client->hbuf_len, 2, &obj_key, &obj_keylen)) {
                /* Whole command already here: the key is missing, not late. */
                if (client->hbuf_len >= total_cmd_len) {
                    client_send_error(w, client, "missing key");
                    client->hbuf_len = 0;
                }
                return;
            }
            key = obj_key;
            keylen = obj_keylen;
        }

        if (!strcmp(cmd, "XGROUP") || !strcmp(cmd, "XINFO")) {
            if (keylen == 4 && !strncasecmp(key, "HELP", 4)) {
                int ni = topo_first_primary(w);
                route_to_node(w, client, ni);
                return;
            }
            const char *xg_key;
            int xg_keylen;
            if (!resp_get_nth_arg(client->hbuf, client->hbuf_len, 2, &xg_key, &xg_keylen)) {
                /* Whole command already here: the key is missing, not late. */
                if (client->hbuf_len >= total_cmd_len) {
                    client_send_error(w, client, "missing key");
                    client->hbuf_len = 0;
                }
                return;
            }
            key = xg_key;
            keylen = xg_keylen;
        }

        if (!strcmp(cmd, "MEMORY")) {
            if (keylen == 5 && !strncasecmp(key, "USAGE", 5)) {
                const char *mem_key;
                int mem_keylen;
                if (!resp_get_nth_arg(client->hbuf, client->hbuf_len, 2, &mem_key, &mem_keylen)) {
                    /* Whole command already here: the key is missing, not late. */
                    if (client->hbuf_len >= total_cmd_len) {
                        client_send_error(w, client, "missing key");
                        client->hbuf_len = 0;
                    }
                    return;
                }
                key = mem_key;
                keylen = mem_keylen;
            } else {
                client_reject_error(w, client, "unknown MEMORY subcommand");
                return;
            }
        }

        if (keylen == 0) {
            client_reject_error(w, client, "missing key");
            return;
        }
        int slot = key_slot(key, keylen);
        int node_idx = w->topo.slot_map[slot];
        if (client->acl_authenticated) {
            acl_route_business_cmd(w, client, node_idx);
            return;
        }
        if (node_idx < 0 || node_idx >= w->topo.node_count) {
            /* Transient during a live topology change (slot briefly
             * unmapped between an old primary dropping out and its
             * replacement being discovered) as well as a genuinely
             * unassigned slot -- either way this is just this one
             * command's problem, not the connection's; killing the whole
             * client here would turn an ordinary "try again in a moment"
             * into every long-lived client (e.g. a benchmark tool holding
             * one connection open) getting disconnected on every failover. */
            client_reject_error(w, client, "slot not mapped");
            return;
        }
        client->node_idx = node_idx;
        cmdlog_route(w, client, node_idx, slot);

        if (client->mux_cmd) {
            if (mux_send_cmd(w, client, node_idx, slot, client->hbuf, client->hbuf_len) < 0) return;
            mux_input_done(w, client);
            return;
        }

        DbGroup *grp = db_group_get(w, client->db);
        if (!grp) {
            client_send_error(w, client, "db group error");
            client->hbuf_len = 0;
            return;
        }
        ConnPool *pool = &grp->node_pools[node_idx].pools[POOL_NORMAL];
        PoolConn *conn = pool_acquire_nb(w, pool);

        if (!conn) {
            client->state = CS_WAITING_CONN;
            fd_unwatch(w, client->fd, EL_READABLE);
            pool_enqueue_waiter(pool, client);
            return;
        }
        conn->waiting_client = client;
        client->pending_conn = conn;
        resume_client_after_conn(w, client, conn);
    } else if (cls == CMD_CLASS_MULTI_KEY) {
        client->state = CS_BUFFERING_CMD;
        if (client->pbuf_cap < client->hbuf_len) {
            char *tmp = realloc(client->pbuf, (size_t)client->hbuf_len + 4096);
            if (!tmp) {
                close_client(w, client);
                return;
            }
            client->pbuf = tmp;
            client->pbuf_cap = client->hbuf_len + 4096;
        }
        memcpy(client->pbuf, client->hbuf, client->hbuf_len);
        client->pbuf_len = client->hbuf_len;
        int rlen = resp_response_len(client->pbuf, client->pbuf_len);
        if (rlen > 0) {
            handle_multikey_complete(w, client, cmd);
        }
    } else if (cls == CMD_CLASS_BLOCKING && strcmp(cmd, "WAIT") != 0 && strcmp(cmd, "WAITAOF") != 0) {
        client->state = CS_BUFFERING_CMD;
        if (client->pbuf_cap < client->hbuf_len) {
            char *tmp = realloc(client->pbuf, (size_t)client->hbuf_len + 4096);
            if (!tmp) {
                close_client(w, client);
                return;
            }
            client->pbuf = tmp;
            client->pbuf_cap = client->hbuf_len + 4096;
        }
        memcpy(client->pbuf, client->hbuf, client->hbuf_len);
        client->pbuf_len = client->hbuf_len;
        int rlen = resp_response_len(client->pbuf, client->pbuf_len);
        if (rlen > 0) {
            handle_blocking_complete(w, client, cmd);
        }
    } else if (cls == CMD_CLASS_NO_SLOT) {
        if (cmd_in_list(cmd, NOSLOT_BUFFERED_CMDS)) {
            if (client_buffer_cmd(w, client) > 0) handle_noslot_cmd(w, client, cmd, client->pbuf_len);
        } else if (!strcmp(cmd, "SCAN"))
            handle_scan_cmd(w, client, total_cmd_len);
        else
            handle_noslot_cmd(w, client, cmd, total_cmd_len);
    } else if (cls == CMD_CLASS_PUBSUB) {
        handle_pubsub_cmd(w, client, total_cmd_len, cmd, key, keylen);
    } else if (cls == CMD_CLASS_ACL) {
        handle_acl_cmd(w, client, total_cmd_len);
    } else {
        LOG_WARN(LC_PROXY, "[worker %d] [%s] cmd=%s pool=%s client=%s: command class not yet supported", w->thread_id,
                 CMD_CLASS_NAME[cls], cmd, POOL_NAME[pt], client->addr);
        client_reject_error(w, client, "command class not yet supported");
    }
}
