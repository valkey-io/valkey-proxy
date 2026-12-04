#include "proxy.h"

/* ── Pub/Sub ────────────────────────────────────────────────────────────
 * A subscribed client owns POOL_SUBSCRIPTION connections in sub_conns[],
 * indexed by node. Every (P)(UN)SUBSCRIBE goes to one of them -- the
 * "home" -- so that one backend connection holds all of the client's
 * channels and patterns; frames are relayed unchanged. (Sharded pub/sub --
 * SSUBSCRIBE / SUNSUBSCRIBE / SPUBLISH -- is not supported, so today only
 * the home connection is ever used.)
 *
 * Replies from different connections can overtake each other, so a command
 * only goes out without waiting when it goes to the same connection as the
 * ones still unanswered (sub_inflight). Otherwise a fence -- a PING of our
 * own, whose echo comes back after every reply sent before it -- is put
 * behind those, and the command is pushed back into the client's input
 * until the fence is back. Commands that may change whether the client is
 * subscribed (any unsubscribe, any subscribe while not subscribed, which
 * the backend may refuse) are fenced too, so the next command is routed by
 * the outcome; once the last fence is back, connections left without
 * subscriptions are released. */

#define SUB_FENCE_TOKEN     "valkey-proxy-unsubscribe-fence"
#define SUB_FENCE_TOKEN_LEN ((int)sizeof(SUB_FENCE_TOKEN) - 1)

/* Parse a (un)subscribe confirmation: *3\r\n$N\r\n(un)subscribe\r\n$M\r\n
 * channel\r\n:count\r\n, or with '>' and a '_' channel (none) from a RESP3
 * sub_conn. Returns 1 for the channel/pattern kinds, with the count in
 * *count; or 0 if the message is not a confirmation. */
static int parse_sub_confirmation(const char *buf, int len, int *count) {
    if (len < 10 || (buf[0] != '*' && buf[0] != '>')) return 0;
    const char *nl = memchr(buf + 1, '\n', len - 1);
    if (!nl || atoi(buf + 1) != 3) return 0;
    int off = (int)(nl - buf) + 1;

    if (off >= len || buf[off] != '$') return 0;
    const char *p2 = buf + off + 1;
    const char *nl2 = memchr(p2, '\n', len - off - 1);
    if (!nl2) return 0;
    int namelen = atoi(p2);
    if (namelen < 9 || namelen > 12) return 0;
    int ds = (int)(nl2 - buf) + 1;
    if (ds + namelen + 2 > len) return 0;
    const char *name = buf + ds;

    if (!((namelen == 9 && strncasecmp(name, "subscribe", 9) == 0) ||
          (namelen == 11 && strncasecmp(name, "unsubscribe", 11) == 0) ||
          (namelen == 10 && strncasecmp(name, "psubscribe", 10) == 0) ||
          (namelen == 12 && strncasecmp(name, "punsubscribe", 12) == 0)))
        return 0;

    off = ds + namelen + 2;
    if (off + 3 <= len && !memcmp(buf + off, "_\r\n", 3)) {
        off += 3;
    } else {
        if (off >= len || buf[off] != '$') return 0;
        const char *p3 = buf + off + 1;
        const char *nl3 = memchr(p3, '\n', len - off - 1);
        if (!nl3) return 0;
        int chanlen = atoi(p3);
        int ds2 = (int)(nl3 - buf) + 1;
        off = ds2 + (chanlen >= 0 ? chanlen + 2 : 0);
    }

    if (off >= len || buf[off] != ':') return 0;
    *count = atoi(buf + off + 1);
    return 1;
}

/* The client's subscriptions as the backend confirmed them: channels +
 * patterns (all on one connection). */
static int client_sub_total(const ClientConn *cl) {
    int total = 0;
    for (int i = 0; i < MAX_NODES; i++)
        if (cl->sub_conns[i]) total += cl->sub_conns[i]->sub_chan_count;
    return total;
}

/* Detaches and destroys one of cl's subscription connections. */
static void sub_conn_drop(Worker *w, ClientConn *cl, int ni) {
    PoolConn *c = cl->sub_conns[ni];
    if (!c) return;
    cl->sub_conns[ni] = NULL;
    cl->sub_nconns--;
    if (cl->sub_inflight == c) cl->sub_inflight = NULL;
    c->waiting_client = NULL;
    c->rbuf_len = 0;
    pool_destroy_conn(w, c);
}

void pubsub_release_all(Worker *w, ClientConn *cl) {
    for (int i = 0; i < MAX_NODES && cl->sub_nconns > 0; i++) sub_conn_drop(w, cl, i);
    cl->sub_inflight = NULL;
    cl->sub_fences_pending = 0;
}

/* pool_destroy_conn() moved one of cl's connections from old to nw. */
void pubsub_conn_relocated(ClientConn *cl, const PoolConn *old, PoolConn *nw) {
    for (int i = 0; i < MAX_NODES; i++)
        if (cl->sub_conns[i] == old) cl->sub_conns[i] = nw;
    if (cl->sub_inflight == old) cl->sub_inflight = nw;
}

/* Queue data[0..len) behind whatever is still unsent on this sub_conn and
 * arm it for writing. An in-flight RESP3 upgrade owns wbuf; queue behind it
 * instead. Returns -1 on allocation failure. */
static int sub_conn_append(Worker *w, PoolConn *conn, const char *data, int len) {
    if (conn->resp3_handshake) return resp3_defer_append(conn, data, len);

    if (conn->wbuf_off > 0) {
        int remaining = conn->wbuf_len - conn->wbuf_off;
        if (remaining > 0) memmove(conn->wbuf, conn->wbuf + conn->wbuf_off, (size_t)remaining);
        conn->wbuf_len = remaining > 0 ? remaining : 0;
        conn->wbuf_off = 0;
    }

    if (conn->wbuf_cap < conn->wbuf_len + len) {
        int nc = conn->wbuf_len + len + 4096;
        char *tmp = realloc(conn->wbuf, (size_t)nc);
        if (!tmp) return -1;
        conn->wbuf = tmp;
        conn->wbuf_cap = nc;
    }
    memcpy(conn->wbuf + conn->wbuf_len, data, (size_t)len);
    conn->wbuf_len += len;

    fd_watch(w, conn->fd, EL_WRITABLE);
    return 0;
}

/* Sends a command to conn, first upgrading conn to RESP3 if it needs it
 * (see resp3_conn_needs_upgrade() in hello.c). */
static int sub_conn_send(Worker *w, PoolConn *conn, const char *data, int len) {
    if (!conn->resp3_handshake && resp3_conn_needs_upgrade(conn)) {
        if (resp3_defer_append(conn, data, len) < 0 || resp3_start_conn_upgrade(w, conn) < 0) return -1;
        return 0;
    }
    return sub_conn_append(w, conn, data, len);
}

static int sub_conn_send_fence(Worker *w, ClientConn *cl, PoolConn *conn) {
    char cmd[96];
    int len = snprintf(cmd, sizeof(cmd), "*2\r\n$4\r\nPING\r\n$%d\r\n%s\r\n", SUB_FENCE_TOKEN_LEN, SUB_FENCE_TOKEN);
    if (sub_conn_append(w, conn, cmd, len) < 0) return -1;
    cl->sub_fences_pending++;
    if (cl->sub_inflight == conn) cl->sub_inflight = NULL;
    return 0;
}

/* The fence's reply: a bulk string once the backend has left subscribe
 * mode, or ["pong", token] (array / RESP3 push) while still subscribed. */
static int is_sub_fence_reply(const char *buf, int len) {
    char exp[96];
    int n = snprintf(exp, sizeof(exp), "$%d\r\n%s\r\n", SUB_FENCE_TOKEN_LEN, SUB_FENCE_TOKEN);
    if (len == n && !memcmp(buf, exp, (size_t)n)) return 1;
    n = snprintf(exp, sizeof(exp), "*2\r\n$4\r\npong\r\n$%d\r\n%s\r\n", SUB_FENCE_TOKEN_LEN, SUB_FENCE_TOKEN);
    return len == n && (buf[0] == '*' || buf[0] == '>') && !memcmp(buf + 1, exp + 1, (size_t)n - 1);
}

/* Appends data to the client's output behind any relayed message still
 * unsent, and arms it for writing. Returns -1 out of memory. */
static int sub_client_append(Worker *w, ClientConn *cl, const char *data, int len) {
    if (cl->wbuf_off > 0) {
        int pending = cl->wbuf_len - cl->wbuf_off;
        if (pending > 0) memmove(cl->wbuf, cl->wbuf + cl->wbuf_off, (size_t)pending);
        cl->wbuf_len = pending > 0 ? pending : 0;
        cl->wbuf_off = 0;
    }
    if (cl->wbuf_cap < cl->wbuf_len + len) {
        int nc = cl->wbuf_len + len + 4096;
        char *tmp = realloc(cl->wbuf, (size_t)nc);
        if (!tmp) return -1;
        cl->wbuf = tmp;
        cl->wbuf_cap = nc;
    }
    memcpy(cl->wbuf + cl->wbuf_len, data, (size_t)len);
    cl->wbuf_len += len;
    cl->state = CS_WRITING_RESP;
    fd_watch(w, cl->fd, EL_WRITABLE);
    return 0;
}

/* The current command (whole in hbuf[0..cmdlen), see need_whole in
 * client.c) is done with: get ready for the next one. */
static void sub_cmd_done(Worker *w, ClientConn *cl) {
    cl->hbuf_len = 0;
    if (cl->state != CS_WRITING_RESP) cl->state = CS_READING_HDR;
    fd_watch(w, cl->fd, EL_READABLE);
}

/* If replies are still owed on sub_inflight and the current command can't
 * simply queue behind them on that same connection (keep == sub_inflight),
 * fence sub_inflight and push the command back into the input: it is read
 * again once the fence is back. Returns 1 if held (or the client closed),
 * 0 to go on now. */
static int sub_hold_for_inflight(Worker *w, ClientConn *cl, int cmdlen, const PoolConn *keep) {
    if (!cl->sub_inflight || cl->sub_inflight == keep) return 0;
    if (sub_conn_send_fence(w, cl, cl->sub_inflight) < 0 || client_unread(cl, cl->hbuf, cmdlen) < 0) {
        close_client(w, cl);
        return 1;
    }
    cl->hbuf_len = 0;
    cl->state = CS_READING_HDR;
    return 1;
}

/* Answers the current command with reply[0..len) instead of sending it on,
 * after every reply still owed to the client. */
static void sub_reply_local(Worker *w, ClientConn *cl, int cmdlen, const char *reply, int len) {
    if (sub_hold_for_inflight(w, cl, cmdlen, NULL)) return;
    if (sub_client_append(w, cl, reply, len) < 0) {
        close_client(w, cl);
        return;
    }
    sub_cmd_done(w, cl);
}

static void sub_reply_error(Worker *w, ClientConn *cl, int cmdlen, const char *err) {
    char buf[512];
    int n = snprintf(buf, sizeof(buf), "%s%s\r\n", err[0] == '-' ? "" : "-ERR ", err);
    if (n >= (int)sizeof(buf)) n = (int)sizeof(buf) - 1;
    sub_reply_local(w, cl, cmdlen, buf, n);
}

#define SUB_RESP2_ONLY_ALLOWED \
    "only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"

/* CLIENT LIST from a subscribed client. Valkey refuses it in RESP2; the
 * proxy refuses it in RESP3 too, since its own list can't be sent from
 * subscribe mode. Going to the backend instead would list the backend's
 * clients once the sub_conn speaks RESP3. */
void handle_subscribed_client_list(Worker *w, ClientConn *client) {
    const char *err = client->resp == 3 ? "CLIENT LIST is not supported while subscribed"
                                        : "Can't execute 'client|list': " SUB_RESP2_ONLY_ALLOWED;
    sub_reply_error(w, client, client->hbuf_len, err);
}

/* What a RESP2 subscriber may still run, as on Valkey (QUIT and RESET
 * aren't supported by the proxy at all). */
static const char *SUB_RESP2_ALLOWED_CMDS[] = {"SUBSCRIBE", "PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "PING", NULL};
/* Commands Valkey names "<cmd>|<subcommand>" in that refusal. */
static const char *SUB_CONTAINER_CMDS[] = {"ACL",      "CLIENT",  "CLUSTER", "COMMAND", "COMMANDLOG", "CONFIG",
                                           "FUNCTION", "HOTKEYS", "LATENCY", "MEMORY",  "MODULE",     "OBJECT",
                                           "PUBSUB",   "SCRIPT",  "SLOWLOG", "XGROUP",  "XINFO",      NULL};

/* Valkey's refusal of cmd for a RESP2 subscriber, e.g. "Can't execute
 * 'config|get': ...". Valkey would check the arity first; the proxy has no
 * arity table, so a call with too few arguments gets this error instead. */
static void sub_resp2_refusal(const ClientConn *client, int cmdlen, const char *cmd, char *out, int cap) {
    char name[64 + 1 + 64 + 1]; /* cmd|subcommand */
    int n = 0;
    for (const char *p = cmd; *p && n < 64; p++) name[n++] = (char)tolower((unsigned char)*p);
    const char *sub;
    int sublen;
    if (cmd_in_list(cmd, SUB_CONTAINER_CMDS) && resp_get_nth_arg(client->hbuf, cmdlen, 1, &sub, &sublen)) {
        name[n++] = '|';
        for (int i = 0; i < sublen && i < 64; i++) name[n++] = (char)tolower((unsigned char)sub[i]);
    }
    name[n] = '\0';
    snprintf(out, (size_t)cap, "Can't execute '%s': " SUB_RESP2_ONLY_ALLOWED, name);
}

/* A RESP3 sub_conn answers PING like any other command (+PONG, or the
 * argument as a bulk string); a RESP2 subscriber expects ["pong", arg]
 * (arg "" without one), as a RESP2 sub_conn would send. Returns 1 and a
 * malloc'd *out when reply is such a PING reply. */
static int sub_ping_reply_to_resp2(const char *reply, int len, char **out, int *out_len) {
    static const char HEAD[] = "*2\r\n$4\r\npong\r\n";
    const int hl = (int)sizeof(HEAD) - 1;
    const char *arg;
    int arglen;
    if (len == 7 && !memcmp(reply, "+PONG\r\n", 7)) {
        arg = "$0\r\n\r\n";
        arglen = 6;
    } else if (reply[0] == '$') {
        arg = reply;
        arglen = len;
    } else {
        return 0;
    }
    char *buf = malloc((size_t)(hl + arglen));
    if (!buf) return -1;
    memcpy(buf, HEAD, (size_t)hl);
    memcpy(buf + hl, arg, (size_t)arglen);
    *out = buf;
    *out_len = hl + arglen;
    return 1;
}

/* Every fence is back: every reply the client was owed has been relayed,
 * so the counts are final. Release the connections left without
 * subscriptions and let the client's input resume. */
static void sub_fences_done(Worker *w, ClientConn *cl) {
    for (int i = 0; i < MAX_NODES && cl->sub_nconns > 0; i++) {
        PoolConn *c = cl->sub_conns[i];
        if (c && c->sub_chan_count == 0) sub_conn_drop(w, cl, i);
    }
    cl->in_subscribe = cl->sub_nconns > 0;
}

void handle_sub_conn_readable(Worker *w, PoolConn *conn) {
    ClientConn *cl = conn->waiting_client;
    if (!cl) {
        fd_unwatch(w, conn->fd, EL_READABLE);
        return;
    }

    /* Drain everything already buffered on this backend fd in one go
     * (edge-triggered epoll won't re-notify for a burst that already
     * arrived just because our per-call cap didn't fully consume it). */
    for (;;) {
        if (conn->rbuf_cap - conn->rbuf_len < 4096) {
            int nc = conn->rbuf_cap ? conn->rbuf_cap * 2 : 4096;
            if (nc > MAX_RESP_SIZE) {
                close_client(w, cl);
                return;
            }
            char *tmp = realloc(conn->rbuf, (size_t)nc);
            if (!tmp) {
                close_client(w, cl);
                return;
            }
            conn->rbuf = tmp;
            conn->rbuf_cap = nc;
        }

        ssize_t n = read(conn->fd, conn->rbuf + conn->rbuf_len, (size_t)(conn->rbuf_cap - conn->rbuf_len));
        if (n < 0) {
            if (errno == EAGAIN) break;
            close_client(w, cl);
            return;
        }
        if (n == 0) {
            close_client(w, cl);
            return;
        }
        conn->rbuf_len += (int)n;
    }

    int off = 0, fences_done = 0;
    while (off < conn->rbuf_len) {
        int rlen = resp_response_len(conn->rbuf + off, conn->rbuf_len - off);
        if (rlen == 0) break;
        if (rlen < 0) {
            close_client(w, cl);
            return;
        }

        if (cl->sub_fences_pending > 0 && is_sub_fence_reply(conn->rbuf + off, rlen)) {
            off += rlen;
            if (--cl->sub_fences_pending == 0) fences_done = 1;
            continue;
        }

        int pending = cl->wbuf_len - cl->wbuf_off;
        if (cl->wbuf_off > 0) {
            if (pending > 0) memmove(cl->wbuf, cl->wbuf + cl->wbuf_off, (size_t)pending);
            cl->wbuf_len = pending > 0 ? pending : 0;
            cl->wbuf_off = 0;
        }

        /* Once this sub_conn has been (lazily) upgraded to RESP3 -- which
         * can happen independently of what this particular client asked
         * for, see resp3_conn_needs_upgrade() in hello.c -- everything the
         * backend sends on it (message/pmessage pushes, and the
         * subscribe/unsubscribe/etc confirmations too) arrives as RESP3 push
         * type ('>') instead of a plain array, and needs downgrading before
         * relaying to a RESP2 subscriber. Keyed off the type marker alone, so
         * it's correct regardless of which of these Valkey push-encodes. A
         * RESP3 subscriber (cl->resp==3) gets it straight through.
         * Anything else that isn't an error is the reply to a PING (the only
         * other command a RESP2 subscriber can send, see handle_pubsub_cmd()),
         * which a RESP3 sub_conn sends in its RESP3-client form. */
        const char *frame = conn->rbuf + off;
        const char *out = frame;
        int out_len = rlen;
        char *converted = NULL;
        if (conn->resp3 && cl->resp == 2 && frame[0] != '-') {
            int rc = frame[0] == '>' ? resp3_downgrade_push(frame, rlen, &converted, &out_len)
                                     : sub_ping_reply_to_resp2(frame, rlen, &converted, &out_len);
            if (rc < 0) {
                close_client(w, cl);
                return;
            }
            if (converted) out = converted;
        }

        /* A confirmation: record this connection's count. */
        int count;
        if (parse_sub_confirmation(frame, rlen, &count)) {
            conn->sub_chan_count = count;
            cl->in_subscribe = client_sub_total(cl) > 0;
        }

        if (cl->wbuf_cap < cl->wbuf_len + out_len) {
            int nc = cl->wbuf_len + out_len + 4096;
            char *tmp = realloc(cl->wbuf, (size_t)nc);
            if (!tmp) {
                free(converted);
                close_client(w, cl);
                return;
            }
            cl->wbuf = tmp;
            cl->wbuf_cap = nc;
        }
        memcpy(cl->wbuf + cl->wbuf_len, out, (size_t)out_len);
        cl->wbuf_len += out_len;
        free(converted);
        off += rlen;
    }

    if (off > 0) {
        int remaining = conn->rbuf_len - off;
        if (remaining > 0) memmove(conn->rbuf, conn->rbuf + off, (size_t)remaining);
        conn->rbuf_len = remaining;
    }

    /* May destroy conn. Input was held while the fences were out (see
     * client_wants_input() in client.c); either path below resumes it. */
    if (fences_done) sub_fences_done(w, cl);

    if (cl->wbuf_len > 0) {
        cl->state = CS_WRITING_RESP;
        fd_watch(w, cl->fd, EL_WRITABLE);
    } else if (fences_done) {
        cl->state = CS_READING_HDR;
        fd_watch(w, cl->fd, EL_READABLE);
    }
}

void handle_blocking_complete(Worker *w, ClientConn *client, const char *cmd) {
    const char *kp[256];
    int kl[256];
    int nkeys = resp_extract_blocking_keys(client->pbuf, client->pbuf_len, cmd, kp, kl, 256);
    if (nkeys <= 0) {
        client_send_error(w, client, "missing key or unsupported blocking command");
        client->pbuf_len = 0;
        client->hbuf_len = 0;
        client->using_pbuf = 0;
        client->state = CS_READING_HDR;
        fd_watch(w, client->fd, EL_READABLE);
        return;
    }

    int slot = key_slot(kp[0], kl[0]);
    for (int i = 1; i < nkeys; i++) {
        if (key_slot(kp[i], kl[i]) != slot) {
            client_send_crossslot(client);
            client->pbuf_len = 0;
            client->hbuf_len = 0;
            client->using_pbuf = 0;
            client->state = CS_READING_HDR;
            fd_watch(w, client->fd, EL_READABLE);
            return;
        }
    }

    int node_idx = w->topo.slot_map[slot];
    if (node_idx < 0 || node_idx >= w->topo.node_count) {
        client_send_error(w, client, "slot not mapped");
        client->pbuf_len = 0;
        client->hbuf_len = 0;
        client->using_pbuf = 0;
        client->state = CS_READING_HDR;
        fd_watch(w, client->fd, EL_READABLE);
        return;
    }

    client->using_pbuf = 1;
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
    ConnPool *pool = &grp->node_pools[node_idx].pools[POOL_BLOCKING];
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

/* The subscription connection to node ni, acquiring one if the client has
 * none there yet. NULL if the pool is exhausted (or out of memory). */
static PoolConn *sub_conn_get(Worker *w, ClientConn *client, int ni) {
    if (client->sub_conns[ni]) return client->sub_conns[ni];
    DbGroup *grp = db_group_get(w, client->db);
    if (!grp) return NULL;
    PoolConn *conn = pool_acquire_nb(w, &grp->node_pools[ni].pools[POOL_SUBSCRIPTION]);
    if (!conn) return NULL;
    conn->waiting_client = client;
    conn->sub_chan_count = 0;
    conn->rbuf_len = 0;
    if (conn->fd >= 0 && conn->fd < g_config.max_connection) w->backend_map[conn->fd] = conn;
    client->sub_conns[ni] = conn;
    client->sub_nconns++;
    return conn;
}

/* Where global (P)(UN)SUBSCRIBE, PING and (RESP3) other commands go: the
 * connection holding the client's channels and patterns, else the one with
 * replies still owed, else any, else a new one on the first primary. */
static int sub_home_node(Worker *w, const ClientConn *cl) {
    int inflight = -1, any = -1;
    for (int i = 0; i < MAX_NODES; i++) {
        const PoolConn *c = cl->sub_conns[i];
        if (!c) continue;
        if (c->sub_chan_count > 0) return i;
        if (c == cl->sub_inflight) inflight = i;
        if (any < 0) any = i;
    }
    if (inflight >= 0) return inflight;
    return any >= 0 ? any : topo_first_master(w);
}

void handle_pubsub_cmd(Worker *w, ClientConn *client, int cmdlen, const char *cmd, const char *key, int keylen) {
    (void)key;
    (void)keylen;
    /* Every command a subscribed client sends comes here (see
     * route_command()). A RESP2 sub_conn would refuse the ones a RESP2
     * subscriber may not run, but a RESP3 one runs them all, and the proxy
     * upgrades sub_conns to RESP3 as soon as any client uses HELLO 3 -- so
     * the refusal is made here, whichever the sub_conn speaks. */
    if (client->in_subscribe && client->resp == 2 && !cmd_in_list(cmd, SUB_RESP2_ALLOWED_CMDS)) {
        char err[300];
        sub_resp2_refusal(client, cmdlen, cmd, err, (int)sizeof(err));
        sub_reply_error(w, client, cmdlen, err);
        return;
    }

    int is_unsub = !strcmp(cmd, "UNSUBSCRIBE") || !strcmp(cmd, "PUNSUBSCRIBE");
    int ni = sub_home_node(w, client);

    if (sub_hold_for_inflight(w, client, cmdlen, client->sub_conns[ni])) return;

    PoolConn *conn = sub_conn_get(w, client, ni);
    if (!conn) {
        sub_reply_error(w, client, cmdlen, "subscription pool full");
        return;
    }

    /* Fenced: anything that may change whether the client is subscribed,
     * so the next command is routed by the outcome. Otherwise later
     * commands to the same connection may follow it right away. */
    int fence = is_unsub || !client->in_subscribe;
    if (sub_conn_send(w, conn, client->hbuf, cmdlen) < 0 || (fence && sub_conn_send_fence(w, client, conn) < 0)) {
        close_client(w, client);
        return;
    }
    if (!fence) client->sub_inflight = conn;

    client->hbuf_len = 0;
    client->state = CS_READING_HDR;
    fd_watch(w, client->fd, EL_READABLE);
}
