/* -MOVED / -ASK replies from the backend.
 *
 * A client of the proxy never sees either: the proxy follows them itself.
 *
 *   -MOVED <slot> <host:port>  the slot now lives on another primary. This
 *       worker's slot map points there at once (its own copy, see
 *       worker_sync_topology(): the next published topology overwrites it),
 *       a topology refresh is requested so every worker learns it, and the
 *       command is resent there.
 *   -ASK <slot> <host:port>    the slot is being migrated and this key is
 *       already on the importing node: the command alone is resent there,
 *       preceded by ASKING. The slot map is left alone.
 *
 * Each command follows at most MAX_REDIRECTS of them. Past that, or when the
 * address isn't a node the proxy knows (yet), the client gets
 * REDIRECT_TRYAGAIN instead -- a -MOVED still corrects the slot map and asks
 * for a refresh first, so a retry should go through.
 *
 * Where it's handled: mux.c (multiplexed commands and fan-out
 * sub-requests), fanout.c (fan-out sub-requests over POOL_NORMAL
 * connections), acl.c (an ACL user's commands) and client.c (other keyed
 * and blocking commands, through backend_redirect() below). Transactions
 * handle -MOVED their own way (txn.c).
 *
 * A single-key command larger than HDR_BUF_SIZE that isn't multiplexed is
 * streamed to the backend as it arrives, so the proxy never holds all of
 * it: such a command gets REDIRECT_TRYAGAIN. */
#include "proxy.h"

const char REDIRECT_TRYAGAIN[] = "-TRYAGAIN cluster topology is changing, please retry\r\n";
const int REDIRECT_TRYAGAIN_LEN = (int)sizeof(REDIRECT_TRYAGAIN) - 1;

int redirect_parse(Worker *w, const char *buf, int len, int *slot, int *target) {
    int kind, skip;
    if (len > 7 && !memcmp(buf, "-MOVED ", 7)) {
        kind = REDIR_MOVED;
        skip = 7;
    } else if (len > 5 && !memcmp(buf, "-ASK ", 5)) {
        kind = REDIR_ASK;
        skip = 5;
    } else {
        return REDIR_NONE;
    }
    char line[320];
    int n = 0;
    while (n < len && n < (int)sizeof(line) - 1 && buf[n] != '\r' && buf[n] != '\n') {
        line[n] = buf[n];
        n++;
    }
    line[n] = '\0';

    char *end;
    long s = strtol(line + skip, &end, 10);
    if (end == line + skip || *end != ' ' || s < 0 || s >= CLUSTER_SLOTS) return REDIR_NONE;
    *slot = (int)s;
    *target = -1;

    char *host = end + 1;
    char *colon = strrchr(host, ':');
    if (!colon) return kind;
    *colon = '\0';
    int port = atoi(colon + 1);
    for (int i = 0; i < w->topo.node_count; i++)
        if (!w->topo.nodes[i].removed && w->topo.nodes[i].port == port && !strcmp(w->topo.nodes[i].ip, host)) {
            *target = i;
            break;
        }
    return kind;
}

void redirect_on_moved(Worker *w, int slot, int target) {
    if (target >= 0 && target < w->topo.node_count) w->topo.slot_map[slot] = target;
    topology_request_refresh();
}

void redirect_log(Worker *w, int kind, int slot, int target, int redirects, int giving_up) {
    const char *what = kind == REDIR_MOVED ? "MOVED" : "ASK";
    if (giving_up) {
        if (target < 0)
            LOG_WARN(LC_PROXY, "[worker %d] %s for slot %d points at a node not in the topology yet, replying TRYAGAIN",
                     w->thread_id, what, slot);
        else
            LOG_WARN(LC_PROXY, "[worker %d] %s for slot %d after %d redirect(s), replying TRYAGAIN", w->thread_id, what,
                     slot, redirects);
        return;
    }
    LOG_DEBUG(LC_PROXY, "[worker %d] %s for slot %d, resending to node [%d] %s:%d", w->thread_id, what, slot, target,
              w->topo.nodes[target].ip, w->topo.nodes[target].port);
}

int client_cmd_resendable(const ClientConn *client) {
    if (client->using_pbuf) return client->pbuf_len > 0;
    return client->hbuf_len > 0 && client->hbuf_len >= client->total_cmd_len;
}

int backend_skip_replies(PoolConn *conn) {
    for (;;) {
        int rlen = resp_response_len(conn->rbuf, conn->rbuf_len);
        if (rlen <= 0 || conn->skip_replies <= 0) return rlen;
        memmove(conn->rbuf, conn->rbuf + rlen, (size_t)(conn->rbuf_len - rlen));
        conn->rbuf_len -= rlen;
        conn->skip_replies--;
    }
}

int backend_redirect(Worker *w, ClientConn *cl, PoolConn *conn, int rlen, const char **reply, int *reply_len) {
    int slot, target;
    int kind = redirect_parse(w, conn->rbuf, rlen, &slot, &target);
    if (kind == REDIR_NONE) return 0;
    if (kind == REDIR_MOVED) redirect_on_moved(w, slot, target);
    if (target < 0 || cl->redirects >= MAX_REDIRECTS || !client_cmd_resendable(cl)) {
        redirect_log(w, kind, slot, target, cl->redirects, 1);
        *reply = REDIRECT_TRYAGAIN;
        *reply_len = REDIRECT_TRYAGAIN_LEN;
        return 0;
    }
    cl->redirects++;
    redirect_log(w, kind, slot, target, cl->redirects, 0);
    conn->rbuf_len = 0;
    fd_unwatch(w, conn->fd, EL_READABLE);
    cl->pending_conn = NULL;
    if (kind == REDIR_ASK) cl->asking_next = 1;
    if (conn->pool->type == POOL_ACL) {
        /* conn stays pinned to cl, as after any reply. */
        acl_route_business_cmd(w, cl, target);
    } else {
        PoolType type = conn->pool->type;
        conn->waiting_client = NULL;
        pool_release(w, conn);
        client_dispatch_to_node(w, cl, target, type);
    }
    return 1;
}
