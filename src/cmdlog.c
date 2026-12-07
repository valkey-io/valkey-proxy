#include "proxy.h"

/* ── per-command debug log ──────────────────────────────────────────────
 * One debug line per client command:
 *
 *   cmd=GET route=10.0.0.5:7001 slot=1234 client=127.0.0.1:52344 latency_us=183 status=OK
 *
 * cmdlog_begin() starts the clock when the command is dispatched; the line
 * is written when the first byte of its reply goes to the client
 * (cmdlog_on_write(), called at every place that writes a client's socket),
 * or, for a multiplexed command, when its reply comes back (the Req takes
 * the entry over, see mux_req_new()). Only the command name is logged, never
 * arguments or reply payloads; at trace level the arguments are logged too,
 * with secrets written as *** (log_format_args()). */

static const char *route_name(CmdClass cls, PoolType pt, const ClientConn *client) {
    if (pt == POOL_TRANSACTION || client->in_transaction) return "txn";
    switch (cls) {
        case CMD_CLASS_SINGLE_KEY: return "single-key";
        case CMD_CLASS_MULTI_KEY: return "multi-key";
        case CMD_CLASS_NO_SLOT: return "no-slot";
        case CMD_CLASS_BLOCKING: return "blocking";
        case CMD_CLASS_PUBSUB: return "pubsub";
        case CMD_CLASS_ACL: return "acl";
    }
    return "?";
}

#define TRACE_ARGS 32

void cmdlog_begin(Worker *w, ClientConn *client, const char *cmd, CmdClass cls, PoolType pt, int argc) {
    (void)w;
    CmdLog *l = &client->cmdlog;
    l->active = 0;
    l->sub_path = pt == POOL_SUBSCRIPTION;
    if (!log_enabled(LOG_LVL_DEBUG)) return;
    l->active = 1;
    l->start_us = mono_us();
    snprintf(l->name, sizeof(l->name), "%s", cmd);
    snprintf(l->route, sizeof(l->route), "%s", route_name(cls, pt, client));

    if (log_enabled(LOG_LVL_TRACE)) {
        /* Only what has been read so far: a big command's tail may still be
         * on its way, and is reported as "... (N args)". */
        const char *args[TRACE_ARGS];
        int lens[TRACE_ARGS], n = 0;
        while (n < argc && n < TRACE_ARGS && resp_get_nth_arg(client->hbuf, client->hbuf_len, n, &args[n], &lens[n]))
            n++;
        char buf[2048];
        log_format_args(buf, sizeof(buf), argc, n, args, lens);
        LOG_TRACE(LC_PROXY, "cmd=%s client=%s args=%s", l->name, client->addr, buf);
    }
}

void cmdlog_route(Worker *w, ClientConn *client, int node_idx, int slot) {
    CmdLog *l = &client->cmdlog;
    if (!l->active || node_idx < 0 || node_idx >= w->topo.node_count) return;
    const ClusterNode *nd = &w->topo.nodes[node_idx];
    snprintf(l->route, sizeof(l->route), "%s:%d slot=%d", nd->ip, nd->port, slot);
}

/* "OK", or "ERR:<code>" for an error reply: its first word only (MOVED,
 * WRONGTYPE, ...), never the message, which may quote the request. */
static void reply_status(const char *buf, int len, char *out, int cap) {
    if (!buf) {
        snprintf(out, (size_t)cap, "closed");
        return;
    }
    if (len <= 0 || (buf[0] != '-' && buf[0] != '!')) {
        snprintf(out, (size_t)cap, "OK");
        return;
    }
    if (buf[0] == '!') { /* RESP3 blob error: skip "!<len>\r\n" */
        const char *nl = memchr(buf, '\n', (size_t)len);
        if (!nl) {
            snprintf(out, (size_t)cap, "ERR");
            return;
        }
        len -= (int)(nl + 1 - buf);
        buf = nl + 1;
    } else {
        buf++;
        len--;
    }
    int n = 0;
    while (n < len && n < 32 && buf[n] != ' ' && buf[n] != '\r' && buf[n] != '\n' && (unsigned char)buf[n] > 0x20 &&
           (unsigned char)buf[n] < 0x7f)
        n++;
    snprintf(out, (size_t)cap, "ERR:%.*s", n, buf);
}

void cmdlog_finish(CmdLog *l, const ClientConn *client, const char *buf, int len) {
    if (!l->active) return;
    l->active = 0;
    char status[48];
    reply_status(buf, len, status, sizeof(status));
    LOG_DEBUG(LC_PROXY, "cmd=%s route=%s client=%s latency_us=%llu status=%s", l->name, l->route, client->addr,
              (unsigned long long)(mono_us() - l->start_us), status);
}

void cmdlog_on_write(ClientConn *client, const char *buf, int len) {
    if (client->cmdlog.active) cmdlog_finish(&client->cmdlog, client, buf, len);
}
