#include "proxy.h"
#include <limits.h>
#include <strings.h>

/* ── CLIENT LIST / CLIENT KILL ──────────────────────────────────────────
 * CLIENT LIST lists the proxy's own clients, across every worker thread,
 * in the CLIENT INFO line format. CLIENT KILL closes the ones that match
 * its filters, as if they had disconnected themselves (close_client()):
 * the proxy's connections to the backends stay. Nothing goes to a backend.
 *
 * A client belongs to one worker and only that worker reads or writes it,
 * so the worker that gets CLIENT LIST can't walk the others' clients. It
 * puts the request in each other worker's inbox and wakes it through its
 * wake pipe (see worker_thread() in valkey-proxy.c). Each worker appends
 * the lines of its own matching clients (or closes them and counts them,
 * for CLIENT KILL); whichever finishes last hands the
 * request back to the asking worker through its done list, the same way.
 * Meanwhile the asking client waits in CS_WAITING_RESP, like a fan-out.
 *
 * A request is freed when its last reference goes: one held by the asking
 * worker until it replies, plus one per inbox it was put in. The done list
 * is linked through the requests themselves, so handing one back can't fail
 * for lack of memory. */

enum { CL_TYPE_ANY, CL_TYPE_NORMAL, CL_TYPE_PUBSUB, CL_TYPE_NONE };

/* A string filter. len is the argument's whole length even when it is too
 * long to keep: no client field is that long, so it then matches nothing. */
typedef struct {
    int set;
    int len;
    char s[280];
} StrFilter;

typedef struct {
    int type;
    long long *ids, *not_ids;
    int nids, n_not_ids;
    StrFilter user, addr, laddr, name, ip;
    StrFilter not_user, not_addr, not_laddr, not_name, not_ip;
    char flags[16];     /* empty = no FLAGS filter */
    char not_flags[16]; /* empty = no NOT-FLAGS filter */
    long long skip_id;  /* -1 = SKIPME no */
    long long maxage, idle;
    int db;
} ClientListFilter;

struct ClientListReq {
    pthread_mutex_t lock;
    int refs;
    int pending;
    int oom;
    GrowBuf out;
    ClientListFilter f;
    int kill;         /* CLIENT KILL, not CLIENT LIST */
    int old_format;   /* CLIENT KILL <addr>: +OK / "No such client" */
    int kill_self;    /* the caller matched: close it after the reply */
    long long killed; /* clients closed so far, under lock */
    long long caller_id;
    Worker *owner;
    /* Only the owner worker reads or writes this; NULL once the client is
     * gone (see client_list_forget()). */
    ClientConn *client;
    ClientListReq *done_next; /* owner's done list, under its list_lock */
};

static void req_unref(ClientListReq *req) {
    pthread_mutex_lock(&req->lock);
    int left = --req->refs;
    pthread_mutex_unlock(&req->lock);
    if (left) return;
    pthread_mutex_destroy(&req->lock);
    zfree(req->f.ids);
    zfree(req->f.not_ids);
    zfree(req->out.buf);
    zfree(req);
}

/* ── filter ─────────────────────────────────────────────────────────── */
static int arg_eq(const char *a, int len, const char *word) {
    return len == (int)strlen(word) && !strncasecmp(a, word, (size_t)len);
}

static int parse_ll(const char *a, int len, long long *out) {
    char buf[32];
    if (len <= 0 || len >= (int)sizeof(buf)) return -1;
    memcpy(buf, a, (size_t)len);
    buf[len] = '\0';
    char *end;
    errno = 0;
    long long v = strtoll(buf, &end, 10);
    if (errno || *end) return -1;
    *out = v;
    return 0;
}

static void copy_arg(char *dst, size_t cap, const char *a, int len) {
    if (len >= (int)cap) len = (int)cap - 1;
    memcpy(dst, a, (size_t)len);
    dst[len] = '\0';
}

static void set_str(StrFilter *sf, const char *a, int len) {
    sf->set = 1;
    sf->len = len;
    copy_arg(sf->s, sizeof(sf->s), a, len);
}

static int str_eq(const StrFilter *sf, const char *field) {
    return (int)strlen(field) == sf->len && !memcmp(field, sf->s, (size_t)sf->len);
}

/* Takes the ids that follow an ID / NOT-ID at i, up to the next option.
 * Returns the index of the last one, or -1 after copying the error into
 * err: none given, an id below 1 (Valkey's message), out of memory. */
static int parse_ids(ClientConn *client, int i, long long **ids, int *nids, char *err, size_t errcap) {
    const char *v;
    int vl;
    long long n;
    int j = i + 1;
    while (resp_get_nth_arg(client->hbuf, client->hbuf_len, j, &v, &vl) && parse_ll(v, vl, &n) == 0) {
        if (n < 1) {
            snprintf(err, errcap, "client-id should be greater than 0");
            return -1;
        }
        long long *tmp = zrealloc(*ids, sizeof(*tmp) * (size_t)(*nids + 1));
        if (!tmp) {
            snprintf(err, errcap, "out of memory");
            return -1;
        }
        *ids = tmp;
        (*ids)[(*nids)++] = n;
        j++;
    }
    if (j == i + 1) {
        snprintf(err, errcap, "syntax error");
        return -1;
    }
    return j - 1;
}

/* Valkey options the proxy doesn't take: neither command takes the first
 * list, CLIENT KILL also not the second. They get "unsupported CLIENT ...
 * option" rather than "syntax error", which stays for unknown words. */
static const char *const UNSUPPORTED_OPTS[] = {"not-type", "not-db",       "capa",    "not-capa",
                                               "lib-name", "not-lib-name", "lib-ver", "not-lib-ver"};
static const char *const UNSUPPORTED_KILL_OPTS[] = {"type", "skipme", "db"};

static int arg_in(const char *a, int len, const char *const *words, size_t n) {
    for (size_t i = 0; i < n; i++)
        if (arg_eq(a, len, words[i])) return 1;
    return 0;
}

/* Parses CLIENT LIST's (kill = 0) or CLIENT KILL's (kill = 1) options,
 * with Valkey's error messages. CLIENT KILL takes no TYPE, SKIPME or DB,
 * and never matches the caller. Returns 0, or -1 after copying the error
 * into err. */
static int parse_filter(ClientConn *client, ClientListFilter *f, int kill, char *err, size_t errcap) {
    memset(f, 0, sizeof(*f));
    f->type = CL_TYPE_ANY;
    f->skip_id = kill ? client->id : -1;
    f->db = -1;
    const char *a, *v;
    int al, vl;
    for (int i = 2; resp_get_nth_arg(client->hbuf, client->hbuf_len, i, &a, &al); i += 2) {
        if (!resp_get_nth_arg(client->hbuf, client->hbuf_len, i + 1, &v, &vl)) goto syntax;
        long long n;
        if (!kill && arg_eq(a, al, "type")) {
            if (arg_eq(v, vl, "normal"))
                f->type = CL_TYPE_NORMAL;
            else if (arg_eq(v, vl, "pubsub"))
                f->type = CL_TYPE_PUBSUB;
            else if (arg_eq(v, vl, "primary") || arg_eq(v, vl, "master") || arg_eq(v, vl, "replica") ||
                     arg_eq(v, vl, "slave"))
                f->type = CL_TYPE_NONE; /* the proxy has no replication links */
            else {
                /* As much of the value as fits client_send_error()'s line, with
                 * CR/LF turned into spaces like Valkey so it stays one line. */
                snprintf(err, errcap, "Unknown client type '%.*s'", vl > 200 ? 200 : vl, v);
                for (char *p = err; *p; p++)
                    if (*p == '\r' || *p == '\n') *p = ' ';
                return -1;
            }
        } else if (arg_eq(a, al, "id") || arg_eq(a, al, "not-id")) {
            int last = arg_eq(a, al, "id") ? parse_ids(client, i, &f->ids, &f->nids, err, errcap)
                                           : parse_ids(client, i, &f->not_ids, &f->n_not_ids, err, errcap);
            if (last < 0) return -1;
            i = last - 1;
        } else if (arg_eq(a, al, "user")) {
            set_str(&f->user, v, vl);
        } else if (arg_eq(a, al, "addr")) {
            set_str(&f->addr, v, vl);
        } else if (arg_eq(a, al, "laddr")) {
            set_str(&f->laddr, v, vl);
        } else if (arg_eq(a, al, "name")) {
            set_str(&f->name, v, vl);
        } else if (arg_eq(a, al, "ip")) {
            set_str(&f->ip, v, vl);
        } else if (arg_eq(a, al, "not-user")) {
            set_str(&f->not_user, v, vl);
        } else if (arg_eq(a, al, "not-addr")) {
            set_str(&f->not_addr, v, vl);
        } else if (arg_eq(a, al, "not-laddr")) {
            set_str(&f->not_laddr, v, vl);
        } else if (arg_eq(a, al, "not-name")) {
            set_str(&f->not_name, v, vl);
        } else if (arg_eq(a, al, "not-ip")) {
            set_str(&f->not_ip, v, vl);
        } else if (arg_eq(a, al, "flags")) {
            copy_arg(f->flags, sizeof(f->flags), v, vl);
        } else if (arg_eq(a, al, "not-flags")) {
            copy_arg(f->not_flags, sizeof(f->not_flags), v, vl);
        } else if (!kill && arg_eq(a, al, "skipme")) {
            if (arg_eq(v, vl, "yes"))
                f->skip_id = client->id;
            else if (arg_eq(v, vl, "no"))
                f->skip_id = -1;
            else
                goto syntax;
        } else if (arg_eq(a, al, "maxage") || arg_eq(a, al, "idle")) {
            const char *what = arg_eq(a, al, "maxage") ? "maxage" : "idle";
            if (parse_ll(v, vl, &n) < 0) {
                snprintf(err, errcap, "%s is not an integer or out of range", what);
                return -1;
            }
            if (n <= 0) {
                snprintf(err, errcap, "%s should be greater than 0", what);
                return -1;
            }
            if (what[0] == 'm')
                f->maxage = n;
            else
                f->idle = n;
        } else if (!kill && arg_eq(a, al, "db")) {
            if (parse_ll(v, vl, &n) < 0 || n < 0 || n > INT_MAX) {
                snprintf(err, errcap, "DB is not an integer or out of range");
                return -1;
            }
            f->db = (int)n;
        } else if (arg_in(a, al, UNSUPPORTED_OPTS, sizeof(UNSUPPORTED_OPTS) / sizeof(UNSUPPORTED_OPTS[0])) ||
                   (kill && arg_in(a, al, UNSUPPORTED_KILL_OPTS,
                                   sizeof(UNSUPPORTED_KILL_OPTS) / sizeof(UNSUPPORTED_KILL_OPTS[0])))) {
            snprintf(err, errcap, "unsupported CLIENT %s option", kill ? "KILL" : "LIST");
            return -1;
        } else {
            goto syntax;
        }
    }
    return 0;
syntax:
    snprintf(err, errcap, "syntax error");
    return -1;
}

static int id_in(const long long *ids, int n, long long id) {
    for (int i = 0; i < n; i++)
        if (ids[i] == id) return 1;
    return 0;
}

/* The IP / NOT-IP test: the address up to its port is exactly ip. */
static int ip_match(const StrFilter *sf, const char *addr) {
    const char *colon = strrchr(addr, ':');
    size_t iplen = colon ? (size_t)(colon - addr) : strlen(addr);
    return (size_t)sf->len == iplen && !strncmp(sf->s, addr, iplen);
}

/* Every flag in flags is among c's: FLAGS keeps such a client, NOT-FLAGS
 * leaves it out. */
static int has_flags(ClientConn *c, const char *flags) {
    const char *cf = client_info_flags(c);
    for (const char *p = flags; *p; p++)
        if (!strchr(cf, *p)) return 0;
    return 1;
}

static int filter_match(const ClientListFilter *f, ClientConn *c, time_t now) {
    if (c->id == f->skip_id) return 0;
    if (f->type != CL_TYPE_ANY) {
        int pubsub = c->sub_count + c->psub_count > 0;
        if (f->type == CL_TYPE_NONE || pubsub != (f->type == CL_TYPE_PUBSUB)) return 0;
    }
    const char *user = c->acl_authenticated ? c->acl_user : "default";
    if (f->nids && !id_in(f->ids, f->nids, c->id)) return 0;
    if (f->user.set && !str_eq(&f->user, user)) return 0;
    if (f->addr.set && !str_eq(&f->addr, c->addr)) return 0;
    if (f->laddr.set && !str_eq(&f->laddr, c->laddr)) return 0;
    /* An unnamed client has no name to match, not even "" (as on Valkey). */
    if (f->name.set && (!c->name[0] || !str_eq(&f->name, c->name))) return 0;
    if (f->ip.set && !ip_match(&f->ip, c->addr)) return 0;
    if (f->flags[0] && !has_flags(c, f->flags)) return 0;
    if (f->maxage && (long long)(now - c->connect_time) < f->maxage) return 0;
    if (f->idle && (long long)(now - c->last_interaction) < f->idle) return 0;
    if (f->db >= 0 && c->db != f->db) return 0;

    /* The NOT- filters leave out the clients the filter would keep. */
    if (f->n_not_ids && id_in(f->not_ids, f->n_not_ids, c->id)) return 0;
    if (f->not_user.set && str_eq(&f->not_user, user)) return 0;
    if (f->not_addr.set && str_eq(&f->not_addr, c->addr)) return 0;
    if (f->not_laddr.set && str_eq(&f->not_laddr, c->laddr)) return 0;
    if (f->not_name.set && c->name[0] && str_eq(&f->not_name, c->name)) return 0;
    if (f->not_ip.set && ip_match(&f->not_ip, c->addr)) return 0;
    if (f->not_flags[0] && has_flags(c, f->not_flags)) return 0;
    return 1;
}

/* Appends one CLIENT INFO line per matching client of w to g. */
static int format_worker_clients(Worker *w, const ClientListFilter *f, GrowBuf *g) {
    time_t now = time(NULL);
    char line[1024];
    for (int fd = 0; fd < g_config.max_connection; fd++) {
        ClientConn *c = w->client_map[fd];
        if (!c || !filter_match(f, c, now)) continue;
        int len = format_client_info_line(w, c, line, sizeof(line) - 1);
        if (len < 0) continue;
        if (len > (int)sizeof(line) - 2) len = (int)sizeof(line) - 2; /* snprintf truncated */
        line[len++] = '\n';
        if (gb_append(g, line, len) < 0) return -1;
    }
    return 0;
}

/* Closes every matching client of w, except the caller, which is only
 * counted (and flagged) here: reply() closes it once its reply is out.
 * Returns how many matched. */
static long long kill_worker_clients(Worker *w, ClientListReq *req) {
    time_t now = time(NULL);
    long long n = 0;
    for (int fd = 0; fd < g_config.max_connection; fd++) {
        ClientConn *c = w->client_map[fd];
        if (!c || !filter_match(&req->f, c, now)) continue;
        n++;
        if (c->id == req->caller_id) {
            /* Only on the owner worker, which alone reads kill_self. */
            req->kill_self = 1;
            continue;
        }
        LOG_INFO(LC_PROXY, "[worker %d] CLIENT KILL from id=%lld: killing client id=%lld addr=%s", w->thread_id,
                 req->caller_id, c->id, c->addr);
        close_client(w, c); /* client_map[fd] goes NULL: safe to go on */
    }
    return n;
}

/* This worker's share of req: its lines, or its kills. Returns -1 out of
 * memory. */
static int do_share(Worker *w, ClientListReq *req, GrowBuf *g, long long *killed) {
    *killed = 0;
    if (req->kill) {
        *killed = kill_worker_clients(w, req);
        return 0;
    }
    return format_worker_clients(w, &req->f, g);
}

/* ── hand-off between workers ───────────────────────────────────────── */
/* Puts req in w's inbox. Returns 1 if w no longer takes requests (checked
 * under the lock, so client_list_stop() can't miss one), -1 out of memory. */
static int inbox_push(Worker *w, ClientListReq *req) {
    int rc = 0;
    pthread_mutex_lock(&w->list_lock);
    if (!atomic_load_explicit(&w->list_ready, memory_order_relaxed)) {
        rc = 1;
    } else if (w->list_inbox_len == w->list_inbox_cap) {
        int nc = w->list_inbox_cap ? w->list_inbox_cap * 2 : 8;
        ClientListReq **tmp = zrealloc(w->list_inbox, sizeof(*tmp) * (size_t)nc);
        if (!tmp)
            rc = -1;
        else {
            w->list_inbox = tmp;
            w->list_inbox_cap = nc;
        }
    }
    if (!rc) w->list_inbox[w->list_inbox_len++] = req;
    pthread_mutex_unlock(&w->list_lock);
    return rc;
}

/* client_list_service() takes each list whole, so requests pushed while a
 * batch is served wait for the next wake-up instead of keeping this worker
 * away from its own clients. */
static ClientListReq **inbox_take(Worker *w, int *n) {
    pthread_mutex_lock(&w->list_lock);
    ClientListReq **batch = w->list_inbox;
    *n = w->list_inbox_len;
    w->list_inbox = NULL;
    w->list_inbox_len = w->list_inbox_cap = 0;
    pthread_mutex_unlock(&w->list_lock);
    return batch;
}

static ClientListReq *done_take(Worker *w) {
    pthread_mutex_lock(&w->list_lock);
    ClientListReq *head = w->list_done;
    w->list_done = NULL;
    pthread_mutex_unlock(&w->list_lock);
    return head;
}

static void wake(Worker *w) {
    char b = 1;
    ssize_t r = write(w->wake_w, &b, 1); /* a full pipe already has a wake pending */
    (void)r;
}

/* CLIENT KILL's reply: the count, or +OK / "No such client" for the old
 * form. Returns a malloc'd reply, NULL out of memory. */
static char *kill_reply(ClientListReq *req, int *len) {
    char buf[64];
    if (!req->old_format)
        *len = snprintf(buf, sizeof(buf), ":%lld\r\n", req->killed);
    else
        *len = snprintf(buf, sizeof(buf), "%s", req->killed ? "+OK\r\n" : "-ERR No such client\r\n");
    char *r = zmalloc((size_t)*len + 1);
    if (r) memcpy(r, buf, (size_t)*len + 1);
    return r;
}

/* Sends the reply on the owner worker, unless the client has gone. */
static void reply(Worker *w, ClientListReq *req) {
    ClientConn *client = req->client;
    if (client) {
        client->list_req = NULL;
        int len = 0;
        char *resp;
        if (req->kill) /* A worker it couldn't reach may still have matching clients. */
            resp = req->oom ? NULL : kill_reply(req, &len);
        else
            resp = req->oom ? NULL
                            : wrap_text_reply(client->resp == 3, req->out.len ? req->out.buf : "", req->out.len, &len);
        if (!resp) {
            const char *e = "-ERR out of memory\r\n";
            resp = zstrdup(e);
            len = (int)strlen(e);
        }
        /* CLIENT KILL <its own addr>: closed once the reply is written out,
         * like QUIT (see client_write_wbuf()). */
        if (req->kill_self) client->close_after_reply = 1;
        if (resp)
            fanout_send_response(w, client, resp, len);
        else
            close_client(w, client);
    }
    req_unref(req);
}

/* Adds w's share (lines already in g, or killed clients) to req. The worker
 * that adds the last share replies, or hands the request back to the owner
 * to reply. */
static void add_share(Worker *w, ClientListReq *req, GrowBuf *g, int failed, long long killed) {
    pthread_mutex_lock(&req->lock);
    if (failed || (g->len && gb_append(&req->out, g->buf, g->len) < 0)) req->oom = 1;
    req->killed += killed;
    int last = --req->pending == 0;
    pthread_mutex_unlock(&req->lock);
    zfree(g->buf);
    if (!last) return;
    if (w == req->owner) {
        reply(w, req);
        return;
    }
    Worker *ow = req->owner;
    pthread_mutex_lock(&ow->list_lock);
    req->done_next = ow->list_done;
    ow->list_done = req;
    pthread_mutex_unlock(&ow->list_lock);
    wake(ow);
}

void client_list_service(Worker *w) {
    int n;
    ClientListReq **batch = inbox_take(w, &n);
    for (int i = 0; i < n; i++) {
        GrowBuf g = {0};
        long long killed;
        int failed = do_share(w, batch[i], &g, &killed) < 0;
        add_share(w, batch[i], &g, failed, killed);
        req_unref(batch[i]); /* the inbox's reference */
    }
    zfree(batch);
    for (ClientListReq *req = done_take(w), *next; req; req = next) {
        next = req->done_next;
        reply(w, req);
    }
}

/* Called when w's event loop exits: other workers stop handing it requests,
 * and the ones already in its inbox still get its share. */
void client_list_stop(Worker *w) {
    pthread_mutex_lock(&w->list_lock);
    atomic_store_explicit(&w->list_ready, 0, memory_order_relaxed);
    pthread_mutex_unlock(&w->list_lock);
    client_list_service(w);
}

void client_list_forget(ClientConn *client) {
    if (client->list_req) client->list_req->client = NULL;
    client->list_req = NULL;
}

/* Counts the command's arguments, the command name included. */
static int count_args(ClientConn *client) {
    const char *a;
    int al, n = 0;
    while (resp_get_nth_arg(client->hbuf, client->hbuf_len, n, &a, &al)) n++;
    return n;
}

/* CLIENT LIST (kill = 0) or CLIENT KILL (kill = 1): parses the filters,
 * hands the request to every other worker and does this worker's share. */
static void start_req(Worker *w, ClientConn *client, int kill) {
    char err[256];
    ClientListReq *req = zcalloc(1, sizeof(*req));
    if (!req) {
        client_send_error(w, client, "out of memory");
        client->hbuf_len = 0;
        return;
    }
    req->kill = kill;
    req->caller_id = client->id;
    int argc = kill ? count_args(client) : 0;
    int rc;
    if (kill && argc == 3) {
        /* CLIENT KILL <addr>: the old form, which may kill the caller too. */
        const char *a;
        int al;
        resp_get_nth_arg(client->hbuf, client->hbuf_len, 2, &a, &al);
        memset(&req->f, 0, sizeof(req->f));
        req->f.type = CL_TYPE_ANY;
        req->f.skip_id = -1;
        req->f.db = -1;
        set_str(&req->f.addr, a, al);
        req->old_format = 1;
        rc = 0;
    } else if (kill && argc < 3) {
        snprintf(err, sizeof(err), "syntax error");
        rc = -1;
    } else {
        rc = parse_filter(client, &req->f, kill, err, sizeof(err));
    }
    if (rc < 0) {
        client_send_error(w, client, err);
        client->hbuf_len = 0;
        zfree(req->f.ids);
        zfree(req->f.not_ids);
        zfree(req);
        return;
    }
    pthread_mutex_init(&req->lock, NULL);
    req->owner = w;
    req->client = client;
    req->refs = 1;
    req->pending = 1; /* this worker's own share, added last */

    for (int i = 0; i < g_config.worker_thread_no; i++) {
        Worker *ow = &g_workers[i];
        if (ow == w || !atomic_load_explicit(&ow->list_ready, memory_order_acquire)) continue;
        pthread_mutex_lock(&req->lock);
        req->refs++;
        req->pending++;
        pthread_mutex_unlock(&req->lock);
        int rc2 = inbox_push(ow, req);
        if (rc2) {
            pthread_mutex_lock(&req->lock);
            req->refs--;
            req->pending--;
            if (rc2 < 0) req->oom = 1;
            pthread_mutex_unlock(&req->lock);
            continue;
        }
        wake(ow);
    }

    /* This worker's share before parking the caller, so its own CLIENT
     * LIST line shows it reading (events=r), as on Valkey. */
    GrowBuf g = {0};
    long long killed;
    int failed = do_share(w, req, &g, &killed) < 0;
    client->list_req = req;
    client->hbuf_len = 0;
    client->state = CS_WAITING_RESP;
    fd_unwatch(w, client->fd, EL_READABLE);
    add_share(w, req, &g, failed, killed);
}

void handle_client_list(Worker *w, ClientConn *client) {
    start_req(w, client, 0);
}

void handle_client_kill(Worker *w, ClientConn *client) {
    start_req(w, client, 1);
}
