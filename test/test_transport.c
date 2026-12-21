#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#include "proxy.h"
#include <assert.h>
#include <dirent.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <sys/resource.h>

Config g_config;
int g_pool_min[POOL_TYPE_COUNT], g_pool_max[POOL_TYPE_COUNT];
#ifdef USE_TLS
SSL_CTX *g_ssl_ctx;
#endif

#define IO_MS       5000
#define BIG_SIZE    (3u * 1024u * 1024u + 17u)
#define PIPE_COUNT  512
#define PIPE_SIZE   4096
#define FAN_COUNT   64
#define KEY_COUNT   (4 + PIPE_COUNT + FAN_COUNT)
#define KEY_SIZE    128
#define FRAME_LIMIT (32u * 1024u * 1024u)
#define NODE_LIMIT  65536u
#define DEPTH_LIMIT 64u
#define LINE_LIMIT  8192u

#define THREAD_VALUE_SIZE 1024
#define THREAD_CLEANUP_MS 30000u
#define THREAD_KEY_TTL    "600" /* seconds; backstop for unacknowledged SETs or a hard timeout */

typedef struct {
    int fd;
    const char *name;
    unsigned char input[16384];
    size_t pos, used;
    uint64_t received, writes, short_writes;
    char error[512];
} Connection;

typedef struct Reply {
    char type;
    int nil;
    long long integer;
    unsigned char *data;
    size_t len, count;
    struct Reply **items;
} Reply;

typedef struct {
    unsigned char *data;
    size_t len, cap;
} Buffer;

typedef struct {
    size_t bytes, nodes;
} ParseBudget;

static const char *target_host, *frontend;
static int target_port, use_rdma;
static char key_prefix[80], keys[KEY_COUNT][KEY_SIZE], channel[KEY_SIZE];
static _Atomic uint64_t write_calls, short_writes;

static uint64_t now_ms(void) {
    return mono_us() / 1000;
}

static int fail(Connection *c, const char *fmt, ...) {
    if (!c->error[0]) {
        va_list ap;
        va_start(ap, fmt);
        vsnprintf(c->error, sizeof(c->error), fmt, ap);
        va_end(ap);
    }
    return -1;
}

static int time_left(Connection *c, uint64_t deadline) {
    uint64_t now = now_ms();
    if (now >= deadline) return fail(c, "%s: item deadline exceeded", c->name);
    uint64_t left = deadline - now;
    return left > IO_MS ? IO_MS : (int)left;
}

/* A stuck library cannot be safely cleaned up from a signal handler. */
static void watchdog(int sig) {
    static const char msg[] = "FAIL test-transport: hard item deadline; cleanup may be incomplete\n";
    (void)sig;
    ssize_t ignored = write(STDERR_FILENO, msg, sizeof(msg) - 1);
    (void)ignored;
    _exit(124);
}

static uint64_t begin_item(const char *name, unsigned ms) {
    printf("[frontend=%s backend=runner-config] RUN %s\n", frontend, name);
    fflush(stdout);
    alarm((ms + 999u) / 1000u + 2u);
    return now_ms() + ms;
}

static int end_item(const char *name, int rc, const Connection *c) {
    alarm(0);
    if (rc < 0) {
        fprintf(stderr, "[frontend=%s backend=runner-config] FAIL %s: %s\n", frontend, name,
                c->error[0] ? c->error : "unspecified failure");
    } else {
        printf("[frontend=%s backend=runner-config] PASS %s\n", frontend, name);
        fflush(stdout);
    }
    return rc;
}

static void connection_close(Connection *c) {
    if (c->fd >= 0) {
        int fd = c->fd;
        c->fd = -1;
        atomic_fetch_add_explicit(&write_calls, c->writes, memory_order_relaxed);
        atomic_fetch_add_explicit(&short_writes, c->short_writes, memory_order_relaxed);
        transport_close(fd);
    }
}

static int connection_open(Connection *c, const char *name, uint64_t deadline) {
    memset(c, 0, sizeof(*c));
    c->fd = -1;
    c->name = name;
    int ms = time_left(c, deadline);
    if (ms < 0) return -1;
    errno = 0;
    c->fd =
        use_rdma ? rdma_connect_fd(target_host, target_port, ms) : tcp_connect_timeout(target_host, target_port, ms);
    if (c->fd < 0)
        return fail(c, "%s: %s connect %s:%d failed: errno=%d (%s); no fallback", name, frontend, target_host,
                    target_port, errno, strerror(errno));
    if (use_rdma && !rdma_is_fd(c->fd)) {
        connection_close(c);
        return fail(c, "%s: RDMA connector returned a non-RDMA fd; no fallback", name);
    }
    if (use_rdma) assert(rdma_is_fd(c->fd));
    if (!use_rdma && rdma_is_fd(c->fd)) {
        connection_close(c);
        return fail(c, "%s: TCP connector returned an RDMA fd", name);
    }
    int flags = fcntl(c->fd, F_GETFL, 0);
    if (flags < 0 || (flags & O_NONBLOCK)) {
        connection_close(c);
        return fail(c, "%s: connector did not return a blocking fd", name);
    }
    transport_recv_timeout(c->fd, IO_MS);
    if (time_left(c, deadline) < 0) {
        connection_close(c);
        return -1;
    }
    return 0;
}

static int set_io_timeout(Connection *c, uint64_t deadline, int writing) {
    int ms = time_left(c, deadline);
    if (ms < 0) return -1;
    transport_recv_timeout(c->fd, ms);
    if (!rdma_is_fd(c->fd)) {
        struct timeval tv = {.tv_sec = ms / 1000, .tv_usec = (ms % 1000) * 1000};
        int option = writing ? SO_SNDTIMEO : SO_RCVTIMEO;
        if (setsockopt(c->fd, SOL_SOCKET, option, &tv, sizeof(tv)) < 0)
            return fail(c, "%s: socket timeout: %s", c->name, strerror(errno));
    }
    return 0;
}

static int send_all(Connection *c, const void *data, size_t len, uint64_t deadline) {
    const unsigned char *p = data;
    size_t off = 0;
    while (off < len) {
        if (set_io_timeout(c, deadline, 1) < 0) return -1;
        ssize_t n = transport_write(c->fd, p + off, len - off);
        c->writes++;
        if (n > 0) {
            if ((size_t)n > len - off) return fail(c, "%s: impossible write length", c->name);
            if ((size_t)n < len - off) c->short_writes++;
            off += (size_t)n;
        } else if (n == 0) {
            return fail(c, "%s: write returned zero at byte %zu/%zu", c->name, off, len);
        } else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
            return fail(c, "%s: write at byte %zu/%zu: errno=%d (%s)", c->name, off, len, errno, strerror(errno));
        }
    }
    return 0;
}

static int receive_exact(Connection *c, void *dst, size_t len, uint64_t deadline, ParseBudget *budget) {
    if (len > FRAME_LIMIT - budget->bytes)
        return fail(c, "%s: RESP frame exceeds %u bytes at wire offset %llu", c->name, FRAME_LIMIT,
                    (unsigned long long)c->received);
    budget->bytes += len;
    unsigned char *out = dst;
    size_t off = 0;
    while (off < len) {
        if (time_left(c, deadline) < 0) return -1;
        if (c->pos == c->used) {
            if (set_io_timeout(c, deadline, 0) < 0) return -1;
            ssize_t n = transport_read(c->fd, c->input, sizeof(c->input));
            if (n == 0) return fail(c, "%s: EOF at RESP wire offset %llu", c->name, (unsigned long long)c->received);
            if (n < 0) {
                if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
                return fail(c, "%s: read at RESP wire offset %llu: errno=%d (%s)", c->name,
                            (unsigned long long)c->received, errno, strerror(errno));
            }
            c->pos = 0;
            c->used = (size_t)n;
        }
        size_t n = c->used - c->pos;
        if (n > len - off) n = len - off;
        memcpy(out + off, c->input + c->pos, n);
        c->pos += n;
        c->received += n;
        off += n;
    }
    return 0;
}

static int receive_line(Connection *c, unsigned char *line, size_t *len, uint64_t deadline, ParseBudget *budget) {
    size_t n = 0;
    for (;;) {
        unsigned char ch;
        if (receive_exact(c, &ch, 1, deadline, budget) < 0) return -1;
        if (ch == '\r') {
            if (receive_exact(c, &ch, 1, deadline, budget) < 0) return -1;
            if (ch != '\n')
                return fail(c, "%s: RESP CR not followed by LF at offset %llu", c->name,
                            (unsigned long long)c->received);
            line[n] = 0;
            *len = n;
            return 0;
        }
        if (ch == '\n' || ch == 0)
            return fail(c, "%s: invalid RESP line byte 0x%02x at offset %llu", c->name, ch,
                        (unsigned long long)c->received);
        if (n == LINE_LIMIT) return fail(c, "%s: RESP line exceeds %u bytes", c->name, LINE_LIMIT);
        line[n++] = ch;
    }
}

static int parse_integer(Connection *c, const unsigned char *s, size_t len, long long *out) {
    size_t i = 0;
    int negative = len && s[0] == '-';
    if (negative) i++;
    if (i == len) return fail(c, "%s: empty RESP integer", c->name);
    unsigned long long value = 0;
    unsigned long long limit = negative ? (unsigned long long)LLONG_MAX + 1u : (unsigned long long)LLONG_MAX;
    for (; i < len; i++) {
        if (s[i] < '0' || s[i] > '9' || value > (limit - (s[i] - '0')) / 10u)
            return fail(c, "%s: invalid/overflowing RESP integer at wire offset %llu", c->name,
                        (unsigned long long)c->received);
        value = value * 10u + (s[i] - '0');
    }
    *out = negative ? (value == (unsigned long long)LLONG_MAX + 1u ? LLONG_MIN : -(long long)value) : (long long)value;
    return 0;
}

static void reply_free(Reply *r) {
    if (!r) return;
    for (size_t i = 0; i < r->count; i++) reply_free(r->items[i]);
    free(r->items);
    free(r->data);
    free(r);
}

static int parse_reply(Connection *c, Reply **out, unsigned depth, uint64_t deadline, ParseBudget *budget) {
    *out = NULL;
    if (depth > DEPTH_LIMIT || ++budget->nodes > NODE_LIMIT)
        return fail(c, "%s: RESP depth/node limit exceeded", c->name);
    Reply *r = calloc(1, sizeof(*r));
    if (!r) return fail(c, "%s: allocating RESP node", c->name);
    unsigned char type, line[LINE_LIMIT + 1];
    size_t len = 0;
    long long number;
    if (receive_exact(c, &type, 1, deadline, budget) < 0 || receive_line(c, line, &len, deadline, budget) < 0) goto bad;
    r->type = (char)type;
    switch (type) {
        case '+':
        case '-':
        case ',':
        case '(':
            r->data = malloc(len + 1);
            if (!r->data) goto oom;
            memcpy(r->data, line, len + 1);
            r->len = len;
            break;
        case ':':
            if (parse_integer(c, line, len, &r->integer) < 0) goto bad;
            break;
        case '#':
            if (len != 1 || (line[0] != 't' && line[0] != 'f')) {
                fail(c, "%s: malformed RESP3 boolean", c->name);
                goto bad;
            }
            r->integer = line[0] == 't';
            break;
        case '_':
            if (len) {
                fail(c, "%s: RESP3 null has a nonempty line", c->name);
                goto bad;
            }
            r->nil = 1;
            break;
        case '$':
        case '!':
        case '=':
            if (len == 1 && line[0] == '?') {
                fail(c, "%s: streamed RESP bulk is unsupported", c->name);
                goto bad;
            }
            if (parse_integer(c, line, len, &number) < 0) goto bad;
            if (type == '$' && number == -1) {
                r->nil = 1;
                break;
            }
            if (number < 0 || (unsigned long long)number > FRAME_LIMIT - budget->bytes ||
                FRAME_LIMIT - budget->bytes - (size_t)number < 2) {
                fail(c, "%s: invalid/oversized RESP bulk length %lld", c->name, number);
                goto bad;
            }
            r->len = (size_t)number;
            r->data = malloc(r->len + 1);
            if (!r->data) goto oom;
            if (receive_exact(c, r->data, r->len, deadline, budget) < 0 ||
                receive_exact(c, line, 2, deadline, budget) < 0)
                goto bad;
            r->data[r->len] = 0;
            if (line[0] != '\r' || line[1] != '\n') {
                fail(c, "%s: RESP bulk missing trailing CRLF at offset %llu", c->name, (unsigned long long)c->received);
                goto bad;
            }
            if (type == '=' && (r->len < 4 || r->data[3] != ':')) {
                fail(c, "%s: malformed RESP3 verbatim string", c->name);
                goto bad;
            }
            break;
        case '*':
        case '~':
        case '>':
        case '%':
        case '|':
            if (len == 1 && line[0] == '?') {
                fail(c, "%s: streamed RESP aggregate is unsupported", c->name);
                goto bad;
            }
            if (parse_integer(c, line, len, &number) < 0) goto bad;
            if (type == '*' && number == -1) {
                r->nil = 1;
                break;
            }
            if (number < 0 || (unsigned long long)number > NODE_LIMIT) {
                fail(c, "%s: invalid RESP aggregate length %lld", c->name, number);
                goto bad;
            }
            size_t count = (size_t)number;
            if (type == '%' || type == '|') count *= 2;
            if (count > NODE_LIMIT - budget->nodes) {
                fail(c, "%s: RESP aggregate exceeds node budget", c->name);
                goto bad;
            }
            if (count) {
                r->items = calloc(count, sizeof(*r->items));
                if (!r->items) goto oom;
            }
            r->count = count;
            for (size_t i = 0; i < count; i++)
                if (parse_reply(c, &r->items[i], depth + 1, deadline, budget) < 0) goto bad;
            if (type == '|') {
                reply_free(r);
                return parse_reply(c, out, depth + 1, deadline, budget);
            }
            break;
        default:
            fail(c, "%s: unknown RESP type 0x%02x at wire offset %llu", c->name, type, (unsigned long long)c->received);
            goto bad;
    }
    *out = r;
    return 0;
oom:
    fail(c, "%s: allocating RESP payload/aggregate", c->name);
bad:
    reply_free(r);
    return -1;
}

static void preview(const unsigned char *data, size_t len, char *out, size_t cap) {
    size_t n = 0, i;
    for (i = 0; i < len && n + 5 < cap; i++) {
        unsigned ch = data[i];
        if (ch >= 32 && ch <= 126 && ch != '\\' && ch != '"')
            out[n++] = (char)ch;
        else {
            snprintf(out + n, cap - n, "\\x%02x", ch);
            n += 4;
        }
    }
    if (i < len && n + 4 < cap) {
        memcpy(out + n, "...", 3);
        n += 3;
    }
    out[n] = 0;
}

static int reject_errors(Connection *c, const Reply *r, const char *path) {
    if (r->type == '-' || r->type == '!') {
        char text[256];
        preview(r->data, r->len, text, sizeof(text));
        return fail(c, "%s: server error at %s (%c, %zu bytes): \"%s\"", c->name, path, r->type, r->len, text);
    }
    for (size_t i = 0; i < r->count; i++) {
        char child[192];
        snprintf(child, sizeof(child), "%.150s[%zu]", path, i);
        if (reject_errors(c, r->items[i], child) < 0) return -1;
    }
    return 0;
}

static int read_reply(Connection *c, Reply **out, uint64_t deadline) {
    ParseBudget budget = {0};
    if (parse_reply(c, out, 0, deadline, &budget) < 0) return -1;
    if (reject_errors(c, *out, "reply") < 0) {
        reply_free(*out);
        *out = NULL;
        return -1;
    }
    return 0;
}

static int buffer_append(Connection *c, Buffer *b, const void *data, size_t len) {
    if (len > FRAME_LIMIT - b->len) return fail(c, "%s: command buffer too large", c->name);
    size_t need = b->len + len;
    if (need > b->cap) {
        size_t cap = b->cap ? b->cap : 1024;
        while (cap < need) cap *= 2;
        unsigned char *p = realloc(b->data, cap);
        if (!p) return fail(c, "%s: allocating command buffer", c->name);
        b->data = p;
        b->cap = cap;
    }
    if (len) memcpy(b->data + b->len, data, len);
    b->len += len;
    return 0;
}

static int append_command(Connection *c, Buffer *b, size_t argc, const char *const *argv, const size_t *lengths) {
    char header[64];
    int n = snprintf(header, sizeof(header), "*%zu\r\n", argc);
    if (buffer_append(c, b, header, (size_t)n) < 0) return -1;
    for (size_t i = 0; i < argc; i++) {
        size_t len = lengths ? lengths[i] : strlen(argv[i]);
        n = snprintf(header, sizeof(header), "$%zu\r\n", len);
        if (buffer_append(c, b, header, (size_t)n) < 0 || buffer_append(c, b, argv[i], len) < 0 ||
            buffer_append(c, b, "\r\n", 2) < 0)
            return -1;
    }
    return 0;
}

static int request(Connection *c, uint64_t deadline, size_t argc, const char *const *argv, const size_t *lengths,
                   Reply **reply) {
    Buffer b = {0};
    *reply = NULL;
    int rc = append_command(c, &b, argc, argv, lengths);
    if (!rc) rc = send_all(c, b.data, b.len, deadline);
    free(b.data);
    if (rc < 0) return -1;
    return read_reply(c, reply, deadline);
}

static int expect_type(Connection *c, const Reply *r, char type) {
    if (r->type != type || r->nil)
        return fail(c, "%s: expected RESP %c, got %c (nil=%d, length=%zu, children=%zu)", c->name, type, r->type,
                    r->nil, r->len, r->count);
    return 0;
}

static int expect_bytes(Connection *c, const Reply *r, char type, const void *data, size_t len) {
    if (expect_type(c, r, type) < 0) return -1;
    if (r->len != len) return fail(c, "%s: expected %zu payload bytes, got %zu", c->name, len, r->len);
    if (len && memcmp(r->data, data, len)) {
        size_t i = 0;
        const unsigned char *p = data;
        while (i < len && r->data[i] == p[i]) i++;
        return fail(c, "%s: payload mismatch at byte %zu/%zu: expected 0x%02x, got 0x%02x", c->name, i, len, p[i],
                    r->data[i]);
    }
    return 0;
}

static int expect_integer(Connection *c, const Reply *r, long long value) {
    if (expect_type(c, r, ':') < 0) return -1;
    return r->integer == value ? 0 : fail(c, "%s: expected integer %lld, got %lld", c->name, value, r->integer);
}

static int expect_count(Connection *c, const Reply *r, char type, size_t count) {
    if (expect_type(c, r, type) < 0) return -1;
    return r->count == count ? 0 : fail(c, "%s: expected %zu aggregate children, got %zu", c->name, count, r->count);
}

static int command_text(Connection *c, uint64_t d, size_t argc, const char *const *argv, const size_t *lengths,
                        char type, const void *text, size_t len) {
    Reply *r;
    if (request(c, d, argc, argv, lengths, &r) < 0) return -1;
    int rc = expect_bytes(c, r, type, text, len);
    reply_free(r);
    return rc;
}

static int command_integer(Connection *c, uint64_t d, size_t argc, const char *const *argv, long long value) {
    Reply *r;
    if (request(c, d, argc, argv, NULL, &r) < 0) return -1;
    int rc = expect_integer(c, r, value);
    reply_free(r);
    return rc;
}

static int test_ping(Connection *c, uint64_t d) {
    const char *argv[] = {"PING"};
    return command_text(c, d, 1, argv, NULL, '+', "PONG", 4);
}

static int test_set_get(Connection *c, uint64_t d) {
    const char value[] = "real-backend-value";
    const char *set[] = {"SET", keys[0], value};
    const char *get[] = {"GET", keys[0]};
    if (command_text(c, d, 3, set, NULL, '+', "OK", 2) < 0) return -1;
    return command_text(c, d, 2, get, NULL, '$', value, sizeof(value) - 1);
}

static unsigned char *binary_value(Connection *c, size_t len) {
    unsigned char *p = malloc(len);
    if (!p) {
        fail(c, "%s: allocating binary test value", c->name);
        return NULL;
    }
    for (size_t i = 0; i < len; i++) p[i] = (unsigned char)i;
    return p;
}

static int test_binary(Connection *c, uint64_t d) {
    unsigned char *value = binary_value(c, BIG_SIZE);
    if (!value) return -1;
    const char *set[] = {"SET", keys[0], (const char *)value};
    size_t lengths[] = {3, strlen(keys[0]), BIG_SIZE};
    const char *get[] = {"GET", keys[0]};
    int rc = command_text(c, d, 3, set, lengths, '+', "OK", 2);
    if (!rc) rc = command_text(c, d, 2, get, NULL, '$', value, BIG_SIZE);
    free(value);
    return rc;
}

static void indexed_value(unsigned char *value, size_t len, unsigned index) {
    for (size_t j = 0; j < len; j++) value[j] = (unsigned char)(j + index);
    /* Encode the full index so replies 256 positions apart cannot look identical. */
    value[0] = (unsigned char)(index >> 24);
    value[1] = (unsigned char)(index >> 16);
    value[2] = (unsigned char)(index >> 8);
    value[3] = (unsigned char)index;
}

static int test_pipeline(Connection *c, uint64_t d) {
    Buffer b = {0};
    Reply *r = NULL;
    unsigned char value[PIPE_SIZE];
    int rc = -1;
    uint64_t before = c->short_writes;
    /* Large GET replies during this send phase could deadlock receive credits. */
    for (unsigned i = 0; i < PIPE_COUNT; i++) {
        indexed_value(value, sizeof(value), i);
        const char *argv[] = {"SET", keys[4 + i], (const char *)value};
        size_t lens[] = {3, strlen(keys[4 + i]), PIPE_SIZE};
        if (append_command(c, &b, 3, argv, lens) < 0) goto done;
    }
    if (send_all(c, b.data, b.len, d) < 0) goto done;
    for (unsigned i = 0; i < PIPE_COUNT; i++) {
        if (read_reply(c, &r, d) < 0) goto done;
        int check = expect_bytes(c, r, '+', "OK", 2);
        reply_free(r);
        r = NULL;
        if (check < 0) goto done;
    }
    b.len = 0;
    for (unsigned i = 0; i < PIPE_COUNT; i++) {
        const char *argv[] = {"GET", keys[4 + i]};
        if (append_command(c, &b, 2, argv, NULL) < 0) goto done;
    }
    if (send_all(c, b.data, b.len, d) < 0) goto done;
    for (unsigned i = 0; i < PIPE_COUNT; i++) {
        if (read_reply(c, &r, d) < 0) goto done;
        indexed_value(value, sizeof(value), i);
        int check = expect_bytes(c, r, '$', value, sizeof(value));
        reply_free(r);
        r = NULL;
        if (check < 0) {
            char detail[sizeof(c->error)];
            snprintf(detail, sizeof(detail), "%s", c->error);
            snprintf(c->error, sizeof(c->error), "pipeline GET[%u]: %.460s", i, detail);
            goto done;
        }
    }
    if (use_rdma && c->short_writes == before) {
        fail(c, "pipeline did not exercise an RDMA short write (>2MiB send, expected 1MiB windows)");
        goto done;
    }
    printf("[frontend=%s] pipeline: 512 SET + 512 GET, short-writes=%llu\n", frontend,
           (unsigned long long)(c->short_writes - before));
    rc = 0;
done:
    reply_free(r);
    free(b.data);
    return rc;
}

static unsigned slot_for_tag(const char *tag) {
    unsigned crc = 0;
    for (const unsigned char *p = (const unsigned char *)tag; *p; p++) {
        crc ^= (unsigned)*p << 8;
        for (int j = 0; j < 8; j++) crc = ((crc << 1) ^ ((crc & 0x8000u) ? 0x1021u : 0u)) & 0xffffu;
    }
    return crc & 16383u;
}

static void make_keys(void) {
    char tag[96];
    snprintf(key_prefix, sizeof(key_prefix), "transport:%ld:%llu", (long)getpid(), (unsigned long long)mono_us());
    snprintf(keys[0], KEY_SIZE, "%s:binary", key_prefix);
    snprintf(keys[1], KEY_SIZE, "%s:hash", key_prefix);
    snprintf(keys[2], KEY_SIZE, "%s:{txn}:a", key_prefix);
    snprintf(keys[3], KEY_SIZE, "%s:{txn}:b", key_prefix);
    snprintf(channel, sizeof(channel), "%s:channel", key_prefix);
    for (unsigned i = 0; i < PIPE_COUNT; i++) snprintf(keys[4 + i], KEY_SIZE, "%s:pipe:%u", key_prefix, i);
    unsigned slots[FAN_COUNT];
    for (unsigned i = 0, candidate = 0; i < FAN_COUNT; candidate++) {
        snprintf(tag, sizeof(tag), "%s:slot:%u", key_prefix, candidate);
        unsigned slot = slot_for_tag(tag), j;
        for (j = 0; j < i && slots[j] != slot; j++) {}
        if (j != i) continue;
        slots[i] = slot;
        snprintf(keys[4 + PIPE_COUNT + i], KEY_SIZE, "{%s}:multi", tag);
        i++;
    }
}

typedef struct {
    unsigned id, count;
    uint64_t deadline;
    char error[512];
} ParallelWorker;

static void parallel_key(char key[KEY_SIZE], unsigned id, unsigned index) {
    snprintf(key, KEY_SIZE, "%s:thread:%u:%u", key_prefix, id, index);
}

static int parallel_set_get(Connection *c, const ParallelWorker *w, unsigned *written, unsigned *checked) {
    uint64_t d = w->deadline - THREAD_CLEANUP_MS;
    if (test_ping(c, d) < 0) return -1;

    char key[KEY_SIZE];
    unsigned char value[THREAD_VALUE_SIZE];
    for (unsigned i = 0; i < w->count; i++) {
        parallel_key(key, w->id, i);
        indexed_value(value, sizeof(value), (w->id << 16) | i);
        /* Only clean up keys we acquired with NX and received an OK for. */
        const char *argv[] = {"SET", key, (const char *)value, "EX", THREAD_KEY_TTL, "NX"};
        size_t lengths[] = {3, strlen(key), sizeof(value), 2, sizeof(THREAD_KEY_TTL) - 1, 2};
        if (command_text(c, d, 6, argv, lengths, '+', "OK", 2) < 0) return -1;
        (*written)++;
    }
    for (unsigned i = 0; i < w->count; i++) {
        parallel_key(key, w->id, i);
        indexed_value(value, sizeof(value), (w->id << 16) | i);
        const char *argv[] = {"GET", key};
        if (command_text(c, d, 2, argv, NULL, '$', value, sizeof(value)) < 0) return -1;
        (*checked)++;
    }
    return 0;
}

static int parallel_cleanup(Connection *c, const ParallelWorker *w, unsigned written) {
    const unsigned batch = 128;
    Buffer b = {0};
    int rc = -1;
    /* Bound each batch and avoid using fan-out for cleanup. */
    for (unsigned first = 0; first < written; first += batch) {
        unsigned end = first + batch < written ? first + batch : written;
        b.len = 0;
        for (unsigned i = first; i < end; i++) {
            char key[KEY_SIZE];
            parallel_key(key, w->id, i);
            const char *argv[] = {"DEL", key};
            if (append_command(c, &b, 2, argv, NULL) < 0) goto done;
        }
        if (send_all(c, b.data, b.len, w->deadline) < 0) goto done;
        for (unsigned i = first; i < end; i++) {
            Reply *r;
            if (read_reply(c, &r, w->deadline) < 0) goto done;
            int check = expect_integer(c, r, 1);
            reply_free(r);
            if (check < 0) goto done;
        }
    }
    rc = 0;
done:
    free(b.data);
    return rc;
}

static void *parallel_worker(void *arg) {
    ParallelWorker *w = arg;
    Connection c;
    char name[32];
    snprintf(name, sizeof(name), "thread-%u", w->id);
    unsigned written = 0, checked = 0;
    int rc = connection_open(&c, name, w->deadline - THREAD_CLEANUP_MS);
    if (!rc) rc = parallel_set_get(&c, w, &written, &checked);
    if (rc < 0) {
        snprintf(w->error, sizeof(w->error), "SET %u/%u, GET %u/%u: %.400s", written, w->count, checked, w->count,
                 c.error);
        /* Never try cleanup on a potentially desynchronized command stream. */
        connection_close(&c);
        if (written) rc = connection_open(&c, name, w->deadline);
    }
    if (written && (rc < 0 || parallel_cleanup(&c, w, written) < 0)) {
        fprintf(stderr, "%s: cleanup failed for %s:thread:%u:*: %s; remaining keys expire within %s s\n", name,
                key_prefix, w->id, c.error, THREAD_KEY_TTL);
        if (!w->error[0]) snprintf(w->error, sizeof(w->error), "cleanup: %.480s", c.error);
    }
    connection_close(&c);
    return NULL;
}

static int test_parallel(Connection *c, uint64_t d) {
    const unsigned counts[] = {128, 1024, 4096, 8191};
    enum { workers = sizeof(counts) / sizeof(counts[0]) };
    pthread_t threads[workers];
    ParallelWorker args[workers] = {0};
    unsigned started = 0;
    for (; started < workers; started++) {
        args[started] = (ParallelWorker){.id = started, .count = counts[started], .deadline = d};
        int err = pthread_create(&threads[started], NULL, parallel_worker, &args[started]);
        if (err) {
            fail(c, "pthread_create thread-%u: %s", started, strerror(err));
            break;
        }
    }
    for (unsigned i = 0; i < started; i++) {
        int err = pthread_join(threads[i], NULL);
        if (err) {
            /* A failed join cannot safely release the worker's arguments. */
            fprintf(stderr, "FAIL thread-%u join: %s; cleanup may be incomplete\n", i, strerror(err));
            _exit(1);
        }
        if (args[i].error[0])
            fail(c, "thread-%u: %.480s", i, args[i].error);
        else
            printf("[frontend=%s] thread-%u: PING, %u x 1 KiB SET/GET verified, keys deleted\n", frontend, i, counts[i]);
    }
    return c->error[0] ? -1 : 0;
}

static int test_fanout(Connection *c, uint64_t d) {
    const char *mset[1 + 2 * FAN_COUNT], *mget[1 + FAN_COUNT], *del[1 + FAN_COUNT];
    char values[FAN_COUNT][32];
    Reply *r = NULL;
    int rc = -1;
    mset[0] = "MSET";
    mget[0] = "MGET";
    del[0] = "DEL";
    for (unsigned i = 0; i < FAN_COUNT; i++) {
        snprintf(values[i], sizeof(values[i]), "slot-value-%u", i);
        mset[1 + i * 2] = keys[4 + PIPE_COUNT + i];
        mset[2 + i * 2] = values[i];
        mget[1 + i] = del[1 + i] = mset[1 + i * 2];
    }
    if (command_text(c, d, 1 + 2 * FAN_COUNT, mset, NULL, '+', "OK", 2) < 0 ||
        request(c, d, 1 + FAN_COUNT, mget, NULL, &r) < 0)
        goto done;
    if (expect_count(c, r, '*', FAN_COUNT) < 0) goto done;
    for (unsigned i = 0; i < FAN_COUNT; i++)
        if (expect_bytes(c, r->items[i], '$', values[i], strlen(values[i])) < 0) goto done;
    reply_free(r);
    r = NULL;
    if (command_integer(c, d, 1 + FAN_COUNT, del, FAN_COUNT) < 0 || command_integer(c, d, 1 + FAN_COUNT, del, 0) < 0 ||
        request(c, d, 1 + FAN_COUNT, mget, NULL, &r) < 0)
        goto done;
    if (expect_count(c, r, '*', FAN_COUNT) < 0) goto done;
    for (unsigned i = 0; i < FAN_COUNT; i++) {
        if (!r->items[i]->nil || (r->items[i]->type != '$' && r->items[i]->type != '_')) {
            fail(c, "post-DEL MGET[%u]: expected null, got %c", i, r->items[i]->type);
            goto done;
        }
    }
    rc = 0;
done:
    reply_free(r);
    return rc;
}

static const Reply *map_value(const Reply *r, const char *key) {
    if (r->type != '%' || r->nil) return NULL;
    size_t len = strlen(key);
    for (size_t i = 0; i + 1 < r->count; i += 2) {
        const Reply *k = r->items[i];
        if ((k->type == '$' || k->type == '+') && !k->nil && k->len == len && !memcmp(k->data, key, len))
            return r->items[i + 1];
    }
    return NULL;
}

static int hello3(Connection *c, uint64_t d) {
    const char *argv[] = {"HELLO", "3"};
    Reply *r;
    if (request(c, d, 2, argv, NULL, &r) < 0) return -1;
    const Reply *proto = map_value(r, "proto");
    int rc = proto ? expect_integer(c, proto, 3) : fail(c, "%s: HELLO 3 lacks RESP3 proto=3 map", c->name);
    reply_free(r);
    return rc;
}

static int test_resp3(Connection *c, uint64_t d) {
    if (hello3(c, d) < 0) return -1;
    const unsigned char binary[] = {'a', 0, '\r', '\n', 0xff, 'z'};
    const char *hset[] = {"HSET", keys[1], "field-one", "one", "field-binary", (const char *)binary};
    size_t lens[] = {4, strlen(keys[1]), 9, 3, 12, sizeof(binary)};
    Reply *r = NULL;
    if (request(c, d, 6, hset, lens, &r) < 0) return -1;
    int rc = expect_integer(c, r, 2);
    reply_free(r);
    if (rc < 0) return -1;
    const char *getall[] = {"HGETALL", keys[1]};
    if (request(c, d, 2, getall, NULL, &r) < 0) return -1;
    const Reply *one = map_value(r, "field-one"), *bin = map_value(r, "field-binary");
    rc = expect_count(c, r, '%', 4);
    if (!rc && (!one || !bin)) rc = fail(c, "RESP3 HGETALL missing expected fields");
    if (!rc) rc = expect_bytes(c, one, '$', "one", 3);
    if (!rc) rc = expect_bytes(c, bin, '$', binary, sizeof(binary));
    reply_free(r);
    return rc;
}

static int test_transaction(Connection *c, uint64_t d) {
    const char *multi[] = {"MULTI"};
    const char *seta[] = {"SET", keys[2], "10"};
    const char *setb[] = {"SET", keys[3], "20"};
    const char *incr[] = {"INCR", keys[2]};
    const char *get[] = {"MGET", keys[2], keys[3]};
    const char *exec[] = {"EXEC"};
    if (command_text(c, d, 1, multi, NULL, '+', "OK", 2) < 0 ||
        command_text(c, d, 3, seta, NULL, '+', "QUEUED", 6) < 0 ||
        command_text(c, d, 3, setb, NULL, '+', "QUEUED", 6) < 0 ||
        command_text(c, d, 2, incr, NULL, '+', "QUEUED", 6) < 0 ||
        command_text(c, d, 3, get, NULL, '+', "QUEUED", 6) < 0)
        return -1;
    Reply *r;
    if (request(c, d, 1, exec, NULL, &r) < 0) return -1;
    int rc = expect_count(c, r, '*', 4);
    if (!rc) rc = expect_bytes(c, r->items[0], '+', "OK", 2);
    if (!rc) rc = expect_bytes(c, r->items[1], '+', "OK", 2);
    if (!rc) rc = expect_integer(c, r->items[2], 11);
    if (!rc) rc = expect_count(c, r->items[3], '*', 2);
    if (!rc) rc = expect_bytes(c, r->items[3]->items[0], '$', "11", 2);
    if (!rc) rc = expect_bytes(c, r->items[3]->items[1], '$', "20", 2);
    reply_free(r);
    if (rc < 0) return -1;
    if (request(c, d, 3, get, NULL, &r) < 0) return -1;
    rc = expect_count(c, r, '*', 2);
    if (!rc) rc = expect_bytes(c, r->items[0], '$', "11", 2);
    if (!rc) rc = expect_bytes(c, r->items[1], '$', "20", 2);
    reply_free(r);
    return rc;
}

static int subscription_ack(Connection *c, const Reply *r, const char *kind, long long count) {
    if (expect_count(c, r, '>', 3) < 0 || expect_bytes(c, r->items[0], '$', kind, strlen(kind)) < 0 ||
        expect_bytes(c, r->items[1], '$', channel, strlen(channel)) < 0 || expect_integer(c, r->items[2], count) < 0)
        return -1;
    return 0;
}

typedef struct {
    Connection *sub;
    const unsigned char *value;
    uint64_t deadline;
    int result;
} Subscriber;

static void *subscriber_thread(void *arg) {
    Subscriber *s = arg;
    Connection *c = s->sub;
    Reply *r = NULL;
    s->result = -1;
    if (read_reply(c, &r, s->deadline) < 0) goto done;
    if (expect_count(c, r, '>', 3) < 0 || expect_bytes(c, r->items[0], '$', "message", 7) < 0 ||
        expect_bytes(c, r->items[1], '$', channel, strlen(channel)) < 0 ||
        expect_bytes(c, r->items[2], '$', s->value, BIG_SIZE) < 0)
        goto done;
    reply_free(r);
    r = NULL;
    const char *argv[] = {"UNSUBSCRIBE", channel};
    if (request(c, s->deadline, 2, argv, NULL, &r) < 0 || subscription_ack(c, r, "unsubscribe", 0) < 0) goto done;
    s->result = 0;
done:
    reply_free(r);
    return NULL;
}

static int test_pubsub(Connection *main_conn, uint64_t d) {
    Connection sub = {.fd = -1, .name = "subscriber"};
    Connection pub = {.fd = -1, .name = "publisher"};
    unsigned char *value = binary_value(main_conn, BIG_SIZE);
    Reply *r = NULL;
    pthread_t thread;
    int started = 0, rc = -1;
    Subscriber s = {.sub = &sub, .value = value, .deadline = d, .result = -1};
    if (!value) return -1;
    if (connection_open(&sub, "subscriber", d) < 0 || connection_open(&pub, "publisher", d) < 0 || hello3(&sub, d) < 0)
        goto done;
    const char *subscribe[] = {"SUBSCRIBE", channel};
    if (request(&sub, d, 2, subscribe, NULL, &r) < 0 || subscription_ack(&sub, r, "subscribe", 1) < 0) goto done;
    reply_free(r);
    r = NULL;
    int err = pthread_create(&thread, NULL, subscriber_thread, &s);
    if (err) {
        fail(main_conn, "pthread_create subscriber: %s", strerror(err));
        goto done;
    }
    started = 1;
    /* A separate subscriber owner keeps receive credits moving during PUBLISH. */
    const char *publish[] = {"PUBLISH", channel, (const char *)value};
    size_t lengths[] = {7, strlen(channel), BIG_SIZE};
    if (request(&pub, d, 3, publish, lengths, &r) < 0 || expect_type(&pub, r, ':') < 0) goto done;
    /* Cluster PUBLISH counts only subscribers on the receiving shard. */
    if (r->integer < 0 || r->integer > 1) {
        fail(&pub, "PUBLISH: unexpected subscriber count %lld", r->integer);
        goto done;
    }
    rc = 0;
done:
    reply_free(r);
    if (started) {
        int err = pthread_join(thread, NULL);
        if (err) {
            /* A failed join cannot safely release the thread's stack or fd. */
            fprintf(stderr, "FAIL subscriber join: %s; cleanup may be incomplete\n", strerror(err));
            _exit(1);
        }
        if (s.result < 0) rc = -1;
    }
    if (rc < 0 && !main_conn->error[0])
        fail(main_conn, "PubSub: %s",
             sub.error[0] ? sub.error : (pub.error[0] ? pub.error : "subscriber did not receive the message"));
    connection_close(&sub);
    connection_close(&pub);
    free(value);
    return rc;
}

static int fd_count(Connection *c) {
#ifdef __linux__
    DIR *dir = opendir("/proc/self/fd");
    if (!dir) return fail(c, "opendir /proc/self/fd: %s", strerror(errno));
    int count = 0;
    struct dirent *entry;
    errno = 0;
    while ((entry = readdir(dir)))
        if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..")) count++;
    int error = errno;
    if (closedir(dir) < 0 && !error) error = errno;
    if (error) return fail(c, "enumerating /proc/self/fd: %s", strerror(error));
    return count;
#else
    (void)c;
    return 0;
#endif
}

static int reconnect_once(Connection *c, uint64_t d, unsigned iteration) {
    Connection tmp;
    int rc = connection_open(&tmp, "reconnect", d);
    if (!rc) rc = test_ping(&tmp, d);
    const char *quit[] = {"QUIT"};
    if (!rc) rc = command_text(&tmp, d, 1, quit, NULL, '+', "OK", 2);
    if (!rc && tmp.pos != tmp.used) rc = fail(&tmp, "QUIT: unexpected buffered bytes after +OK");
    while (!rc) {
        unsigned char byte;
        if (set_io_timeout(&tmp, d, 0) < 0) {
            rc = -1;
            break;
        }
        ssize_t n = transport_read(tmp.fd, &byte, 1);
        if (n == 0) break;
        if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
        rc = fail(&tmp, "QUIT: expected EOF after +OK, read=%zd errno=%d", n, errno);
    }
    if (rc < 0) fail(c, "reconnect[%u]: %s", iteration, tmp.error);
    connection_close(&tmp);
    return rc;
}

static int test_reconnect(Connection *c, uint64_t d) {
    /* Warm provider-global resources so their fds do not look like connection leaks. */
    if (reconnect_once(c, d, 0) < 0) return -1;
    int before = fd_count(c);
    if (before < 0) return -1;
    for (unsigned i = 1; i <= 64; i++)
        if (reconnect_once(c, d, i) < 0) return -1;
    int after = fd_count(c);
    if (after < 0) return -1;
#ifdef __linux__
    printf("[frontend=%s] reconnect fd-count: before=%d after=%d\n", frontend, before, after);
    if (after != before) return fail(c, "fd leak after 64 reconnects: before=%d after=%d", before, after);
#else
    printf("[frontend=%s] SKIP /proc/self/fd count: non-Linux; 64 reconnects checked\n", frontend);
#endif
    return 0;
}

static int cleanup_keys(Connection *c, uint64_t d) {
    Buffer b = {0};
    Reply *r = NULL;
    int rc = -1;
    /* Single-key DELs avoid relying on a fanout path that may have just failed. */
    for (unsigned i = 0; i < KEY_COUNT; i++) {
        const char *argv[] = {"DEL", keys[i]};
        if (append_command(c, &b, 2, argv, NULL) < 0) goto done;
    }
    if (send_all(c, b.data, b.len, d) < 0) goto done;
    for (unsigned i = 0; i < KEY_COUNT; i++) {
        if (read_reply(c, &r, d) < 0) goto done;
        int check = expect_type(c, r, ':');
        if (!check && r->integer != 0 && r->integer != 1)
            check = fail(c, "cleanup DEL[%u]: unexpected count %lld", i, r->integer);
        reply_free(r);
        r = NULL;
        if (check < 0) goto done;
    }
    b.len = 0;
    for (unsigned i = 0; i < KEY_COUNT; i++) {
        const char *argv[] = {"EXISTS", keys[i]};
        if (append_command(c, &b, 2, argv, NULL) < 0) goto done;
    }
    if (send_all(c, b.data, b.len, d) < 0) goto done;
    for (unsigned i = 0; i < KEY_COUNT; i++) {
        if (read_reply(c, &r, d) < 0) goto done;
        int check = expect_integer(c, r, 0);
        reply_free(r);
        r = NULL;
        if (check < 0) goto done;
    }
    rc = 0;
done:
    reply_free(r);
    free(b.data);
    return rc;
}

int main(int argc, char **argv) {
    const char *program = argv[0];
    int bgsave_only = argc > 1 && !strcmp(argv[1], "--bgsave-only");
    argc -= bgsave_only;
    argv += bgsave_only;
    if (argc != 4 || !argv[1][0] || (strcmp(argv[3], "tcp") && strcmp(argv[3], "rdma"))) {
        fprintf(stderr, "Usage: %s host port tcp|rdma (backend configured by runner)\n", program);
        fprintf(stderr, "       %s --bgsave-only isolated-valkey-node port tcp|rdma (writes an RDB; no proxy)\n", program);
        return 2;
    }
    char *end;
    errno = 0;
    long port = strtol(argv[2], &end, 10);
    if (errno || !argv[2][0] || *end || port < 1 || port > 65535) {
        fprintf(stderr, "Invalid port: %s\n", argv[2]);
        return 2;
    }
    target_host = argv[1];
    target_port = (int)port;
    frontend = argv[3];
    use_rdma = !strcmp(frontend, "rdma");
    struct sigaction action = {0};
    action.sa_handler = watchdog;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGALRM, &action, NULL) < 0 || signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
        perror("install signal handlers");
        return 1;
    }
    Connection c = {.fd = -1, .name = "main"};
    const char *connect_item = bgsave_only ? "connect (isolated Valkey node)" : "connect (blocking, no fallback)";
    uint64_t d = begin_item(connect_item, 10000);
    int failed = 0;
    if (use_rdma) {
        struct rlimit limit;
        if (getrlimit(RLIMIT_NOFILE, &limit) < 0)
            fail(&c, "getrlimit: %s", strerror(errno));
        else {
            int fd_limit = limit.rlim_cur == RLIM_INFINITY || limit.rlim_cur > 1048576 ? 1048576 : (int)limit.rlim_cur;
            if (rdma_init(fd_limit) < 0) fail(&c, "rdma_init: errno=%d (%s)", errno, strerror(errno));
        }
    }
    int rc = c.error[0] ? -1 : connection_open(&c, "main", d);
    int connected = rc == 0;
    if (end_item(connect_item, rc, &c) < 0) failed = 1;
    if (bgsave_only) {
        /* BGSAVE is not routed by the proxy. Exercise the upstream assertion on a direct node only. */
        if (!connected) return 1;
        const char *item = "BGSAVE (direct isolated Valkey node)";
        const char *save[] = {"BGSAVE"};
        const char expected[] = "Background saving started";
        d = begin_item(item, 10000);
        rc = command_text(&c, d, 1, save, NULL, '+', expected, sizeof(expected) - 1);
        connection_close(&c);
        return end_item(item, rc, &c) < 0;
    }
    make_keys();
    struct {
        const char *name;
        int (*run)(Connection *, uint64_t);
        unsigned timeout_ms;
    } tests[] = {
        {"PING (proxy local)", test_ping, 10000},
        {"SET/GET (real backend)", test_set_get, 10000},
        {"binary 3MiB+17 SET/GET (full byte comparison)", test_binary, 60000},
        {"4 independent connections: PING + 1 KiB SET/GET + cleanup", test_parallel, 120000u + THREAD_CLEANUP_MS},
        {"pipeline 512 SET + 512 GET (window/credit and ordering)", test_pipeline, 60000},
        {"64 distinct-slot MSET/MGET + DEL aggregation", test_fanout, 30000},
        {"HELLO 3 + RESP3 HGETALL (binary field)", test_resp3, 15000},
        {"same-slot MULTI/EXEC (nested MGET)", test_transaction, 15000},
        {"two-connection RESP3 PubSub (3MiB+17 binary push)", test_pubsub, 45000},
        {"64 reconnects + QUIT delivery/EOF + Linux fd accounting", test_reconnect, 120000},
    };
    for (size_t i = 0; !failed && i < sizeof(tests) / sizeof(tests[0]); i++) {
        c.error[0] = 0;
        d = begin_item(tests[i].name, tests[i].timeout_ms);
        rc = tests[i].run(&c, d);
        if (end_item(tests[i].name, rc, &c) < 0) failed = 1;
    }
    d = begin_item("close + cleanup own PID keys", 30000);
    connection_close(&c);
    if (connected) {
        Connection cleanup;
        rc = connection_open(&cleanup, "cleanup", d);
        if (!rc) rc = cleanup_keys(&cleanup, d);
        connection_close(&cleanup);
        if (end_item("close + cleanup own PID keys", rc, &cleanup) < 0) {
            failed = 1;
            fprintf(stderr, "Cleanup incomplete; only this run's keys are affected, e.g. %s\n", keys[0]);
        }
    } else {
        alarm(0);
        printf("[frontend=%s] SKIP key cleanup: no command connection established\n", frontend);
    }
    printf("[frontend=%s backend=runner-config] %s; transport-write-calls=%llu short-writes=%llu\n", frontend,
           failed ? "FAILED (remaining items not claimed)" : "ALL PASS", (unsigned long long)write_calls,
           (unsigned long long)short_writes);
    return failed ? 1 : 0;
}
