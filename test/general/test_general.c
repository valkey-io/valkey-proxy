#include "test_common.h"
#include <time.h>
#include <limits.h>

typedef struct {
    int ok;
    const char *label;
} _GnRes;
#define _GN_MAX 512

#undef CHECK
#define CHECK(cond, _lbl, pass, fail) \
    do {                              \
        int _ok = !!(cond);           \
        if (_ok)                      \
            (*(pass))++;              \
        else                          \
            (*(fail))++;              \
        if (_ntr < _GN_MAX) {         \
            _tr[_ntr].ok = _ok;       \
            _tr[_ntr].label = (_lbl); \
            _ntr++;                   \
        }                             \
    } while (0)

/* Read one SLOWLOG GET entry [id, timestamp, duration, args, addr, name].
 * Stores the timestamp in *ts. Returns 1 if one of the args equals key,
 * 0 if not, -1 on a malformed entry. */
static int read_slowlog_entry(int fd, long long *ts, const char *key) {
    char t[512];
    resp_next_str(fd, t, sizeof(t));
    if (t[0] != '*') return -1;
    int nel = atoi(t + 1);
    if (nel < 4) return -1;
    resp_next_str(fd, t, sizeof(t)); /* id */
    resp_next_str(fd, t, sizeof(t)); /* timestamp */
    if (t[0] != ':') return -1;
    *ts = atoll(t + 1);
    resp_next_str(fd, t, sizeof(t)); /* duration */
    resp_next_str(fd, t, sizeof(t)); /* args header */
    if (t[0] != '*') return -1;
    int nargs = atoi(t + 1), found = 0;
    for (int i = 0; i < nargs; i++) {
        resp_next_str(fd, t, sizeof(t));
        if (strcmp(t, key) == 0) found = 1;
    }
    for (int i = 4; i < nel; i++) resp_skip_reply(fd); /* addr, name */
    return found;
}

/* SET key to a len-byte value, streamed in chunks (resp_send_raw() caps a
 * whole command at 128KB). Returns the reply's first token in out. */
static char *send_big_set(int fd, const char *key, size_t len, char *out, int outsz) {
    char hdr[256], chunk[65536];
    int hl = snprintf(hdr, sizeof(hdr), "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%zu\r\n", (int)strlen(key), key, len);
    memset(chunk, 'x', sizeof(chunk));
    int ok = write(fd, hdr, (size_t)hl) == hl;
    for (size_t rem = len; ok && rem > 0;) {
        size_t c = rem < sizeof(chunk) ? rem : sizeof(chunk);
        ssize_t n = write(fd, chunk, c);
        if (n <= 0)
            ok = 0;
        else
            rem -= (size_t)n;
    }
    if (ok) ok = write(fd, "\r\n", 2) == 2;
    if (!ok) {
        snprintf(out, outsz, "(send-error)");
        return NULL;
    }
    return resp_next_str(fd, out, outsz);
}

/* The distinct backend addresses ("ip:port") the proxy has pools for, read
 * from the "_normal:addr=" lines of PROXY POOLS. Returns how many were found
 * (at most max), or -1 on error. */
static int pools_backend_addrs(int fd, char addrs[][64], int max) {
    const int cap = 1 << 20;
    char *buf = malloc((size_t)cap);
    if (!buf) return -1;
    int n = resp_send_raw_reply(fd, buf, cap, 2, "PROXY", "POOLS");
    if (n <= 0 || buf[0] != '$') {
        free(buf);
        return -1;
    }
    int cnt = 0;
    static const char tag[] = "_normal:addr=";
    for (char *p = strstr(buf, tag); p && cnt < max; p = strstr(p + 1, tag)) {
        char a[64];
        if (sscanf(p + sizeof(tag) - 1, "%63[^,\r\n]", a) != 1) continue;
        int dup = 0;
        for (int i = 0; i < cnt; i++)
            if (!strcmp(addrs[i], a)) dup = 1;
        if (!dup) snprintf(addrs[cnt++], 64, "%s", a);
    }
    free(buf);
    return cnt;
}

/* Runs one command directly against the backend at addr ("ip:port") and
 * returns its reply's first token in out (see resp_next_str()), or NULL if
 * the backend can't be reached. CONFIG GET's *2 reply is reduced to its
 * value. */
static char *backend_cmd(const char *addr, char *out, int outsz, int argc, const char **args) {
    char host[64];
    int port;
    if (sscanf(addr, "%63[^:]:%d", host, &port) != 2) return NULL;
    int bfd = proxy_connect(host, port);
    if (bfd < 0) return NULL;
    int arglens[16];
    for (int i = 0; i < argc; i++) arglens[i] = (int)strlen(args[i]);
    char *got = resp_send_raw(bfd, argc, args, arglens) == 0 ? resp_next_str(bfd, out, outsz) : NULL;
    if (got && !strcmp(out, "*2")) { /* CONFIG GET name -> [name, value] */
        resp_next_str(bfd, out, outsz);
        got = resp_next_str(bfd, out, outsz);
    }
    close(bfd);
    return got;
}

/* One entry of a HOTKEYS GET reply: hdr is "*6" (RESP2) or "%3" (RESP3). */
typedef struct {
    char key[64];
    long long db, qps;
} HotkeyRow;

/* Parses a raw HOTKEYS GET reply whose entries all start with hdr into rows.
 * Returns the entry count, or -1 if the reply or any entry has another
 * shape. */
static int parse_hotkeys_reply(const char *buf, int len, const char *hdr, HotkeyRow *rows, int max) {
    if (len < 4 || buf[0] != '*') return -1;
    int n = atoi(buf + 1);
    const char *p = strstr(buf, "\r\n");
    if (!p) return -1;
    p += 2;
    char want[16];
    snprintf(want, sizeof(want), "%s\r\n$3\r\nkey\r\n$", hdr);
    for (int i = 0; i < n; i++) {
        if (strncmp(p, want, strlen(want))) return -1;
        p += strlen(want);
        int klen = atoi(p);
        p = strstr(p, "\r\n") + 2;
        HotkeyRow row = {0};
        snprintf(row.key, sizeof(row.key), "%.*s", klen < 63 ? klen : 63, p);
        p += klen + 2;
        if (strncmp(p, "$2\r\ndb\r\n:", 9)) return -1;
        row.db = atoll(p + 9);
        p = strstr(p + 9, "\r\n") + 2;
        if (strncmp(p, "$3\r\nqps\r\n:", 10)) return -1;
        row.qps = atoll(p + 10);
        p = strstr(p + 10, "\r\n") + 2;
        if (i < max) rows[i] = row;
    }
    return p == buf + len ? n : -1;
}

/* Sum every "<field><number>" occurrence in a PROXY POOLS reply. */
static unsigned long long sum_pool_field(const char *s, const char *field) {
    unsigned long long total = 0;
    size_t fl = strlen(field);
    for (const char *p = strstr(s, field); p; p = strstr(p + fl, field)) total += strtoull(p + fl, NULL, 10);
    return total;
}

/* 1 if the proxy has closed fd (read sees EOF within 3 seconds). */
static int peer_closed(int fd) {
    struct timeval tv = {3, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    char buf[256];
    for (;;) {
        ssize_t n = read(fd, buf, sizeof(buf));
        if (n == 0) return 1;
        if (n < 0) return 0;
    }
}

/* Sends raw[0..len) on a new connection and reads until the proxy closes
 * it, into out (NUL-terminated). Returns the bytes read, or -1 if the
 * connection was still open after 3 seconds (or on any other error). */
static int send_read_to_eof(const char *host, int port, const char *raw, char *out, int cap) {
    int fd = proxy_connect(host, port);
    if (fd < 0) return -1;
    struct timeval tv = {3, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    int len = (int)strlen(raw), n = 0;
    if (write_all(fd, raw, (size_t)len) < 0) {
        close(fd);
        return -1;
    }
    for (;;) {
        if (n >= cap - 1) break;
        ssize_t got = read(fd, out + n, (size_t)(cap - 1 - n));
        if (got == 0) {
            out[n] = '\0';
            close(fd);
            return n;
        }
        if (got < 0) break;
        n += (int)got;
    }
    close(fd);
    return -1;
}

void run_general_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== General Tests ===\n");

    int fd = proxy_connect(host, port);
    if (fd < 0) {
        printf("  [FAIL] Cannot connect to proxy at %s:%d\n", host, port);
        (*fail)++;
        return;
    }

    char r[512];
    long long dbsize_before, dbsize_after;
    _GnRes _tr[_GN_MAX];
    int _ntr = 0;

    /* ── DEL ─────────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:del", "val");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:del");
    CHECK(strcmp(r, ":1") == 0, "DEL: existing key returns 1", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:del");
    CHECK(strcmp(r, ":0") == 0, "DEL: non-existent key returns 0", pass, fail);

    /* DEL with 3 keys across different slots (fan-out)
     * tc:gn:del:k1 → slot 4251, k2 → 8440, k3 → 12505 */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:del:k1", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:del:k2", "v2");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:del:k3", "v3");
    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    dbsize_before = atoll(r + 1);
    proxy_cmd(fd, r, sizeof(r), 4, "DEL", "tc:gn:del:k1", "tc:gn:del:k2", "tc:gn:del:k3");
    CHECK(strcmp(r, ":3") == 0, "DEL 3-key: all 3 exist across slots returns 3", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    dbsize_after = atoll(r + 1);
    CHECK(dbsize_before - dbsize_after == 3, "DEL 3-key: DBSIZE decreases by 3 after deletion", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:del:k1", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:del:k2", "v2");
    /* tc:gn:del:k3 intentionally not set */
    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    dbsize_before = atoll(r + 1);
    proxy_cmd(fd, r, sizeof(r), 4, "DEL", "tc:gn:del:k1", "tc:gn:del:k2", "tc:gn:del:k3");
    CHECK(strcmp(r, ":2") == 0, "DEL 3-key: 2 exist, 1 missing returns 2", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    dbsize_after = atoll(r + 1);
    CHECK(dbsize_before - dbsize_after == 2, "DEL 3-key: DBSIZE decreases by 2 after partial deletion", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 4, "DEL", "tc:gn:del:k1", "tc:gn:del:k2", "tc:gn:del:k3");
    CHECK(strcmp(r, ":0") == 0, "DEL 3-key: none exist returns 0", pass, fail);

    /* ── DBSIZE ──────────────────────────────────────────────────────── */
    /* DBSIZE fans out to all master nodes and sums the results */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:dbsz:k1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:dbsz:k2");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:dbsz:k3");

    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    CHECK(r[0] == ':', "DBSIZE: returns integer", pass, fail);
    dbsize_before = atoll(r + 1);

    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:dbsz:k1", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:dbsz:k2", "v2");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:dbsz:k3", "v3");
    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    dbsize_after = atoll(r + 1);
    CHECK(dbsize_after - dbsize_before == 3, "DBSIZE: increases by 3 after 3 SETs", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 4, "DEL", "tc:gn:dbsz:k1", "tc:gn:dbsz:k2", "tc:gn:dbsz:k3");
    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    dbsize_after = atoll(r + 1);
    CHECK(dbsize_after == dbsize_before, "DBSIZE: returns to original count after DEL", pass, fail);

    /* ── EXISTS ──────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:exists", "val");
    proxy_cmd(fd, r, sizeof(r), 2, "EXISTS", "tc:gn:exists");
    CHECK(strcmp(r, ":1") == 0, "EXISTS: existing key returns 1", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "EXISTS", "tc:gn:noexist");
    CHECK(strcmp(r, ":0") == 0, "EXISTS: non-existent key returns 0", pass, fail);

    /* EXISTS with 3 keys across different slots (fan-out)
     * tc:gn:ex:a → slot 3383 (node 0), d → slot 7570 (node 1), b → slot 15700 (node 2) */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ex:a", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ex:d", "v2");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ex:b", "v3");
    proxy_cmd(fd, r, sizeof(r), 4, "EXISTS", "tc:gn:ex:a", "tc:gn:ex:d", "tc:gn:ex:b");
    CHECK(strcmp(r, ":3") == 0, "EXISTS 3-key: all 3 exist across slots returns 3", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ex:a");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ex:d");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ex:b");
    proxy_cmd(fd, r, sizeof(r), 4, "EXISTS", "tc:gn:ex:a", "tc:gn:ex:d", "tc:gn:ex:b");
    CHECK(strcmp(r, ":0") == 0, "EXISTS 3-key: none exist returns 0", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ex:a", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ex:d", "v2");
    /* tc:gn:ex:b intentionally not set */
    proxy_cmd(fd, r, sizeof(r), 4, "EXISTS", "tc:gn:ex:a", "tc:gn:ex:d", "tc:gn:ex:b");
    CHECK(strcmp(r, ":2") == 0, "EXISTS 3-key: 2 exist, 1 missing returns 2", pass, fail);

    /* EXISTS counts each occurrence of the same key separately */
    proxy_cmd(fd, r, sizeof(r), 4, "EXISTS", "tc:gn:ex:a", "tc:gn:ex:a", "tc:gn:ex:a");
    CHECK(strcmp(r, ":3") == 0, "EXISTS 3-key: same key repeated 3x returns 3", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ex:a");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ex:d");

    /* ── EXPIRE ──────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:expire", "val");
    proxy_cmd(fd, r, sizeof(r), 3, "EXPIRE", "tc:gn:expire", "100");
    CHECK(strcmp(r, ":1") == 0, "EXPIRE: set expiry returns 1", pass, fail);

    /* ── EXPIREAT ─────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:expireat", "val");
    {
        char ts_str[32];
        snprintf(ts_str, sizeof(ts_str), "%lld", (long long)time(NULL) + 300);
        proxy_cmd(fd, r, sizeof(r), 3, "EXPIREAT", "tc:gn:expireat", ts_str);
        CHECK(strcmp(r, ":1") == 0, "EXPIREAT: set expiry at timestamp returns 1", pass, fail);
    }

    /* ── EXPIRETIME ───────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:expiretime", "val");
    {
        long long ts = (long long)time(NULL) + 500;
        char ts_str[32], expect[32];
        snprintf(ts_str, sizeof(ts_str), "%lld", ts);
        snprintf(expect, sizeof(expect), ":%lld", ts);
        proxy_cmd(fd, r, sizeof(r), 3, "EXPIREAT", "tc:gn:expiretime", ts_str);
        proxy_cmd(fd, r, sizeof(r), 2, "EXPIRETIME", "tc:gn:expiretime");
        CHECK(strcmp(r, expect) == 0, "EXPIRETIME: returns the set expiry timestamp", pass, fail);
    }

    /* ── TTL ─────────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 5, "SET", "tc:gn:ttl", "val", "EX", "100");
    proxy_cmd(fd, r, sizeof(r), 2, "TTL", "tc:gn:ttl");
    {
        long long v = atoll(r + 1);
        CHECK(r[0] == ':' && v > 0 && v <= 100, "TTL: returns value in (0, 100]", pass, fail);
    }

    /* ── PTTL ────────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 5, "SET", "tc:gn:pttl", "val", "PX", "100000");
    proxy_cmd(fd, r, sizeof(r), 2, "PTTL", "tc:gn:pttl");
    {
        long long v = atoll(r + 1);
        CHECK(r[0] == ':' && v > 0 && v <= 100000, "PTTL: returns value in (0, 100000]", pass, fail);
    }

    /* ── PERSIST ─────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 5, "SET", "tc:gn:persist", "val", "EX", "100");
    proxy_cmd(fd, r, sizeof(r), 2, "PERSIST", "tc:gn:persist");
    CHECK(strcmp(r, ":1") == 0, "PERSIST: removes expiry returns 1", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "TTL", "tc:gn:persist");
    CHECK(strcmp(r, ":-1") == 0, "PERSIST: TTL after persist is -1", pass, fail);

    /* ── PEXPIRE ─────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:pexpire", "val");
    proxy_cmd(fd, r, sizeof(r), 3, "PEXPIRE", "tc:gn:pexpire", "100000");
    CHECK(strcmp(r, ":1") == 0, "PEXPIRE: set expiry returns 1", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "PTTL", "tc:gn:pexpire");
    {
        long long v = atoll(r + 1);
        CHECK(r[0] == ':' && v > 0 && v <= 100000, "PEXPIRE: PTTL in (0, 100000]", pass, fail);
    }

    /* ── PEXPIREAT ───────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:pexpireat", "val");
    {
        char ts_str[32];
        snprintf(ts_str, sizeof(ts_str), "%lld", ((long long)time(NULL) + 300) * 1000LL);
        proxy_cmd(fd, r, sizeof(r), 3, "PEXPIREAT", "tc:gn:pexpireat", ts_str);
        CHECK(strcmp(r, ":1") == 0, "PEXPIREAT: set expiry at ms-timestamp returns 1", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 2, "PTTL", "tc:gn:pexpireat");
    {
        long long v = atoll(r + 1);
        CHECK(r[0] == ':' && v > 0 && v <= 300000, "PEXPIREAT: PTTL in (0, 300000]", pass, fail);
    }

    /* ── PEXPIRETIME ─────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:pexpiretime", "val");
    {
        long long ts_ms = ((long long)time(NULL) + 500) * 1000LL;
        char ts_str[32], expect[32];
        snprintf(ts_str, sizeof(ts_str), "%lld", ts_ms);
        snprintf(expect, sizeof(expect), ":%lld", ts_ms);
        proxy_cmd(fd, r, sizeof(r), 3, "PEXPIREAT", "tc:gn:pexpiretime", ts_str);
        proxy_cmd(fd, r, sizeof(r), 2, "PEXPIRETIME", "tc:gn:pexpiretime");
        CHECK(strcmp(r, expect) == 0, "PEXPIRETIME: returns the set ms-expiry timestamp", pass, fail);
    }

    /* ── TYPE ────────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:type", "val");
    proxy_cmd(fd, r, sizeof(r), 2, "TYPE", "tc:gn:type");
    CHECK(strcmp(r, "+string") == 0, "TYPE: string key returns +string", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "TYPE", "tc:gn:noexist");
    CHECK(strcmp(r, "+none") == 0, "TYPE: non-existent key returns +none", pass, fail);

    /* ── RENAME (same slot) ──────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rn}src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rn}dst");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "{tc:gn:rn}src", "rn_val");
    proxy_cmd(fd, r, sizeof(r), 3, "RENAME", "{tc:gn:rn}src", "{tc:gn:rn}dst");
    CHECK(strcmp(r, "+OK") == 0, "RENAME: same-slot returns +OK", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "GET", "{tc:gn:rn}dst");
    CHECK(strcmp(r, "rn_val") == 0, "RENAME: renamed key has correct value", pass, fail);

    /* ── RENAME (cross-slot, should return CROSSSLOT error) ──────────
     * tc:cs:foo → slot 4418,  tc:cs:bar → slot 11537  (verified via CRC16)
     */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:cs:foo", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "RENAME", "tc:cs:foo", "tc:cs:bar");
    CHECK(strncmp(r, "-CROSSSLOT", 10) == 0, "RENAME: cross-slot returns CROSSSLOT error", pass, fail);

    /* ── RENAMENX (same slot) ────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rnx}src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rnx}dst");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "{tc:gn:rnx}src", "rnx_val");
    proxy_cmd(fd, r, sizeof(r), 3, "RENAMENX", "{tc:gn:rnx}src", "{tc:gn:rnx}dst");
    CHECK(strcmp(r, ":1") == 0, "RENAMENX: same-slot, to non-existent dst returns 1", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "SET", "{tc:gn:rnx}src2", "v");
    proxy_cmd(fd, r, sizeof(r), 3, "RENAMENX", "{tc:gn:rnx}src2", "{tc:gn:rnx}dst");
    CHECK(strcmp(r, ":0") == 0, "RENAMENX: same-slot, to existing dst returns 0", pass, fail);

    /* ── RENAMENX (cross-slot, should return CROSSSLOT error) ────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:cs:foo", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "RENAMENX", "tc:cs:foo", "tc:cs:bar");
    CHECK(strncmp(r, "-CROSSSLOT", 10) == 0, "RENAMENX: cross-slot returns CROSSSLOT error", pass, fail);

    /* ── COPY (same slot) ────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:cp}src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:cp}dst");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "{tc:gn:cp}src", "cp_val");
    proxy_cmd(fd, r, sizeof(r), 3, "COPY", "{tc:gn:cp}src", "{tc:gn:cp}dst");
    CHECK(strcmp(r, ":1") == 0, "COPY: same-slot returns 1 on success", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "GET", "{tc:gn:cp}dst");
    CHECK(strcmp(r, "cp_val") == 0, "COPY: destination has correct value", pass, fail);

    /* ── COPY (cross-slot, should return CROSSSLOT error) ────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:cs:foo", "v1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:cs:bar");
    proxy_cmd(fd, r, sizeof(r), 3, "COPY", "tc:cs:foo", "tc:cs:bar");
    CHECK(strncmp(r, "-CROSSSLOT", 10) == 0, "COPY: cross-slot returns CROSSSLOT error", pass, fail);

    /* ── DUMP / RESTORE ──────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:dump:src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:dump:dst");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:dump:src", "hello_restore");

    {
        char dump_buf[4096];
        resp_send(fd, 2, "DUMP", "tc:gn:dump:src");
        int dump_len = resp_next_binary(fd, dump_buf, sizeof(dump_buf));
        CHECK(dump_len > 0, "DUMP: returns binary serialized data", pass, fail);

        if (dump_len > 0) {
            const char *args[] = {"RESTORE", "tc:gn:dump:dst", "0", dump_buf};
            int lens[] = {7, 14, 1, dump_len};
            resp_send_raw(fd, 4, args, lens);
            resp_next_str(fd, r, sizeof(r));
            CHECK(strcmp(r, "+OK") == 0, "RESTORE: restores key successfully", pass, fail);

            proxy_cmd(fd, r, sizeof(r), 2, "GET", "tc:gn:dump:dst");
            CHECK(strcmp(r, "hello_restore") == 0, "RESTORE: GET after restore returns original value", pass, fail);
        }
    }

    /* ── OBJECT ─────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:obj", "hello");

    proxy_cmd(fd, r, sizeof(r), 3, "OBJECT", "ENCODING", "tc:gn:obj");
    CHECK(r[0] != '-', "OBJECT ENCODING: returns encoding (not an error)", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "OBJECT", "REFCOUNT", "tc:gn:obj");
    CHECK(r[0] == ':', "OBJECT REFCOUNT: returns integer refcount", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "OBJECT", "IDLETIME", "tc:gn:obj");
    CHECK(r[0] == ':', "OBJECT IDLETIME: returns integer idle seconds", pass, fail);

    /* FREQ requires LFU maxmemory-policy; Valkey returns -ERR if not configured */
    proxy_cmd(fd, r, sizeof(r), 3, "OBJECT", "FREQ", "tc:gn:obj");
    CHECK(r[0] == ':' || r[0] == '-', "OBJECT FREQ: proxy routes correctly (integer or Valkey error)", pass, fail);

    /* OBJECT HELP has no key — routed to first master */
    resp_send(fd, 2, "OBJECT", "HELP");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "OBJECT HELP: returns non-empty help array", pass, fail);
    {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_next_str(fd, r, sizeof(r));
    }

    /* ── MEMORY USAGE ────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "MEMORY", "USAGE", "tc:gn:obj");
    CHECK(r[0] == ':', "MEMORY USAGE: returns integer byte size", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 5, "MEMORY", "USAGE", "tc:gn:obj", "SAMPLES", "5");
    CHECK(r[0] == ':', "MEMORY USAGE with SAMPLES: returns integer byte size", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "MEMORY", "DOCTOR");
    CHECK(r[0] == '-', "MEMORY DOCTOR: unsupported subcommand returns error", pass, fail);

    /* ── TOUCH ───────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:touch", "val");
    proxy_cmd(fd, r, sizeof(r), 2, "TOUCH", "tc:gn:touch");
    CHECK(strcmp(r, ":1") == 0, "TOUCH: existing key returns 1", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "TOUCH", "tc:gn:noexist");
    CHECK(strcmp(r, ":0") == 0, "TOUCH: non-existent key returns 0", pass, fail);

    /* TOUCH multi-node fan-out: keys span all 3 cluster nodes
     * tc:gn:touch:k1 → slot 1840 (Node 0), k2 → slot 14163 (Node 2), k3 → slot 10098 (Node 1) */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:touch:k1", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:touch:k2", "v2");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:touch:k3", "v3");
    proxy_cmd(fd, r, sizeof(r), 4, "TOUCH", "tc:gn:touch:k1", "tc:gn:touch:k2", "tc:gn:touch:k3");
    CHECK(strcmp(r, ":3") == 0, "TOUCH multi-node: 3 keys on nodes 0/1/2 returns 3", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 4, "TOUCH", "tc:gn:touch:k1", "tc:gn:touch:k2", "tc:gn:noexist");
    CHECK(strcmp(r, ":2") == 0, "TOUCH multi-node: 2 exist 1 missing returns 2", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:touch:k1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:touch:k2");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:touch:k3");

    /* ── UNLINK ──────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:unlink", "val");
    proxy_cmd(fd, r, sizeof(r), 2, "UNLINK", "tc:gn:unlink");
    CHECK(strcmp(r, ":1") == 0, "UNLINK: existing key returns 1", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "UNLINK", "tc:gn:noexist");
    CHECK(strcmp(r, ":0") == 0, "UNLINK: non-existent key returns 0", pass, fail);

    /* UNLINK with 3 keys across different slots (fan-out) */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ul:k1", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ul:k2", "v2");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ul:k3", "v3");
    proxy_cmd(fd, r, sizeof(r), 4, "UNLINK", "tc:gn:ul:k1", "tc:gn:ul:k2", "tc:gn:ul:k3");
    CHECK(strcmp(r, ":3") == 0, "UNLINK 3-key: all 3 exist returns 3", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 4, "UNLINK", "tc:gn:ul:k1", "tc:gn:ul:k2", "tc:gn:ul:k3");
    CHECK(strcmp(r, ":0") == 0, "UNLINK 3-key: none exist returns 0", pass, fail);

    /* UNLINK multi-node fan-out: keys span all 3 cluster nodes
     * tc:gn:ul:nd0 → slot 14192 (Node 2), nd1 → slot 10065 (Node 1), nd3 → slot 1811 (Node 0) */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ul:nd0", "v0");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ul:nd1", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:ul:nd3", "v3");
    proxy_cmd(fd, r, sizeof(r), 4, "UNLINK", "tc:gn:ul:nd0", "tc:gn:ul:nd1", "tc:gn:ul:nd3");
    CHECK(strcmp(r, ":3") == 0, "UNLINK multi-node: 3 keys on nodes 0/1/2 returns 3", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 4, "UNLINK", "tc:gn:ul:nd0", "tc:gn:ul:nd1", "tc:gn:ul:nd3");
    CHECK(strcmp(r, ":0") == 0, "UNLINK multi-node: none exist returns 0", pass, fail);

    /* ── SORT ────────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:sort");
    proxy_cmd(fd, r, sizeof(r), 2, "SORT", "tc:gn:sort");
    CHECK(strcmp(r, "*0") == 0, "SORT: non-existent key returns empty array", pass, fail);

    /* ── SORT_RO ─────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:sort_ro");
    proxy_cmd(fd, r, sizeof(r), 2, "SORT_RO", "tc:gn:sort_ro");
    CHECK(strcmp(r, "*0") == 0, "SORT_RO: non-existent key returns empty array", pass, fail);

    /* ── SCAN multi-node ─────────────────────────────────────────────── */
    /* tc:gn:scan:nd0 → slot 13662 (Node 2), nd1 → slot 9599 (Node 1), nd2 → slot 5404 (Node 0) */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:scan:nd0", "sv0");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:scan:nd1", "sv1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:scan:nd2", "sv2");
    {
        int has_nd0 = 0, has_nd1 = 0, has_nd2 = 0;
        char scan_cursor[512] = "0";
        do {
            resp_send(fd, 6, "SCAN", scan_cursor, "MATCH", "tc:gn:scan:*", "COUNT", "100");
            resp_next_str(fd, r, sizeof(r));                     /* *2 */
            resp_next_str(fd, scan_cursor, sizeof(scan_cursor)); /* cursor */
            resp_next_str(fd, r, sizeof(r));                     /* *N */
            int n = atoi(r + 1);
            for (int i = 0; i < n; i++) {
                resp_next_str(fd, r, sizeof(r));
                if (strcmp(r, "tc:gn:scan:nd0") == 0) has_nd0 = 1;
                if (strcmp(r, "tc:gn:scan:nd1") == 0) has_nd1 = 1;
                if (strcmp(r, "tc:gn:scan:nd2") == 0) has_nd2 = 1;
            }
        } while (strcmp(scan_cursor, "0") != 0);
        CHECK(has_nd0, "SCAN multi-node: nd0 (Node2 slot 13662) returned", pass, fail);
        CHECK(has_nd1, "SCAN multi-node: nd1 (Node1 slot 9599) returned", pass, fail);
        CHECK(has_nd2, "SCAN multi-node: nd2 (Node0 slot 5404) returned", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:scan:nd0");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:scan:nd1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:scan:nd2");

    /* SCAN backend errors must be relayed, not folded into an empty page */
    proxy_cmd(fd, r, sizeof(r), 4, "SCAN", "0", "TYPE", "123");
    CHECK(strcmp(r, "-ERR unknown type name '123'") == 0, "SCAN TYPE unknown: returns ERR unknown type name '123'",
          pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "SCAN", "-1");
    CHECK(strcmp(r, "-ERR invalid cursor") == 0, "SCAN cursor -1: returns ERR invalid cursor", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "SCAN", "abc-xyz");
    CHECK(strcmp(r, "-ERR invalid cursor") == 0, "SCAN cursor non-numeric: returns ERR invalid cursor", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 4, "SCAN", "0", "COUNT", "abc");
    CHECK(r[0] == '-' && strstr(r, "not an integer") != NULL, "SCAN COUNT non-integer: returns ERR not an integer",
          pass, fail);

    /* ── KEYS ────────────────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:keys:alpha", "1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:keys:beta", "2");

    resp_send(fd, 2, "KEYS", "tc:gn:keys:*");
    resp_next_str(fd, r, sizeof(r)); /* "*N" header */
    {
        int n = atoi(r + 1);
        int has_alpha = resp_array_contains(fd, n, "tc:gn:keys:alpha");
        CHECK(has_alpha, "KEYS: pattern matches tc:gn:keys:alpha", pass, fail);
    }

    resp_send(fd, 2, "KEYS", "tc:gn:keys:*");
    resp_next_str(fd, r, sizeof(r));
    {
        int n = atoi(r + 1);
        int has_beta = resp_array_contains(fd, n, "tc:gn:keys:beta");
        CHECK(has_beta, "KEYS: pattern matches tc:gn:keys:beta", pass, fail);
    }

    /* ── KEYS multi-node fan-out ─────────────────────────────────────── */
    /* Insert one key per cluster node to verify fan-out aggregation:
     * tc:gn:keys:nd0  → slot 1523  (Node 0: slots 0–5460)
     * tc:gn:keys:nd1  → slot 5586  (Node 1: slots 5461–10922)
     * tc:gn:keys:nd2x → slot 11216 (Node 2: slots 10923–16383) */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:keys:nd0", "v0");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:keys:nd1", "v1");
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:keys:nd2x", "v2");

    resp_send(fd, 2, "KEYS", "tc:gn:keys:nd*");
    resp_next_str(fd, r, sizeof(r));
    {
        int n = atoi(r + 1);
        int has_nd0 = resp_array_contains(fd, n, "tc:gn:keys:nd0");
        CHECK(has_nd0, "KEYS multi-node: nd0 (Node0 slot 1523) returned", pass, fail);
    }

    resp_send(fd, 2, "KEYS", "tc:gn:keys:nd*");
    resp_next_str(fd, r, sizeof(r));
    {
        int n = atoi(r + 1);
        int has_nd1 = resp_array_contains(fd, n, "tc:gn:keys:nd1");
        CHECK(has_nd1, "KEYS multi-node: nd1 (Node1 slot 5586) returned", pass, fail);
    }

    resp_send(fd, 2, "KEYS", "tc:gn:keys:nd*");
    resp_next_str(fd, r, sizeof(r));
    {
        int n = atoi(r + 1);
        int has_nd2x = resp_array_contains(fd, n, "tc:gn:keys:nd2x");
        CHECK(has_nd2x, "KEYS multi-node: nd2x (Node2 slot 11216) returned", pass, fail);
    }

    /* ── SLOWLOG ─────────────────────────────────────────────────────── */
    /* SLOWLOG HELP has no key — routed to a single master node */
    resp_send(fd, 2, "SLOWLOG", "HELP");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "SLOWLOG HELP: returns non-empty help array", pass, fail);
    {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_next_str(fd, r, sizeof(r));
    }

    /* SLOWLOG RESET fans out to all master nodes, replies +OK */
    proxy_cmd(fd, r, sizeof(r), 2, "SLOWLOG", "RESET");
    CHECK(strcmp(r, "+OK") == 0, "SLOWLOG RESET: returns +OK", pass, fail);

    /* SLOWLOG LEN fans out to all master nodes and sums counts;
     * right after RESET the sum across all nodes must be 0 */
    proxy_cmd(fd, r, sizeof(r), 2, "SLOWLOG", "LEN");
    CHECK(strcmp(r, ":0") == 0, "SLOWLOG LEN: returns 0 immediately after RESET", pass, fail);

    /* SLOWLOG GET [count] fans out to all master nodes and merges the
     * entries newest first; right after RESET every form is an empty array */
    proxy_cmd(fd, r, sizeof(r), 2, "SLOWLOG", "GET");
    CHECK(strcmp(r, "*0") == 0, "SLOWLOG GET: returns empty array after RESET", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "SLOWLOG", "GET", "5");
    CHECK(strcmp(r, "*0") == 0, "SLOWLOG GET 5: returns empty array after RESET", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "SLOWLOG", "GET", "-1");
    CHECK(strcmp(r, "*0") == 0, "SLOWLOG GET -1: returns empty array after RESET", pass, fail);

    /* An invalid count is rejected by the backend and relayed verbatim */
    proxy_cmd(fd, r, sizeof(r), 3, "SLOWLOG", "GET", "-2");
    CHECK(r[0] == '-', "SLOWLOG GET -2: relays backend error", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "SLOWLOG", "GET", "abc");
    CHECK(r[0] == '-', "SLOWLOG GET abc: relays backend error", pass, fail);

    /* SLOWLOG GET merge across nodes: a ~20ms Lua busy loop (os.clock(),
     * since TIME is cached inside a script) exceeds the
     * default slowlog-log-slower-than (10000us), so each EVAL leaves one
     * entry on the node owning its key. Node 0 → Node 1 → Node 2, >1s apart
     * so the (second-resolution) timestamps are strictly increasing. */
    {
        const char *busy = "local s=os.clock() repeat until os.clock()-s >= 0.02 return 1";
        proxy_cmd(fd, r, sizeof(r), 2, "SLOWLOG", "RESET");
        proxy_cmd(fd, r, sizeof(r), 4, "EVAL", busy, "1", "tc:gn:touch:k1"); /* Node 0 */
        usleep(1100000);
        proxy_cmd(fd, r, sizeof(r), 4, "EVAL", busy, "1", "tc:gn:touch:k3"); /* Node 1 */
        usleep(1100000);
        proxy_cmd(fd, r, sizeof(r), 4, "EVAL", busy, "1", "tc:gn:touch:k2"); /* Node 2 */

        proxy_cmd(fd, r, sizeof(r), 2, "SLOWLOG", "LEN");
        long long len = atoll(r + 1);
        CHECK(r[0] == ':' && len >= 3, "SLOWLOG LEN: sums entries from all 3 nodes (>= 3)", pass, fail);

        /* GET -1: every entry, merged newest first */
        proxy_cmd(fd, r, sizeof(r), 3, "SLOWLOG", "GET", "-1");
        int n = r[0] == '*' ? atoi(r + 1) : -1;
        CHECK(n == len, "SLOWLOG GET -1: entry count equals SLOWLOG LEN", pass, fail);
        int ordered = n > 0;
        long long prev = LLONG_MAX, ts = 0;
        for (int i = 0; i < n; i++) {
            if (read_slowlog_entry(fd, &ts, "") < 0 || ts > prev) ordered = 0;
            prev = ts;
        }
        CHECK(ordered, "SLOWLOG GET -1: merged entries ordered newest first", pass, fail);

        /* GET 2: truncated to the two newest entries, Node 2 then Node 1 */
        proxy_cmd(fd, r, sizeof(r), 3, "SLOWLOG", "GET", "2");
        n = r[0] == '*' ? atoi(r + 1) : -1;
        CHECK(n == 2, "SLOWLOG GET 2: truncated to 2 entries", pass, fail);
        int first = 0, second = 0;
        if (n == 2) {
            first = read_slowlog_entry(fd, &ts, "tc:gn:touch:k2");
            second = read_slowlog_entry(fd, &ts, "tc:gn:touch:k3");
        } else {
            for (int i = 0; i < n; i++) resp_skip_reply(fd);
        }
        CHECK(first == 1 && second == 1, "SLOWLOG GET 2: newest entries are Node 2's then Node 1's EVAL", pass, fail);

        proxy_cmd(fd, r, sizeof(r), 3, "SLOWLOG", "GET", "0");
        CHECK(strcmp(r, "*0") == 0, "SLOWLOG GET 0: returns empty array", pass, fail);

        proxy_cmd(fd, r, sizeof(r), 2, "SLOWLOG", "RESET");
    }

    /* ── COMMANDLOG ──────────────────────────────────────────────────── */
    /* COMMANDLOG HELP has no key — routed to a single master node */
    resp_send(fd, 2, "COMMANDLOG", "HELP");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "COMMANDLOG HELP: returns non-empty help array", pass, fail);
    {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_next_str(fd, r, sizeof(r));
    }

    /* COMMANDLOG RESET/LEN take a required type argument: slow, large-request,
     * large-reply. Each fans out to all master nodes. */
    {
        const char *types[] = {"slow", "large-request", "large-reply"};
        for (int i = 0; i < 3; i++) {
            proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "RESET", types[i]);
            CHECK(strcmp(r, "+OK") == 0, "COMMANDLOG RESET: returns +OK", pass, fail);

            proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "LEN", types[i]);
            CHECK(strcmp(r, ":0") == 0, "COMMANDLOG LEN: returns 0 immediately after RESET", pass, fail);
        }
    }

    /* An invalid type is rejected by the backend and relayed verbatim,
     * not silently aggregated into a number or +OK */
    proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "LEN", "foo");
    CHECK(r[0] == '-', "COMMANDLOG LEN: invalid type relays backend error", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "RESET", "foo");
    CHECK(r[0] == '-', "COMMANDLOG RESET: invalid type relays backend error", pass, fail);

    /* COMMANDLOG GET <count> slow — same busy-loop EVALs as the SLOWLOG GET
     * test: Node 0 → Node 1 → Node 2, >1s apart, merged newest first. */
    {
        const char *busy = "local s=os.clock() repeat until os.clock()-s >= 0.02 return 1";
        proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "RESET", "slow");
        proxy_cmd(fd, r, sizeof(r), 4, "EVAL", busy, "1", "tc:gn:touch:k1"); /* Node 0 */
        usleep(1100000);
        proxy_cmd(fd, r, sizeof(r), 4, "EVAL", busy, "1", "tc:gn:touch:k3"); /* Node 1 */
        usleep(1100000);
        proxy_cmd(fd, r, sizeof(r), 4, "EVAL", busy, "1", "tc:gn:touch:k2"); /* Node 2 */

        proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "LEN", "slow");
        long long len = atoll(r + 1);
        CHECK(r[0] == ':' && len >= 3, "COMMANDLOG LEN slow: sums entries from all 3 nodes (>= 3)", pass, fail);

        proxy_cmd(fd, r, sizeof(r), 4, "COMMANDLOG", "GET", "-1", "slow");
        int n = r[0] == '*' ? atoi(r + 1) : -1;
        CHECK(n == len, "COMMANDLOG GET -1 slow: entry count equals COMMANDLOG LEN", pass, fail);
        int ordered = n > 0;
        long long prev = LLONG_MAX, ts = 0;
        for (int i = 0; i < n; i++) {
            if (read_slowlog_entry(fd, &ts, "") < 0 || ts > prev) ordered = 0;
            prev = ts;
        }
        CHECK(ordered, "COMMANDLOG GET -1 slow: merged entries ordered newest first", pass, fail);

        proxy_cmd(fd, r, sizeof(r), 4, "COMMANDLOG", "GET", "2", "slow");
        n = r[0] == '*' ? atoi(r + 1) : -1;
        CHECK(n == 2, "COMMANDLOG GET 2 slow: truncated to 2 entries", pass, fail);
        int first = 0, second = 0;
        if (n == 2) {
            first = read_slowlog_entry(fd, &ts, "tc:gn:touch:k2");
            second = read_slowlog_entry(fd, &ts, "tc:gn:touch:k3");
        } else {
            for (int i = 0; i < n; i++) resp_skip_reply(fd);
        }
        CHECK(first == 1 && second == 1, "COMMANDLOG GET 2 slow: newest entries are Node 2's then Node 1's EVAL", pass,
              fail);

        proxy_cmd(fd, r, sizeof(r), 4, "COMMANDLOG", "GET", "0", "slow");
        CHECK(strcmp(r, "*0") == 0, "COMMANDLOG GET 0 slow: returns empty array", pass, fail);
    }

    /* COMMANDLOG GET large-request / large-reply: a 2MB SET and GET on
     * Node 0 and Node 1 exceed the default 1MB thresholds. */
    {
        const size_t big_len = 2 * 1024 * 1024;
        proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "RESET", "large-request");
        proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "RESET", "large-reply");
        send_big_set(fd, "tc:gn:cl:big0", big_len, r, sizeof(r));
        send_big_set(fd, "tc:gn:cl:big1", big_len, r, sizeof(r));
        proxy_cmd(fd, r, sizeof(r), 2, "GET", "tc:gn:cl:big0"); /* 2MB reply, overflow discarded */
        proxy_cmd(fd, r, sizeof(r), 2, "GET", "tc:gn:cl:big1");

        proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "LEN", "large-request");
        long long len = atoll(r + 1);
        CHECK(r[0] == ':' && len >= 2, "COMMANDLOG LEN large-request: >= 2 after two 2MB SETs", pass, fail);

        proxy_cmd(fd, r, sizeof(r), 4, "COMMANDLOG", "GET", "1", "large-request");
        int n = r[0] == '*' ? atoi(r + 1) : -1;
        CHECK(n == 1, "COMMANDLOG GET 1 large-request: truncated to 1 entry", pass, fail);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);

        proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "LEN", "large-reply");
        len = atoll(r + 1);
        CHECK(r[0] == ':' && len >= 2, "COMMANDLOG LEN large-reply: >= 2 after two 2MB GETs", pass, fail);

        proxy_cmd(fd, r, sizeof(r), 4, "COMMANDLOG", "GET", "-1", "large-reply");
        n = r[0] == '*' ? atoi(r + 1) : -1;
        CHECK(n == len, "COMMANDLOG GET -1 large-reply: entry count equals COMMANDLOG LEN", pass, fail);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);

        proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:cl:big0");
        proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:cl:big1");
    }

    /* Invalid type / count / arity are rejected by the backend and relayed */
    proxy_cmd(fd, r, sizeof(r), 4, "COMMANDLOG", "GET", "5", "foo");
    CHECK(r[0] == '-', "COMMANDLOG GET: invalid type relays backend error", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 4, "COMMANDLOG", "GET", "abc", "slow");
    CHECK(r[0] == '-', "COMMANDLOG GET: invalid count relays backend error", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "GET", "5");
    CHECK(r[0] == '-', "COMMANDLOG GET: missing type relays backend error", pass, fail);

    {
        const char *types[] = {"slow", "large-request", "large-reply"};
        for (int i = 0; i < 3; i++) proxy_cmd(fd, r, sizeof(r), 3, "COMMANDLOG", "RESET", types[i]);
    }

    /* ── HOTKEYS ─────────────────────────────────────────────────────── */
    /* HOTKEYS HELP has no key — routed to a single master node */
    resp_send(fd, 2, "HOTKEYS", "HELP");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "HOTKEYS HELP: returns non-empty help array", pass, fail);
    {
        int n = r[0] == '*' ? atoi(r + 1) : 0;
        for (int i = 0; i < n; i++) resp_next_str(fd, r, sizeof(r));
    }
    resp_send(fd, 2, "hotkeys", "help");
    resp_next_str(fd, r, sizeof(r));
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "hotkeys help: subcommand is case-insensitive", pass, fail);
    {
        int n = r[0] == '*' ? atoi(r + 1) : 0;
        for (int i = 0; i < n; i++) resp_next_str(fd, r, sizeof(r));
    }

    /* HOTKEYS RESET fans out to all master nodes, replies +OK; GET right
     * after it has nothing to report on any node. */
    proxy_cmd(fd, r, sizeof(r), 2, "HOTKEYS", "RESET");
    CHECK(strcmp(r, "+OK") == 0, "HOTKEYS RESET: returns +OK", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "HOTKEYS", "GET");
    CHECK(strcmp(r, "*0") == 0, "HOTKEYS GET: returns empty array after RESET", pass, fail);

    /* GET/RESET are forwarded verbatim: the backend's arity error is relayed */
    proxy_cmd(fd, r, sizeof(r), 3, "HOTKEYS", "GET", "10");
    CHECK(r[0] == '-' && strstr(r, "hotkeys|get"), "HOTKEYS GET 10: relays backend arity error", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 3, "HOTKEYS", "RESET", "x");
    CHECK(r[0] == '-' && strstr(r, "hotkeys|reset"), "HOTKEYS RESET x: relays backend arity error", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 1, "HOTKEYS");
    CHECK(strstr(r, "missing HOTKEYS subcommand") != NULL, "HOTKEYS: missing subcommand error", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "HOTKEYS", "NOSUCH");
    CHECK(strstr(r, "unknown HOTKEYS subcommand") != NULL, "HOTKEYS NOSUCH: unknown subcommand error", pass, fail);

    /* HOTKEYS GET merge across nodes. Detection is off by default
     * (hotkeys-top-k 0), and CONFIG doesn't go through the proxy, so it is
     * turned on directly on every backend PROXY POOLS lists, then restored.
     * The three keys share a hash tag with tc:gn:touch:k1/k3/k2, which live on
     * Node 0/1/2 (see the SLOWLOG test above), and are read 3:2:1 so their
     * qps orders them Node 0, Node 1, Node 2. */
    {
        static const char *params[] = {"hotkeys-top-k", "hotkeys-sampling-percentage", "hotkeys-window-seconds"};
        static const char *on[] = {"32", "100", "1"};
        char addrs[16][64], orig[16][3][32];
        int naddr = pools_backend_addrs(fd, addrs, 16), set = 0, ok = naddr > 0;
        for (int i = 0; ok && i < naddr; i++)
            for (int j = 0; ok && j < 3; j++) {
                const char *get[] = {"CONFIG", "GET", params[j]};
                ok = backend_cmd(addrs[i], orig[i][j], sizeof(orig[i][j]), 3, get) && orig[i][j][0] != '-' &&
                     orig[i][j][0] != '*';
            }
        for (; ok && set < naddr; set++) {
            const char *cs[] = {"CONFIG", "SET", params[0], on[0], params[1], on[1], params[2], on[2]};
            ok = backend_cmd(addrs[set], r, sizeof(r), 8, cs) && !strcmp(r, "+OK");
        }

        if (!ok) {
            printf("  [SKIP] HOTKEYS GET merge (backends not directly reachable, or older than Valkey 9.2)\n");
        } else {
            const char *keys[3] = {"{tc:gn:touch:k1}:hot", "{tc:gn:touch:k3}:hot", "{tc:gn:touch:k2}:hot"};
            /* >2 windows of traffic, so the last completed one is all load */
            struct timespec t0, t1;
            clock_gettime(CLOCK_MONOTONIC, &t0);
            do {
                for (int k = 0; k < 3; k++)
                    for (int rep = 0; rep < 3 - k; rep++) proxy_cmd(fd, r, sizeof(r), 2, "GET", keys[k]);
                clock_gettime(CLOCK_MONOTONIC, &t1);
            } while ((t1.tv_sec - t0.tv_sec) * 1000 + (t1.tv_nsec - t0.tv_nsec) / 1000000 < 2300);

            const int cap = 1 << 16;
            char *raw = malloc((size_t)cap);
            HotkeyRow rows[64];
            int len = raw ? resp_send_raw_reply(fd, raw, cap, 2, "HOTKEYS", "GET") : -1;
            int n = len > 0 ? parse_hotkeys_reply(raw, len, "*6", rows, 64) : -1;
            CHECK(n >= 3, "HOTKEYS GET: every entry is a *6 key/db/qps array", pass, fail);
            int ordered = n > 0, pos[3] = {-1, -1, -1};
            for (int i = 0; i < n && i < 64; i++) {
                if (i > 0 && rows[i].qps > rows[i - 1].qps) ordered = 0;
                for (int k = 0; k < 3; k++)
                    if (!strcmp(rows[i].key, keys[k]) && rows[i].db == 0) pos[k] = i;
            }
            CHECK(ordered, "HOTKEYS GET: merged entries ordered by qps descending", pass, fail);
            CHECK(pos[0] >= 0 && pos[1] >= 0 && pos[2] >= 0, "HOTKEYS GET: has the hot key of each of the 3 nodes",
                  pass, fail);
            CHECK(pos[0] >= 0 && pos[0] < pos[1] && pos[1] < pos[2],
                  "HOTKEYS GET: keys from different nodes ordered by their qps", pass, fail);

            /* RESP3: each entry is a %3 map */
            int fd3 = proxy_connect(host, port);
            if (fd3 >= 0 && raw) resp_send_raw_reply(fd3, raw, cap, 2, "HELLO", "3");
            len = fd3 >= 0 && raw ? resp_send_raw_reply(fd3, raw, cap, 2, "HOTKEYS", "GET") : -1;
            n = len > 0 ? parse_hotkeys_reply(raw, len, "%3", rows, 64) : -1;
            CHECK(n >= 3, "HOTKEYS GET (RESP3): every entry is a %3 key/db/qps map", pass, fail);
            if (fd3 >= 0) close(fd3);
            free(raw);

            proxy_cmd(fd, r, sizeof(r), 2, "HOTKEYS", "RESET");
            CHECK(strcmp(r, "+OK") == 0, "HOTKEYS RESET: +OK with detection on", pass, fail);
            proxy_cmd(fd, r, sizeof(r), 2, "HOTKEYS", "GET");
            CHECK(strcmp(r, "*0") == 0, "HOTKEYS GET: empty again after RESET", pass, fail);
        }

        /* restore every backend that was changed */
        for (int i = 0; i < set; i++) {
            const char *cs[] = {"CONFIG", "SET", params[0], orig[i][0], params[1], orig[i][1], params[2], orig[i][2]};
            backend_cmd(addrs[i], r, sizeof(r), 8, cs);
        }
    }

    /* ── TIME ────────────────────────────────────────────────────────── */
    /* TIME is answered directly by the proxy without contacting a backend
     * node; it returns a 2-element array: unix seconds and microseconds */
    resp_send(fd, 1, "TIME");
    resp_next_str(fd, r, sizeof(r)); /* *2 header */
    CHECK(strcmp(r, "*2") == 0, "TIME: returns a 2-element array", pass, fail);
    {
        char sec[64], usec[64];
        resp_next_str(fd, sec, sizeof(sec));
        resp_next_str(fd, usec, sizeof(usec));
        long long sv = atoll(sec), uv = atoll(usec);
        CHECK(sv > 1700000000LL, "TIME: seconds look like a plausible unix timestamp", pass, fail);
        CHECK(uv >= 0 && uv < 1000000LL, "TIME: microseconds is in [0, 1000000)", pass, fail);
    }

    /* ── PING ────────────────────────────────────────────────────────── */
    /* PING is answered directly by the proxy without contacting a backend
     * node; with no argument it returns +PONG, with an argument it echoes
     * the argument back as a bulk string */
    /* 
    proxy_cmd(fd, r, sizeof(r), 1, "PING");
    CHECK(strcmp(r, "+PONG") == 0, "PING: no-arg returns +PONG", pass, fail);

    resp_send(fd, 2, "PING", "hello");
    resp_next_str(fd, r, sizeof(r));
    CHECK(strcmp(r, "$5") == 0, "PING hello: returns bulk string header", pass, fail);
    resp_next_str(fd, r, sizeof(r));
    CHECK(strcmp(r, "hello") == 0, "PING hello: echoes the message back", pass, fail);
    */
    /* ── ECHO ────────────────────────────────────────────────────────── */
    /* ECHO is answered directly by the proxy without contacting a backend
     * node; it echoes the given message back as a bulk string */
    /* 
    resp_send(fd, 2, "ECHO", "hello world");
    resp_next_str(fd, r, sizeof(r));
    CHECK(strcmp(r, "$11") == 0, "ECHO: returns bulk string header", pass, fail);
    resp_next_str(fd, r, sizeof(r));
    CHECK(strcmp(r, "hello world") == 0, "ECHO: echoes the message back", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 1, "ECHO");
    CHECK(r[0] == '-', "ECHO: missing argument returns an error", pass, fail);
    */
    /* End a full input buffer partway through SET, then put a GET and an
     * inline command behind it. Reading PONG first forces a split request. */
    {
        char first[16384];
        const char partial[] = "\r\n*3\r\n$3\r\nSET\r\n$12\r\ntc:gn:cursor\r\n$8\r\nabc";
        memset(first, ' ', sizeof(first));
        memcpy(first, "PING", 4);
        memcpy(first + sizeof(first) - (sizeof(partial) - 1), partial, sizeof(partial) - 1);
        const char rest[] = "defgh\r\n*2\r\n$3\r\nGET\r\n$12\r\ntc:gn:cursor\r\nECHO 'after SET'\r\n";
        int pipeline_fd = proxy_connect(host, port);
        struct timeval timeout = {3, 0};
        int ok = pipeline_fd >= 0 && setsockopt(pipeline_fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
                 write_all(pipeline_fd, first, sizeof(first)) == 0 && resp_next_str(pipeline_fd, r, sizeof(r)) &&
                 !strcmp(r, "+PONG") && write_all(pipeline_fd, rest, sizeof(rest) - 1) == 0 &&
                 resp_next_str(pipeline_fd, r, sizeof(r)) && !strcmp(r, "+OK") &&
                 resp_next_str(pipeline_fd, r, sizeof(r)) && !strcmp(r, "abcdefgh") &&
                 resp_next_str(pipeline_fd, r, sizeof(r)) && !strcmp(r, "after SET");
        if (pipeline_fd >= 0) close(pipeline_fd);
        CHECK(ok, "pipeline: split SET retains its key and value, then GET and inline ECHO reply in order", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:cursor");
    }

    /* Each ECHO must wait for the preceding multiplexed command. Both
     * forms are retried before any subsequent buffered command can run. */
    {
        const char pipeline[] = "SET tc:gn:cursor v\r\n*2\r\n$4\r\nECHO\r\n$4\r\nresp\r\n"
                                "GET tc:gn:cursor\r\nECHO 'inline reply'\r\nPING\r\nQUIT\r\n";
        const char replies[] = "+OK\r\n$4\r\nresp\r\n$1\r\nv\r\n$12\r\ninline reply\r\n+PONG\r\n+OK\r\n";
        int n = send_read_to_eof(host, port, pipeline, r, sizeof(r));
        CHECK(n == (int)sizeof(replies) - 1 && !memcmp(r, replies, sizeof(replies) - 1),
              "pipeline: RESP and inline commands retry in order behind multiplexed requests", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:cursor");
    }

    /* Cross the header boundary while buffering or discarding the body.
     * PING is already on the wire when the final body bytes are read. */
    {
        enum { payload_len = 20000 };
        char pipeline[payload_len + 128];
        const char *commands[] = {"MSET", "UNSUPPORTED"};
        const char *expected[] = {"+OK\r\n+PONG\r\n+OK\r\n", "-ERR unsupport command\r\n+PONG\r\n+OK\r\n"};
        for (int i = 0; i < 2; i++) {
            int off = snprintf(pipeline, sizeof(pipeline), "*3\r\n$%zu\r\n%s\r\n$12\r\ntc:gn:cursor\r\n$%d\r\n",
                               strlen(commands[i]), commands[i], payload_len);
            memset(pipeline + off, 'v', payload_len);
            memcpy(pipeline + off + payload_len, "\r\nPING\r\nQUIT\r\n", sizeof("\r\nPING\r\nQUIT\r\n"));
            int n = send_read_to_eof(host, port, pipeline, r, sizeof(r));
            CHECK(n == (int)strlen(expected[i]) && !strcmp(r, expected[i]),
                  i == 0 ? "pipeline: PING follows a large buffered MSET" : "pipeline: PING follows a discarded body",
                  pass, fail);
        }
        proxy_cmd(fd, r, sizeof(r), 2, "STRLEN", "tc:gn:cursor");
        CHECK(!strcmp(r, ":20000"), "pipeline: large MSET stores the whole value", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:cursor");
    }

    /* ── RANDOMKEY ───────────────────────────────────────────────────── */
    /* ensure at least one key exists, then verify no error response */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:randkey:seed", "exists");
    proxy_cmd(fd, r, sizeof(r), 1, "RANDOMKEY");
    CHECK(r[0] != '-', "RANDOMKEY: returns key or nil (not an error)", pass, fail);

    /* ── LOLWUT ──────────────────────────────────────────────────────── */
    /* LOLWUT has no key — routed to a single arbitrary master node */
    proxy_cmd(fd, r, sizeof(r), 1, "LOLWUT");
    CHECK(r[0] != '-', "LOLWUT: returns a reply (not an error)", pass, fail);

    {
        char keys[512][24], values[512][16];
        const char *args[1025];
        int arglens[1025];
        const int counts[] = {1, 256, 257, 512};
        for (int layout = 0; layout < 3; layout++) {
            for (int c = 0; c < 4; c++) {
                int nkeys = counts[c];
                args[0] = "MSET";
                arglens[0] = 4;
                for (int i = 0; i < nkeys; i++) {
                    if (layout == 2)
                        snprintf(keys[i], sizeof(keys[i]), "{b%c}%d", i % 7 < 4 ? 'a' : i % 7 < 6 ? 'b' : 'c', i);
                    else
                        snprintf(keys[i], sizeof(keys[i]), layout == 1 ? "{fk}:%d" : "fk:%d", i);
                    snprintf(values[i], sizeof(values[i]), "v%d", i);
                    args[i * 2 + 1] = keys[i];
                    arglens[i * 2 + 1] = (int)strlen(keys[i]);
                    args[i * 2 + 2] = values[i];
                    arglens[i * 2 + 2] = (int)strlen(values[i]);
                }
                resp_send_raw(fd, nkeys * 2 + 1, args, arglens);
                resp_next_str(fd, r, sizeof(r));
                CHECK(strcmp(r, "+OK") == 0, "MSET key counts 1/256/257/512: succeeds without truncation", pass, fail);

                args[0] = "MGET";
                arglens[0] = 4;
                for (int i = 0; i < nkeys; i++) {
                    args[i + 1] = keys[i];
                    arglens[i + 1] = (int)strlen(keys[i]);
                }
                resp_send_raw(fd, nkeys + 1, args, arglens);
                resp_send(fd, 2, "GET", keys[nkeys - 1]);
                resp_next_str(fd, r, sizeof(r));
                int returned = r[0] == '*' ? atoi(r + 1) : 0;
                int ordered = returned == nkeys;
                for (int i = 0; i < returned; i++) {
                    resp_next_str(fd, r, sizeof(r));
                    if (i >= nkeys || strcmp(r, values[i]) != 0) ordered = 0;
                }
                CHECK(ordered, "MGET key counts 1/256/257/512: all values retain request order", pass, fail);
                resp_next_str(fd, r, sizeof(r));
                CHECK(strcmp(r, values[nkeys - 1]) == 0, "MSET key counts 1/256/257/512: last key is stored", pass, fail);

                if (nkeys == 512) {
                    args[0] = "MGET";
                    arglens[0] = 4;
                    for (int i = 0; i < 1024; i++) {
                        args[i + 1] = keys[i % nkeys];
                        arglens[i + 1] = (int)strlen(keys[i % nkeys]);
                    }
                    resp_send_raw(fd, 1025, args, arglens);
                    resp_next_str(fd, r, sizeof(r));
                    returned = r[0] == '*' ? atoi(r + 1) : 0;
                    ordered = returned == 1024;
                    for (int i = 0; i < returned; i++) {
                        resp_next_str(fd, r, sizeof(r));
                        if (strcmp(r, values[i % nkeys]) != 0) ordered = 0;
                    }
                    CHECK(ordered, "MGET 1024 keys: duplicate keys retain every result and position", pass, fail);
                }

                for (int i = 0; i < nkeys; i++) {
                    args[i + 1] = keys[i];
                    arglens[i + 1] = (int)strlen(keys[i]);
                }
                const char *commands[] = {"EXISTS", "TOUCH", "DEL"};
                for (int i = 0; i < 3; i++) {
                    args[0] = commands[i];
                    arglens[0] = (int)strlen(commands[i]);
                    resp_send_raw(fd, nkeys + 1, args, arglens);
                    resp_next_str(fd, r, sizeof(r));
                    CHECK(r[0] == ':' && atoi(r + 1) == nkeys,
                          "EXISTS/TOUCH/DEL key counts 1/256/257/512: include every key", pass, fail);
                }
                args[0] = "MSET";
                arglens[0] = 4;
                for (int i = 0; i < nkeys; i++) {
                    args[i * 2 + 1] = keys[i];
                    arglens[i * 2 + 1] = (int)strlen(keys[i]);
                    args[i * 2 + 2] = values[i];
                    arglens[i * 2 + 2] = (int)strlen(values[i]);
                }
                resp_send_raw(fd, nkeys * 2 + 1, args, arglens);
                resp_next_str(fd, r, sizeof(r));
                CHECK(strcmp(r, "+OK") == 0, "MSET key counts 1/256/257/512: recreates every key", pass, fail);
                args[0] = "UNLINK";
                arglens[0] = 6;
                for (int i = 0; i < nkeys; i++) {
                    args[i + 1] = keys[i];
                    arglens[i + 1] = (int)strlen(keys[i]);
                }
                resp_send_raw(fd, nkeys + 1, args, arglens);
                resp_next_str(fd, r, sizeof(r));
                CHECK(r[0] == ':' && atoi(r + 1) == nkeys,
                      "UNLINK key counts 1/256/257/512: removes every key", pass, fail);
            }
        }
        proxy_cmd(fd, r, sizeof(r), 13, "MSET",
                  "{fb:a}:repeat", "1", "{fb:b}:repeat", "2", "{fb:a}:repeat", "3",
                  "{fb:c}:repeat", "4", "{fb:b}:repeat", "5", "{fb:a}:repeat", "6");
        CHECK(strcmp(r, "+OK") == 0, "MSET interleaved slots: duplicate keys succeed", pass, fail);
        resp_send(fd, 5, "MGET", "{fb:a}:repeat", "{fb:b}:repeat", "{fb:c}:repeat", "{fb:a}:repeat");
        resp_next_str(fd, r, sizeof(r));
        int returned = r[0] == '*' ? atoi(r + 1) : 0;
        int ordered = returned == 4;
        const char *expected[] = {"6", "5", "4", "6"};
        for (int i = 0; i < returned; i++) {
            if (!resp_next_str(fd, r, sizeof(r)) || i >= 4 || strcmp(r, expected[i]) != 0) ordered = 0;
        }
        CHECK(ordered, "MSET interleaved slots: last duplicate value wins and MGET preserves order", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "DEL", "{fb:a}:repeat", "{fb:b}:repeat", "{fb:c}:repeat");

        args[0] = "MSETEX";
        arglens[0] = 6;
        args[1] = "257";
        arglens[1] = 3;
        for (int i = 0; i < 257; i++) {
            snprintf(keys[i], sizeof(keys[i]), "{fe}:%d", i);
            args[i * 2 + 2] = keys[i];
            arglens[i * 2 + 2] = (int)strlen(keys[i]);
            args[i * 2 + 3] = "value";
            arglens[i * 2 + 3] = 5;
        }
        args[516] = "EX";
        arglens[516] = 2;
        args[517] = "60";
        arglens[517] = 2;
        resp_send_raw(fd, 518, args, arglens);
        resp_next_str(fd, r, sizeof(r));
        CHECK(strcmp(r, ":1") == 0, "MSETEX 257 keys: succeeds without truncation", pass, fail);
        int all_stored = 1;
        for (int i = 0; i < 257; i++) {
            proxy_cmd(fd, r, sizeof(r), 2, "GET", keys[i]);
            if (strcmp(r, "value") != 0) all_stored = 0;
        }
        CHECK(all_stored, "MSETEX 257 keys: every key is stored", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "TTL", keys[256]);
        CHECK(r[0] == ':' && atoi(r + 1) > 0 && atoi(r + 1) <= 60,
              "MSETEX 257 keys: last key receives its TTL", pass, fail);
        args[0] = "DEL";
        arglens[0] = 3;
        for (int i = 0; i < 257; i++) {
            args[i + 1] = keys[i];
            arglens[i + 1] = (int)strlen(keys[i]);
        }
        resp_send_raw(fd, 258, args, arglens);
        resp_next_str(fd, r, sizeof(r));
        CHECK(strcmp(r, ":257") == 0, "MSETEX 257 keys: cleanup removes every key", pass, fail);
    }

    /* ── CLUSTER KEYSLOT ─────────────────────────────────────────────── */
    /* Answered by the proxy with the same CRC16/hashtag rule as Valkey;
     * every other CLUSTER subcommand is still unsupported */
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "KEYSLOT", "somekey");
    CHECK(strcmp(r, ":11058") == 0, "CLUSTER KEYSLOT somekey: returns 11058", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "KEYSLOT", "foo");
    CHECK(strcmp(r, ":12182") == 0, "CLUSTER KEYSLOT foo: returns 12182", pass, fail);
    {
        char a[64], b[64];
        proxy_cmd(fd, a, sizeof(a), 3, "CLUSTER", "KEYSLOT", "{user1000}.following");
        proxy_cmd(fd, b, sizeof(b), 3, "CLUSTER", "KEYSLOT", "{user1000}.followers");
        CHECK(a[0] == ':' && strcmp(a, b) == 0, "CLUSTER KEYSLOT: same hashtag gives the same slot", pass, fail);
        proxy_cmd(fd, a, sizeof(a), 3, "CLUSTER", "KEYSLOT", "user1000");
        proxy_cmd(fd, b, sizeof(b), 3, "CLUSTER", "KEYSLOT", "{user1000}.following");
        CHECK(strcmp(a, b) == 0, "CLUSTER KEYSLOT: hashtag hashes only the tag", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "KEYSLOT", "{}foo");
    CHECK(strcmp(r, ":9500") == 0, "CLUSTER KEYSLOT {}foo: empty hashtag hashes the whole key", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "KEYSLOT", "foo{}{bar}");
    CHECK(strcmp(r, ":8363") == 0, "CLUSTER KEYSLOT: an empty first tag hashes the whole key", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "KEYSLOT", "foo{{bar}}zap");
    CHECK(strcmp(r, ":4015") == 0, "CLUSTER KEYSLOT: nested braces match Valkey", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "KEYSLOT", "foo{bar}{zap}");
    CHECK(strcmp(r, ":5061") == 0, "CLUSTER KEYSLOT: only the first tag is hashed", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "KEYSLOT", "foo{bar");
    CHECK(strcmp(r, ":15278") == 0, "CLUSTER KEYSLOT: an unclosed tag hashes the whole key", pass, fail);
    {
        char keys[6][1024];
        int keylens[] = {511, 512, 1024, 1024, 520, 1024};
        memset(keys, 'x', sizeof(keys));
        memcpy(keys[3] + 600, "{user1000}", 10);
        memcpy(keys[4] + 508, "{user1000}", 10);
        keys[5][100] = '\0';
        memcpy(keys[5] + 600, "{user1000}", 10);
        for (int i = 0; i < 6; i++) {
            const char *mset[] = {"MSET", keys[i], "slot-value"};
            int msetlens[] = {4, keylens[i], 10};
            const char *get[] = {"GET", keys[i]};
            int getlens[] = {3, keylens[i]};
            const char *set[] = {"SET", keys[i], "updated"};
            int setlens[] = {3, keylens[i], 7};
            const char *mget[] = {"MGET", keys[i], keys[i]};
            int mgetlens[] = {4, keylens[i], keylens[i]};
            resp_send_raw(fd, 3, mset, msetlens);
            resp_send_raw(fd, 2, get, getlens);
            resp_send_raw(fd, 3, set, setlens);
            resp_send_raw(fd, 3, mget, mgetlens);
            resp_next_str(fd, r, sizeof(r));
            CHECK(strcmp(r, "+OK") == 0, "slot routing: MSET accepts the complete key", pass, fail);
            resp_next_str(fd, r, sizeof(r));
            CHECK(strcmp(r, "slot-value") == 0, "slot routing: GET agrees with MSET in a pipeline", pass, fail);
            resp_next_str(fd, r, sizeof(r));
            CHECK(strcmp(r, "+OK") == 0, "slot routing: SET accepts the complete key", pass, fail);
            read_raw_reply(fd, r, sizeof(r));
            CHECK(strcmp(r, "*2\r\n$7\r\nupdated\r\n$7\r\nupdated\r\n") == 0,
                  "slot routing: MGET agrees with SET in a pipeline", pass, fail);

            const char *memory[] = {"MEMORY", "uSaGe", keys[i]};
            int memorylens[] = {6, 5, keylens[i]};
            resp_send_raw(fd, 3, memory, memorylens);
            resp_next_str(fd, r, sizeof(r));
            CHECK(r[0] == ':' && atoll(r + 1) > 0, "slot routing: MEMORY USAGE hashes the complete key", pass, fail);
            const char *object[] = {"OBJECT", "ENCODING", keys[i]};
            int objectlens[] = {6, 8, keylens[i]};
            resp_send_raw(fd, 3, object, objectlens);
            resp_next_str(fd, r, sizeof(r));
            CHECK(strcmp(r, "embstr") == 0 || strcmp(r, "raw") == 0,
                  "slot routing: OBJECT ENCODING hashes the complete key", pass, fail);

            const char *del[] = {"DEL", keys[i]};
            int dellens[] = {3, keylens[i]};
            resp_send_raw(fd, 2, del, dellens);
            resp_next_str(fd, r, sizeof(r));
            const char *xadd[] = {"XADD", keys[i], "*", "field", "value"};
            int xaddlens[] = {4, keylens[i], 1, 5, 5};
            resp_send_raw(fd, 5, xadd, xaddlens);
            resp_next_str(fd, r, sizeof(r));
            CHECK(r[0] != '-' && strchr(r, '-') != NULL, "slot routing: XADD hashes the complete key", pass, fail);
            const char *xgroup[] = {"XGROUP", "CREATE", keys[i], "tc-slot-group", "0"};
            int xgrouplens[] = {6, 6, keylens[i], 13, 1};
            resp_send_raw(fd, 5, xgroup, xgrouplens);
            resp_next_str(fd, r, sizeof(r));
            CHECK(strcmp(r, "+OK") == 0, "slot routing: XGROUP hashes the complete key", pass, fail);
            const char *xinfo[] = {"XINFO", "GROUPS", keys[i]};
            int xinfolens[] = {5, 6, keylens[i]};
            resp_send_raw(fd, 3, xinfo, xinfolens);
            read_raw_reply(fd, r, sizeof(r));
            CHECK(strncmp(r, "*1\r\n", 4) == 0 && strstr(r, "tc-slot-group") != NULL,
                  "slot routing: XINFO hashes the complete key", pass, fail);
            resp_send_raw(fd, 2, del, dellens);
            resp_next_str(fd, r, sizeof(r));
        }
        const char *help_commands[] = {"OBJECT", "XGROUP", "XINFO"};
        char help[8192];
        for (int i = 0; i < 3; i++) {
            resp_send(fd, 2, help_commands[i], "hElP");
            CHECK(read_raw_reply(fd, help, sizeof(help)) > 0 && help[0] == '*',
                  "slot routing: HELP remains case-insensitive", pass, fail);
        }
    }
    proxy_cmd(fd, r, sizeof(r), 3, "cluster", "keyslot", "foo");
    CHECK(strcmp(r, ":12182") == 0, "CLUSTER KEYSLOT: case-insensitive", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "CLUSTER", "KEYSLOT");
    CHECK(r[0] == '-', "CLUSTER KEYSLOT: missing key returns an error", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 4, "CLUSTER", "KEYSLOT", "a", "b");
    CHECK(r[0] == '-', "CLUSTER KEYSLOT: extra argument returns an error", pass, fail);
    /* CLUSTER SLOTS: forwarded to one master, backend reply relayed as-is */
    {
        static char slots[65536];
        int n = resp_send_raw_reply(fd, slots, sizeof(slots), 2, "CLUSTER", "SLOTS");
        CHECK(n > 0 && slots[0] == '*' && strncmp(slots, "*0\r\n", 4) != 0, "CLUSTER SLOTS: returns a non-empty array",
              pass, fail);
        CHECK(n > 0 && strstr(slots, ":0\r\n") && strstr(slots, ":16383\r\n"),
              "CLUSTER SLOTS: covers slot 0 and slot 16383", pass, fail);
        n = resp_send_raw_reply(fd, slots, sizeof(slots), 2, "cluster", "slots");
        CHECK(n > 0 && slots[0] == '*', "CLUSTER SLOTS: case-insensitive", pass, fail);
    }
    proxy_cmd(fd, r, sizeof(r), 3, "CLUSTER", "SLOTS", "x");
    CHECK(r[0] == '-', "CLUSTER SLOTS: extra argument returns an error", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "CLUSTER", "NODES");
    CHECK(strstr(r, "unsupport command") != NULL, "CLUSTER NODES: still unsupported", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "CLUSTER", "INFO");
    CHECK(strstr(r, "unsupport command") != NULL, "CLUSTER INFO: still unsupported", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 1, "CLUSTER");
    CHECK(strstr(r, "unsupport command") != NULL, "CLUSTER: no subcommand is unsupported", pass, fail);

    /* ── MODULE LIST ─────────────────────────────────────────────────── */
    /* MODULE LIST has no key — routed to a single arbitrary master node,
     * the raw backend reply is relayed back to the client unchanged */
    resp_send(fd, 2, "MODULE", "LIST");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*', "MODULE LIST: returns an array reply", pass, fail);
    {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── COMMAND HELP ────────────────────────────────────────────────── */
    /* COMMAND HELP has no key — routed to a single arbitrary master node,
     * the raw backend reply is relayed back to the client unchanged */
    resp_send(fd, 2, "COMMAND", "HELP");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*', "COMMAND HELP: returns an array reply", pass, fail);
    {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── COMMAND GETKEYS ─────────────────────────────────────────────── */
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:cmdgetkeys", "val");

    resp_send(fd, 4, "COMMAND", "GETKEYS", "GET", "tc:gn:cmdgetkeys");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*', "COMMAND GETKEYS GET key: returns an array reply", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        int found = resp_array_contains(fd, n, "tc:gn:cmdgetkeys");
        CHECK(found, "COMMAND GETKEYS GET key: array contains the key", pass, fail);
    }

    resp_send(fd, 3, "COMMAND", "GETKEYS", "NOTACOMMAND");
    resp_next_str(fd, r, sizeof(r));
    CHECK(r[0] == '-', "COMMAND GETKEYS: unsupported command returns an error", pass, fail);

    /* ── COMMAND GETKEYSANDFLAGS ─────────────────────────────────────── */
    resp_send(fd, 4, "COMMAND", "GETKEYSANDFLAGS", "GET", "tc:gn:cmdgetkeys");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*', "COMMAND GETKEYSANDFLAGS GET key: returns an array reply", pass, fail);
    {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    resp_send(fd, 3, "COMMAND", "GETKEYSANDFLAGS", "NOTACOMMAND");
    resp_next_str(fd, r, sizeof(r));
    CHECK(r[0] == '-', "COMMAND GETKEYSANDFLAGS: unsupported command returns an error", pass, fail);

    /* ── COMMAND INFO ────────────────────────────────────────────────── */
    /* forwarded to a single arbitrary master node, but the reply is
     * post-processed so it only reflects commands this proxy supports */
    resp_send(fd, 3, "COMMAND", "INFO", "GET");
    resp_next_str(fd, r, sizeof(r)); /* *1 */
    CHECK(strcmp(r, "*1") == 0, "COMMAND INFO GET: returns a single-element array", pass, fail);
    resp_next_str(fd, r, sizeof(r)); /* *N: GET's info sub-array header */
    CHECK(r[0] == '*', "COMMAND INFO GET: element is an array", pass, fail);
    if (r[0] == '*') {
        int sub_n = atoi(r + 1);
        resp_next_str(fd, r, sizeof(r)); /* name field */
        CHECK(strcmp(r, "get") == 0, "COMMAND INFO GET: name field is 'get'", pass, fail);
        for (int i = 1; i < sub_n; i++) resp_skip_reply(fd);
    }

    resp_send(fd, 4, "COMMAND", "INFO", "GET", "NOTACOMMAND");
    resp_next_str(fd, r, sizeof(r)); /* *2 */
    CHECK(strcmp(r, "*2") == 0, "COMMAND INFO GET NOTACOMMAND: returns a two-element array", pass, fail);
    resp_skip_reply(fd);             /* GET's real info array */
    resp_next_str(fd, r, sizeof(r)); /* *-1 for the unsupported name */
    CHECK(strcmp(r, "*-1") == 0, "COMMAND INFO GET NOTACOMMAND: unsupported name is nil", pass, fail);

    resp_send(fd, 3, "COMMAND", "INFO", "NOTACOMMAND");
    resp_next_str(fd, r, sizeof(r)); /* *1 */
    CHECK(strcmp(r, "*1") == 0, "COMMAND INFO NOTACOMMAND: returns a single-element array", pass, fail);
    resp_next_str(fd, r, sizeof(r)); /* *-1 */
    CHECK(strcmp(r, "*-1") == 0, "COMMAND INFO NOTACOMMAND: element is nil", pass, fail);

    resp_send(fd, 2, "COMMAND", "INFO");
    resp_next_str(fd, r, sizeof(r)); /* *N: filtered down to proxy-supported commands */
    CHECK(r[0] == '*', "COMMAND INFO (no args): returns an array reply", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        CHECK(n > 0, "COMMAND INFO (no args): array is non-empty", pass, fail);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── COMMAND DOCS ────────────────────────────────────────────────── */
    /* unlike COMMAND INFO, real Valkey/Redis semantics for DOCS drop an
     * unknown command name from the output entirely rather than emitting
     * nil, so the proxy filters (name, docs) pairs down to what it
     * supports for both the with-args and no-args forms. */
    resp_send(fd, 3, "COMMAND", "DOCS", "GET");
    resp_next_str(fd, r, sizeof(r)); /* *2: [name, docs] for GET */
    CHECK(strcmp(r, "*2") == 0, "COMMAND DOCS GET: returns a two-element array", pass, fail);
    resp_next_str(fd, r, sizeof(r)); /* name field */
    CHECK(strcmp(r, "get") == 0, "COMMAND DOCS GET: name field is 'get'", pass, fail);
    resp_skip_reply(fd); /* GET's docs map */

    resp_send(fd, 4, "COMMAND", "DOCS", "GET", "NOTACOMMAND");
    resp_next_str(fd, r, sizeof(r)); /* *2: NOTACOMMAND dropped, only GET's pair remains */
    CHECK(strcmp(r, "*2") == 0, "COMMAND DOCS GET NOTACOMMAND: unsupported name is dropped, not nil-padded", pass,
          fail);
    resp_skip_reply(fd); /* name */
    resp_skip_reply(fd); /* docs */

    resp_send(fd, 3, "COMMAND", "DOCS", "NOTACOMMAND");
    resp_next_str(fd, r, sizeof(r)); /* *0: nothing left */
    CHECK(strcmp(r, "*0") == 0, "COMMAND DOCS NOTACOMMAND: returns an empty array", pass, fail);

    resp_send(fd, 2, "COMMAND", "DOCS");
    resp_next_str(fd, r, sizeof(r)); /* *2N: filtered down to proxy-supported commands */
    CHECK(r[0] == '*', "COMMAND DOCS (no args): returns an array reply", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        CHECK(n > 0 && n % 2 == 0, "COMMAND DOCS (no args): array is non-empty and even-length", pass, fail);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── only the supported subcommands of CONFIG are listed ─────────── */
    {
        const int cap = 1 << 16;
        char *buf = malloc((size_t)cap);
        int n = buf ? resp_send_raw_reply(fd, buf, cap, 3, "COMMAND", "INFO", "CONFIG") : -1;
        CHECK(n > 0 && strstr(buf, "config|get") && strstr(buf, "config|set") && !strstr(buf, "config|resetstat") &&
                  !strstr(buf, "config|rewrite") && !strstr(buf, "config|help"),
              "COMMAND INFO CONFIG: lists only config|get and config|set", pass, fail);
        n = buf ? resp_send_raw_reply(fd, buf, cap, 3, "COMMAND", "DOCS", "CONFIG") : -1;
        CHECK(n > 0 && strstr(buf, "config|get") && strstr(buf, "config|set") && !strstr(buf, "config|resetstat") &&
                  !strstr(buf, "config|rewrite") && !strstr(buf, "config|help"),
              "COMMAND DOCS CONFIG: lists only config|get and config|set", pass, fail);
        n = buf ? resp_send_raw_reply(fd, buf, cap, 4, "COMMAND", "INFO", "config|get", "config|resetstat") : -1;
        CHECK(n > 0 && !strncmp(buf, "*2\r\n", 4) && strstr(buf, "config|get") && strstr(buf, "*-1\r\n"),
              "COMMAND INFO config|get config|resetstat: the unsupported one is nil", pass, fail);
        n = buf ? resp_send_raw_reply(fd, buf, cap, 3, "COMMAND", "INFO", "CLIENT") : -1;
        CHECK(n > 0 && strstr(buf, "client|kill"), "COMMAND INFO CLIENT: other containers keep every subcommand", pass,
              fail);
        free(buf);
    }

    /* ── COMMAND (no subcommand) ─────────────────────────────────────── */
    /* bare COMMAND has the same reply shape as COMMAND INFO with no args */
    resp_send(fd, 1, "COMMAND");
    resp_next_str(fd, r, sizeof(r)); /* *N: filtered down to proxy-supported commands */
    CHECK(r[0] == '*', "COMMAND (no subcommand): returns an array reply", pass, fail);
    if (r[0] == '*') {
        int n = atoi(r + 1);
        CHECK(n > 0, "COMMAND (no subcommand): array is non-empty", pass, fail);
        for (int i = 0; i < n; i++) resp_skip_reply(fd);
    }

    /* ── COMMAND LIST ────────────────────────────────────────────────── */
    /* forwarded to a single arbitrary master node, but the reply is
     * post-processed so it only lists commands this proxy supports */
    resp_send(fd, 2, "COMMAND", "LIST");
    resp_next_str(fd, r, sizeof(r)); /* *N: filtered down to proxy-supported commands */
    CHECK(r[0] == '*', "COMMAND LIST: returns an array reply", pass, fail);
    int cmd_list_n = 0;
    if (r[0] == '*') {
        cmd_list_n = atoi(r + 1);
        CHECK(cmd_list_n > 0, "COMMAND LIST: array is non-empty", pass, fail);
        CHECK(resp_array_contains(fd, cmd_list_n, "get"), "COMMAND LIST: array contains 'get'", pass, fail);
    }

    /* ── COMMAND COUNT ───────────────────────────────────────────────── */
    /* a COMMAND LIST is sent to a master node on the client's behalf; the
     * reply is the count of names in it that this proxy supports, which
     * must equal the length of the COMMAND LIST array above. */
    resp_send(fd, 2, "COMMAND", "COUNT");
    resp_next_str(fd, r, sizeof(r));
    CHECK(r[0] == ':', "COMMAND COUNT: returns an integer reply", pass, fail);
    if (r[0] == ':') {
        long long n = atoll(r + 1);
        CHECK(n > 0, "COMMAND COUNT: count is positive", pass, fail);
        CHECK(n == cmd_list_n, "COMMAND COUNT: matches COMMAND LIST array length", pass, fail);
    }

    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:cmdgetkeys");

    /* ── CLIENT ──────────────────────────────────────────────────────── */
    /* CLIENT HELP is answered directly by the proxy, no backend round-trip */
    resp_send(fd, 2, "CLIENT", "HELP");
    resp_next_str(fd, r, sizeof(r)); /* *N header */
    CHECK(r[0] == '*' && atoi(r + 1) > 0, "CLIENT HELP: returns non-empty help array", pass, fail);
    {
        int n = atoi(r + 1);
        for (int i = 0; i < n; i++) resp_next_str(fd, r, sizeof(r));
    }

    /* CLIENT ID is assigned once at accept() time: stable across repeated
     * calls on the same connection, and distinct/monotonic across connections */
    {
        long long id1a, id1b, id2;

        proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "ID");
        CHECK(r[0] == ':', "CLIENT ID: returns an integer reply", pass, fail);
        id1a = atoll(r + 1);

        proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "ID");
        id1b = atoll(r + 1);
        CHECK(id1a == id1b, "CLIENT ID: stable across repeated calls on same connection", pass, fail);

        int fd2 = proxy_connect(host, port);
        CHECK(fd2 >= 0, "CLIENT ID: second connection established", pass, fail);
        if (fd2 >= 0) {
            proxy_cmd(fd2, r, sizeof(r), 2, "CLIENT", "ID");
            id2 = atoll(r + 1);
            CHECK(id2 > id1a, "CLIENT ID: a later connection gets a larger id", pass, fail);

            /* CLIENT GETNAME/SETNAME are per-connection state: fd2 must not
             * see anything set on fd */
            proxy_cmd(fd2, r, sizeof(r), 2, "CLIENT", "GETNAME");
            CHECK(strcmp(r, "") == 0, "CLIENT GETNAME: empty on a fresh connection that never called SETNAME", pass,
                  fail);
            close(fd2);
        }
    }

    /* CLIENT GETNAME/SETNAME round-trip */
    proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "") == 0, "CLIENT GETNAME: empty before SETNAME", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "CLIENT", "SETNAME", "tc:gn:myconn");
    CHECK(strcmp(r, "+OK") == 0, "CLIENT SETNAME: returns +OK", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc:gn:myconn") == 0, "CLIENT GETNAME: returns the name set by SETNAME", pass, fail);

    /* names may not contain spaces or newlines */
    proxy_cmd(fd, r, sizeof(r), 3, "CLIENT", "SETNAME", "bad name");
    CHECK(r[0] == '-', "CLIENT SETNAME: name with a space is rejected", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 3, "CLIENT", "SETNAME", "bad\nname");
    CHECK(r[0] == '-', "CLIENT SETNAME: name with a newline is rejected", pass, fail);

    /* a rejected SETNAME must not clobber the previously set name */
    proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "GETNAME");
    CHECK(strcmp(r, "tc:gn:myconn") == 0, "CLIENT GETNAME: unchanged after a rejected SETNAME", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "SETNAME");
    CHECK(r[0] == '-', "CLIENT SETNAME: missing name argument returns an error", pass, fail);

    /* missing/unknown subcommands */
    proxy_cmd(fd, r, sizeof(r), 1, "CLIENT");
    CHECK(r[0] == '-', "CLIENT: missing subcommand returns an error", pass, fail);

    proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "NOSUCHSUBCMD");
    CHECK(r[0] == '-', "CLIENT: unknown subcommand returns an error", pass, fail);

    /* CLIENT INFO: answered locally, one bulk-string line of key=value pairs */
    proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "INFO");
    CHECK(r[0] != '-', "CLIENT INFO: succeeds", pass, fail);
    CHECK(strstr(r, "id=") != NULL, "CLIENT INFO: contains id=", pass, fail);
    CHECK(strstr(r, "fd=") != NULL, "CLIENT INFO: contains fd=", pass, fail);
    CHECK(strstr(r, "addr=") != NULL, "CLIENT INFO: contains addr=", pass, fail);
    CHECK(strstr(r, "laddr=") != NULL, "CLIENT INFO: contains laddr=", pass, fail);
    CHECK(strstr(r, "cmd=client|info") != NULL, "CLIENT INFO: cmd shows client|info", pass, fail);
    CHECK(strstr(r, "multi=-1") != NULL, "CLIENT INFO: multi=-1 outside a transaction", pass, fail);
    CHECK(strstr(r, "watch=0") != NULL, "CLIENT INFO: watch=0 by default", pass, fail);
    CHECK(strstr(r, "sub=0 psub=0 ssub=0") != NULL, "CLIENT INFO: sub/psub/ssub default to 0", pass, fail);
    CHECK(strstr(r, "name=tc:gn:myconn") != NULL, "CLIENT INFO: reflects name set by SETNAME", pass, fail);

    /* CLIENT LIST: the proxy's own clients on every worker, one CLIENT INFO
     * line each */
    {
        static char big[65536];
        int fd3 = proxy_connect(host, port);
        char id3[32] = "-1";
        if (fd3 >= 0) {
            proxy_cmd(fd3, r, sizeof(r), 3, "CLIENT", "SETNAME", "tc:gn:listed");
            proxy_cmd(fd3, r, sizeof(r), 2, "CLIENT", "ID");
            snprintf(id3, sizeof(id3), "%s", r + 1);
        }
        int len = resp_send_raw_reply(fd, big, sizeof(big), 2, "CLIENT", "LIST");
        CHECK(len > 0 && big[0] == '$' && strstr(big, "name=tc:gn:myconn ") && strstr(big, "name=tc:gn:listed ") &&
                  strstr(big, "cmd=client|list"),
              "CLIENT LIST: lists this connection and the others", pass, fail);
        len = resp_send_raw_reply(fd, big, sizeof(big), 4, "CLIENT", "LIST", "ID", id3);
        CHECK(len > 0 && strstr(big, "name=tc:gn:listed ") && !strstr(big, "name=tc:gn:myconn "),
              "CLIENT LIST ID: only the given client", pass, fail);
        len = resp_send_raw_reply(fd, big, sizeof(big), 4, "CLIENT", "LIST", "NAME", "tc:gn:myconn");
        CHECK(len > 0 && strstr(big, "name=tc:gn:myconn ") && !strstr(big, "name=tc:gn:listed "),
              "CLIENT LIST NAME: filters by name", pass, fail);
        len = resp_send_raw_reply(fd, big, sizeof(big), 6, "CLIENT", "LIST", "SKIPME", "yes", "NAME", "tc:gn:myconn");
        CHECK(len > 0 && !strcmp(big, "$0\r\n\r\n"), "CLIENT LIST SKIPME yes: leaves out the caller", pass, fail);
        len = resp_send_raw_reply(fd, big, sizeof(big), 4, "CLIENT", "LIST", "TYPE", "primary");
        CHECK(len > 0 && !strcmp(big, "$0\r\n\r\n"), "CLIENT LIST TYPE primary: empty, the proxy has no replicas", pass,
              fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "LIST", "TYPE", "foo");
        CHECK(strstr(r, "Unknown client type 'foo'") != NULL, "CLIENT LIST TYPE foo: error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "LIST", "IDLE", "0");
        CHECK(strstr(r, "idle should be greater than 0") != NULL, "CLIENT LIST IDLE 0: error", pass, fail);
        /* CR/LF in the echoed type must not split the error into two replies */
        const char *crlf_args[] = {"CLIENT", "LIST", "TYPE", "x\r\n:1"};
        const int crlf_lens[] = {6, 4, 4, 5};
        resp_send_raw(fd, 4, crlf_args, crlf_lens);
        len = read_raw_reply(fd, big, sizeof(big));
        CHECK(len > 0 && !strcmp(big, "-ERR Unknown client type 'x  :1'\r\n"),
              "CLIENT LIST TYPE with CR/LF: one-line error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 1, "PING");
        CHECK(!strcmp(r, "+PONG"), "CLIENT LIST TYPE with CR/LF: next reply still in step", pass, fail);
        /* The last argument arriving in a later read must not be parsed early */
        const char *part1 = "*4\r\n$6\r\nCLIENT\r\n$4\r\nLIST\r\n$4\r\nNAME\r\n$12\r\ntc:gn";
        const char *part2 = ":listed\r\n*1\r\n$4\r\nPING\r\n";
        int ok = write(fd, part1, strlen(part1)) == (ssize_t)strlen(part1);
        usleep(200000);
        ok = ok && write(fd, part2, strlen(part2)) == (ssize_t)strlen(part2);
        len = ok ? read_raw_reply(fd, big, sizeof(big)) : -1;
        CHECK(len > 0 && big[0] == '$' && strstr(big, "name=tc:gn:listed ") && !strstr(big, "name=tc:gn:myconn "),
              "CLIENT LIST split across reads: filters on the whole name", pass, fail);
        len = ok ? read_raw_reply(fd, big, sizeof(big)) : -1;
        CHECK(len > 0 && !strcmp(big, "+PONG\r\n"), "CLIENT LIST split across reads: next reply still in step", pass,
              fail);
        if (fd3 >= 0) close(fd3);
        /* A subscribed client shows flags=P, and FLAGS P finds it */
        int fd5 = proxy_connect(host, port);
        if (fd5 >= 0) {
            proxy_cmd(fd5, r, sizeof(r), 3, "CLIENT", "SETNAME", "tc:gn:subbed");
            resp_send_raw_reply(fd5, big, sizeof(big), 2, "SUBSCRIBE", "tc:gn:clch");
            len = resp_send_raw_reply(fd, big, sizeof(big), 4, "CLIENT", "LIST", "FLAGS", "P");
            CHECK(len > 0 && strstr(big, "name=tc:gn:subbed ") && strstr(big, "flags=P ") &&
                      !strstr(big, "name=tc:gn:myconn "),
                  "CLIENT LIST FLAGS P: the subscribed client, with flags=P", pass, fail);
            /* Its own CLIENT LIST is refused like on Valkey, after the
             * replies already owed */
            const char *pipe3 = "*2\r\n$9\r\nSUBSCRIBE\r\n$11\r\ntc:gn:clch2\r\n*1\r\n$4\r\nPING\r\n"
                                "*2\r\n$6\r\nCLIENT\r\n$4\r\nLIST\r\n";
            int ok5 = write(fd5, pipe3, strlen(pipe3)) == (ssize_t)strlen(pipe3);
            int l1 = ok5 ? read_raw_reply(fd5, big, sizeof(big)) : -1;
            int in_order = l1 > 0 && big[0] == '*' && strstr(big, "tc:gn:clch2");
            l1 = ok5 ? read_raw_reply(fd5, big, sizeof(big)) : -1;
            in_order = in_order && l1 > 0 && strstr(big, "pong");
            l1 = ok5 ? read_raw_reply(fd5, big, sizeof(big)) : -1;
            CHECK(in_order && l1 > 0 && !strncmp(big, "-ERR Can't execute 'client|list'", 32),
                  "CLIENT LIST while subscribed: refused, after the earlier replies", pass, fail);
            close(fd5);
        }
    }

    /* CLIENT KILL: closes the proxy's own clients, on every worker, and
     * leaves its backend connections alone. */
    {
        static char big[65536];
        char myid[32], cmdbuf[128];
        proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "ID");
        snprintf(myid, sizeof(myid), "%s", r + 1);
        /* Enough connections to land on more than one worker. */
        enum { NK = 8 };
        int kfd[NK];
        char kid[NK][32];
        for (int i = 0; i < NK; i++) {
            kfd[i] = proxy_connect(host, port);
            kid[i][0] = '\0';
            if (kfd[i] < 0) continue;
            proxy_cmd(kfd[i], r, sizeof(r), 3, "CLIENT", "SETNAME", i < NK / 2 ? "tc:gn:killa" : "tc:gn:killb");
            proxy_cmd(kfd[i], r, sizeof(r), 2, "CLIENT", "ID");
            snprintf(kid[i], sizeof(kid[i]), "%s", r + 1);
        }
        const int pools_cap = 1 << 20;
        char *pools = malloc((size_t)pools_cap);
        int plen = pools ? resp_send_raw_reply(fd, pools, pools_cap, 2, "PROXY", "POOLS") : -1;
        unsigned long long destroys_before = plen > 0 ? sum_pool_field(pools, "destroys=") : 0;
        unsigned long long open_before = plen > 0 ? sum_pool_field(pools, "open=") : 0;

        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "ID", kid[0]);
        CHECK(!strcmp(r, ":1"), "CLIENT KILL ID: kills one client", pass, fail);
        CHECK(peer_closed(kfd[0]), "CLIENT KILL ID: the killed client's connection is closed", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "ID", kid[0]);
        CHECK(!strcmp(r, ":0"), "CLIENT KILL ID: 0 once it is gone", pass, fail);

        /* NAME and NOT-ID together: every killa but kid[1] */
        proxy_cmd(fd, r, sizeof(r), 6, "CLIENT", "KILL", "NAME", "tc:gn:killa", "NOT-ID", kid[1]);
        snprintf(cmdbuf, sizeof(cmdbuf), ":%d", NK / 2 - 2);
        CHECK(!strcmp(r, cmdbuf), "CLIENT KILL NAME NOT-ID: kills the others with that name", pass, fail);
        int closed = 1;
        for (int i = 2; i < NK / 2; i++) closed = closed && peer_closed(kfd[i]);
        CHECK(closed, "CLIENT KILL NAME NOT-ID: their connections are closed", pass, fail);
        proxy_cmd(kfd[1], r, sizeof(r), 1, "PING");
        CHECK(!strcmp(r, "+PONG"), "CLIENT KILL NAME NOT-ID: the NOT-ID client lives on", pass, fail);

        /* Several ids after one ID */
        proxy_cmd(fd, r, sizeof(r), 5, "CLIENT", "KILL", "ID", kid[NK / 2], kid[NK / 2 + 1]);
        CHECK(!strcmp(r, ":2"), "CLIENT KILL ID a b: kills both", pass, fail);
        CHECK(peer_closed(kfd[NK / 2]) && peer_closed(kfd[NK / 2 + 1]),
              "CLIENT KILL ID a b: both connections are closed", pass, fail);

        /* The new form never kills the caller */
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "NAME", "tc:gn:myconn");
        CHECK(!strcmp(r, ":0"), "CLIENT KILL NAME <own name>: skips the caller", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "ID", myid);
        CHECK(!strcmp(r, ":0"), "CLIENT KILL ID <own id>: skips the caller", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 1, "PING");
        CHECK(!strcmp(r, "+PONG"), "CLIENT KILL: the caller lives on", pass, fail);

        /* Errors */
        proxy_cmd(fd, r, sizeof(r), 2, "CLIENT", "KILL");
        CHECK(strstr(r, "syntax error") != NULL, "CLIENT KILL without arguments: syntax error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "TYPE", "normal");
        CHECK(strstr(r, "unsupported CLIENT KILL option") != NULL, "CLIENT KILL TYPE: unsupported option", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "SKIPME", "no");
        CHECK(strstr(r, "unsupported CLIENT KILL option") != NULL, "CLIENT KILL SKIPME: unsupported option", pass,
              fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "DB", "0");
        CHECK(strstr(r, "unsupported CLIENT KILL option") != NULL, "CLIENT KILL DB: unsupported option", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "LIB-NAME", "x");
        CHECK(strstr(r, "unsupported CLIENT KILL option") != NULL, "CLIENT KILL LIB-NAME: unsupported option", pass,
              fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "NOT-CAPA", "r");
        CHECK(strstr(r, "unsupported CLIENT KILL option") != NULL, "CLIENT KILL NOT-CAPA: unsupported option", pass,
              fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "LIST", "CAPA", "r");
        CHECK(strstr(r, "unsupported CLIENT LIST option") != NULL, "CLIENT LIST CAPA: unsupported option", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "LIST", "NOT-TYPE", "normal");
        CHECK(strstr(r, "unsupported CLIENT LIST option") != NULL, "CLIENT LIST NOT-TYPE: unsupported option", pass,
              fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "FOO", "bar");
        CHECK(strstr(r, "syntax error") != NULL, "CLIENT KILL FOO: unknown option, syntax error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "ID", "0");
        CHECK(strstr(r, "client-id should be greater than 0") != NULL, "CLIENT KILL ID 0: error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "NOT-ID", "-1");
        CHECK(strstr(r, "client-id should be greater than 0") != NULL, "CLIENT KILL NOT-ID -1: error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "ID", "abc");
        CHECK(strstr(r, "syntax error") != NULL, "CLIENT KILL ID abc: syntax error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 4, "CLIENT", "KILL", "MAXAGE", "0");
        CHECK(strstr(r, "maxage should be greater than 0") != NULL, "CLIENT KILL MAXAGE 0: error", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 5, "CLIENT", "KILL", "NAME", "x", "USER");
        CHECK(strstr(r, "syntax error") != NULL, "CLIENT KILL option without a value: syntax error", pass, fail);

        /* The old form: +OK, or "No such client" */
        proxy_cmd(fd, r, sizeof(r), 3, "CLIENT", "KILL", "1.2.3.4:5");
        CHECK(!strcmp(r, "-ERR No such client"), "CLIENT KILL <addr>: No such client", pass, fail);
        int fo = proxy_connect(host, port);
        char oaddr[300] = "";
        if (fo >= 0) {
            proxy_cmd(fo, r, sizeof(r), 2, "CLIENT", "INFO");
            const char *a = strstr(r, " addr=");
            if (a) sscanf(a + 6, "%299s", oaddr);
        }
        proxy_cmd(fd, r, sizeof(r), 3, "CLIENT", "KILL", oaddr);
        CHECK(!strcmp(r, "+OK"), "CLIENT KILL <addr>: +OK", pass, fail);
        CHECK(fo >= 0 && peer_closed(fo), "CLIENT KILL <addr>: that connection is closed", pass, fail);
        if (fo >= 0) close(fo);
        /* ... and it may kill the caller, after the reply */
        fo = proxy_connect(host, port);
        oaddr[0] = '\0';
        if (fo >= 0) {
            proxy_cmd(fo, r, sizeof(r), 2, "CLIENT", "INFO");
            const char *a = strstr(r, " addr=");
            if (a) sscanf(a + 6, "%299s", oaddr);
            proxy_cmd(fo, r, sizeof(r), 3, "CLIENT", "KILL", oaddr);
        }
        CHECK(fo >= 0 && !strcmp(r, "+OK"), "CLIENT KILL <own addr>: +OK", pass, fail);
        CHECK(fo >= 0 && peer_closed(fo), "CLIENT KILL <own addr>: then closed", pass, fail);
        if (fo >= 0) close(fo);

        /* The other killb clients, by NOT- filters */
        proxy_cmd(fd, r, sizeof(r), 8, "CLIENT", "KILL", "NAME", "tc:gn:killb", "NOT-NAME", "tc:gn:killa", "NOT-USER",
                  "nosuchuser");
        snprintf(cmdbuf, sizeof(cmdbuf), ":%d", NK - NK / 2 - 2);
        CHECK(!strcmp(r, cmdbuf), "CLIENT KILL NAME NOT-NAME NOT-USER: kills the rest", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 6, "CLIENT", "KILL", "ID", kid[1], "NOT-FLAGS", "N");
        CHECK(!strcmp(r, ":0"), "CLIENT KILL NOT-FLAGS N: leaves out a normal client", pass, fail);
        /* The ip the proxy sees for kfd[1]: not 127.0.0.1 when the tests
         * reach the proxy on another address. */
        char kip[300] = "";
        if (kfd[1] >= 0) {
            proxy_cmd(kfd[1], r, sizeof(r), 2, "CLIENT", "INFO");
            const char *a = strstr(r, " addr=");
            if (a) sscanf(a + 6, "%299s", kip);
            char *colon = strrchr(kip, ':');
            if (colon) *colon = '\0';
        }
        proxy_cmd(fd, r, sizeof(r), 6, "CLIENT", "KILL", "ID", kid[1], "NOT-IP", kip);
        CHECK(!strcmp(r, ":0"), "CLIENT KILL NOT-IP: leaves out a client from that ip", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 6, "CLIENT", "KILL", "ID", kid[1], "IP", kip);
        CHECK(!strcmp(r, ":1"), "CLIENT KILL IP: kills a client from that ip", pass, fail);

        /* The backend connections stayed */
        plen = pools ? resp_send_raw_reply(fd, pools, pools_cap, 2, "PROXY", "POOLS") : -1;
        CHECK(plen > 0 && sum_pool_field(pools, "destroys=") == destroys_before &&
                  sum_pool_field(pools, "open=") == open_before,
              "CLIENT KILL: no backend connection was closed", pass, fail);
        free(pools);
        proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:kill", "v");
        proxy_cmd(fd, r, sizeof(r), 2, "GET", "tc:gn:kill");
        CHECK(!strcmp(r, "v"), "CLIENT KILL: commands still go to the backends", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:kill");
        for (int i = 0; i < NK; i++)
            if (kfd[i] >= 0) close(kfd[i]);

        /* CLIENT LIST takes the NOT- filters too */
        int len = resp_send_raw_reply(fd, big, sizeof(big), 6, "CLIENT", "LIST", "ID", myid, "NOT-ID", myid);
        CHECK(len > 0 && !strcmp(big, "$0\r\n\r\n"), "CLIENT LIST NOT-ID: leaves out that client", pass, fail);
        len = resp_send_raw_reply(fd, big, sizeof(big), 6, "CLIENT", "LIST", "ID", myid, "NOT-NAME", "tc:gn:myconn");
        CHECK(len > 0 && !strcmp(big, "$0\r\n\r\n"), "CLIENT LIST NOT-NAME: leaves out that name", pass, fail);
        len = resp_send_raw_reply(fd, big, sizeof(big), 6, "CLIENT", "LIST", "ID", myid, "NOT-NAME", "tc:gn:other");
        CHECK(len > 0 && strstr(big, "name=tc:gn:myconn "), "CLIENT LIST NOT-NAME: keeps other names", pass, fail);

        /* CLIENT HELP lists what KILL takes, and only that */
        resp_send(fd, 2, "CLIENT", "HELP");
        resp_next_str(fd, r, sizeof(r));
        int n = r[0] == '*' ? atoi(r + 1) : 0, has_not_id = 0, has_kill_type = 0, has_kill_skipme = 0;
        for (int i = 0; i < n; i++) {
            resp_next_str(fd, r, sizeof(r));
            if (strstr(r, "Kill connections excluding the specified client IDs")) has_not_id = 1;
            if (strstr(r, "Kill connections by type")) has_kill_type = 1;
            if (strstr(r, "Skip killing current connection")) has_kill_skipme = 1;
        }
        CHECK(has_not_id && !has_kill_type && !has_kill_skipme, "CLIENT HELP: KILL lists NOT-ID, not TYPE or SKIPME",
              pass, fail);
    }

    /* cleanup */
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:obj");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:exists");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:expire");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:expireat");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:expiretime");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ttl");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:pttl");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:persist");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:pexpire");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:pexpireat");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:pexpiretime");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:type");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rn}src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rn}dst");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rnx}src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rnx}src2");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:rnx}dst");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:cp}src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "{tc:gn:cp}dst");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:dump:src");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:dump:dst");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:touch");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:keys:alpha");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:keys:beta");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:keys:nd0");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:keys:nd1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:keys:nd2x");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:randkey:seed");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ul:nd0");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ul:nd1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:ul:nd3");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:scan:nd0");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:scan:nd1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:scan:nd2");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:del:k1");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:del:k2");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:del:k3");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:cs:foo");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:cs:bar");

    /* ── PROXY POOLS / PROXY HELP (answered by the proxy itself) ─────── */
    /* ~330 bytes per pool line, 5 lines per node: 1MB covers well over 500 nodes. */
    const int pools_cap = 1 << 20;
    char *pools = malloc((size_t)pools_cap);
    int plen = pools ? resp_send_raw_reply(fd, pools, pools_cap, 2, "PROXY", "POOLS") : -1;
    CHECK(plen > 0 && pools[0] == '$' && strstr(pools, "# Pools"),
          "PROXY POOLS: returns a bulk string with a Pools section", pass, fail);
    CHECK(plen > 0 && strstr(pools, "_normal:addr=") && strstr(pools, ",open="),
          "PROXY POOLS: reports the normal pool of each node", pass, fail);
    unsigned long long acq_before = plen > 0 ? sum_pool_field(pools, "acquires=") : 0;
    proxy_cmd(fd, r, sizeof(r), 3, "SET", "tc:gn:pools", "v");
    proxy_cmd(fd, r, sizeof(r), 2, "GET", "tc:gn:pools");
    proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:pools");
    plen = pools ? resp_send_raw_reply(fd, pools, pools_cap, 2, "PROXY", "POOLS") : -1;
    CHECK(plen > 0 && sum_pool_field(pools, "acquires=") >= acq_before + 3,
          "PROXY POOLS: acquires grows by at least 3 after SET/GET/DEL", pass, fail);

    plen = pools ? resp_send_raw_reply(fd, pools, pools_cap, 2, "PROXY", "HELP") : -1;
    CHECK(plen > 0 && pools[0] == '*' && strstr(pools, "POOLS"), "PROXY HELP: lists the POOLS subcommand", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 2, "PROXY", "NOSUCH");
    CHECK(strstr(r, "unknown PROXY subcommand") != NULL, "PROXY NOSUCH: unknown subcommand error", pass, fail);

    /* ── INFO (answered as one standalone server, see src/info.c) ─────── */
    char *info = pools;
    int ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 1, "INFO") : -1;
    CHECK(ilen > 0 && info[0] == '$' && strstr(info, "# Server\r\n") && strstr(info, "# Clients\r\n") &&
              strstr(info, "# Cluster\r\ncluster_enabled:0\r\n") && strstr(info, "# Keyspace\r\n") &&
              strstr(info, "# Proxy\r\n") && !strstr(info, "# Memory\r\n"),
          "INFO: default sections are server, clients, cluster, keyspace and proxy", pass, fail);
    CHECK(ilen > 0 && strstr(info, "server_mode:standalone\r\n") && strstr(info, "redis_version:") &&
              strstr(info, "proxy_version:") &&
              (strstr(info, "\nserver_name:valkey\r\n") != NULL) == (strstr(info, "\nvalkey_version:") != NULL),
          "INFO: server section reports a standalone server and versions", pass, fail);
    CHECK(ilen > 0 && strstr(info, "proxy_release_stage:") && strstr(info, "proxy_git_sha1:") &&
              strstr(info, "proxy_git_dirty:") && strstr(info, "proxy_build_id:"),
          "INFO: server section reports the proxy build (stage, git sha1/dirty, build id)", pass, fail);

    for (int i = 0; i < 12; i++) {
        char key[32];
        snprintf(key, sizeof(key), "tc:gn:info:%d", i);
        proxy_cmd(fd, r, sizeof(r), 3, "SET", key, "v");
    }
    proxy_cmd(fd, r, sizeof(r), 1, "DBSIZE");
    long long dbsize = atoll(r + 1);
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 2, "INFO", "keyspace") : -1;
    const char *db0 = ilen > 0 ? strstr(info, "db0:keys=") : NULL;
    CHECK(db0 && atoll(db0 + 9) == dbsize && dbsize >= 12, "INFO keyspace: keys summed across shards equals DBSIZE",
          pass, fail);
    for (int i = 0; i < 12; i++) {
        char key[32];
        snprintf(key, sizeof(key), "tc:gn:info:%d", i);
        proxy_cmd(fd, r, sizeof(r), 2, "DEL", key);
    }

    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 3, "INFO", "CLUSTER", "Server") : -1;
    const char *srv = ilen > 0 ? strstr(info, "# Server\r\n") : NULL;
    const char *clu = ilen > 0 ? strstr(info, "# Cluster\r\n") : NULL;
    CHECK(srv && clu && srv < clu && !strstr(info, "# Keyspace"),
          "INFO CLUSTER Server: case-insensitive, canonical order, only those sections", pass, fail);
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 2, "INFO", "nosuchsection") : -1;
    CHECK(ilen > 0 && !strcmp(info, "$0\r\n\r\n"), "INFO nosuchsection: empty reply", pass, fail);

    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 2, "INFO", "all") : -1;
    CHECK(ilen > 0 && strstr(info, "# TLS\r\n") && strstr(info, "# Memory\r\nshard") &&
              strstr(info, "# Commandstats\r\n") && !strstr(info, "# Pools\r\n"),
          "INFO all: adds tls and the per-shard sections, not pools", pass, fail);
    CHECK(ilen > 0 && strstr(info, "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n"),
          "INFO all: adds a local replication section with HELLO's role", pass, fail);
    CHECK(ilen > 0 && strstr(info, ",status=ok\r\n") && strstr(info, "_used_memory:"),
          "INFO all: per-shard sections label each shard and prefix its lines", pass, fail);
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 2, "INFO", "everything") : -1;
    CHECK(ilen > 0 && strstr(info, "# Pools\r\n"), "INFO everything: adds pools", pass, fail);

    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 3, "PROXY", "INFO", "keyspace") : -1;
    CHECK(ilen > 0 && info[0] == '*' && strstr(info, "\r\n0:") && strstr(info, "# Keyspace"),
          "PROXY INFO keyspace: each shard's own reply, labelled", pass, fail);
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 5, "PROXY", "INFO", "server", "SHARD", "0") : -1;
    CHECK(ilen > 0 && !strncmp(info, "*2\r\n", 4) && strstr(info, "_mode:cluster"),
          "PROXY INFO server SHARD 0: one shard's raw reply", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 5, "PROXY", "INFO", "server", "SHARD", "999");
    CHECK(strstr(r, "unknown shard") != NULL, "PROXY INFO SHARD 999: unknown shard error", pass, fail);
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 5, "PROXY", "INFO", "SHARD", "0", "server") : -1;
    CHECK(ilen > 0 && !strncmp(info, "*2\r\n", 4) && strstr(info, "_mode:cluster"),
          "PROXY INFO SHARD 0 server: SHARD may come before the sections", pass, fail);
    proxy_cmd(fd, r, sizeof(r), 3, "PROXY", "INFO", "SHARD");
    CHECK(strstr(r, "syntax error") != NULL, "PROXY INFO SHARD: missing shard is a syntax error", pass, fail);

    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 2, "HELLO", "2") : -1;
    CHECK(ilen > 0 && strstr(info, "$4\r\nmode\r\n$10\r\nstandalone\r\n"), "HELLO: mode is standalone, matching INFO",
          pass, fail);
    CHECK(ilen > 0 && strstr(info, "$6\r\nserver\r\n$12\r\nvalkey-proxy\r\n"), "HELLO: server is valkey-proxy", pass,
          fail);

    /* HELLO version is the one INFO server reports. */
    char hello_ver[64] = "", info_ver[64] = "";
    const char *hv = ilen > 0 ? strstr(info, "$7\r\nversion\r\n$") : NULL;
    if (hv) {
        hv = strchr(hv + 13, '\n');
        if (hv) sscanf(hv + 1, "%63[^\r]", hello_ver);
    }
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 2, "INFO", "server") : -1;
    const char *iv = ilen > 0 ? strstr(info, "\nvalkey_version:") : NULL;
    if (!iv && ilen > 0) iv = strstr(info, "\nredis_version:");
    if (iv) sscanf(strchr(iv, ':') + 1, "%63[^\r]", info_ver);
    CHECK(hello_ver[0] && !strcmp(hello_ver, info_ver), "HELLO: version matches INFO server", pass, fail);

    /* Every module the first shard has loaded shows up in HELLO (the test
     * cluster's masters all load the same modules). */
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 5, "PROXY", "INFO", "modules", "SHARD", "0") : -1;
    char shard_mods[2048] = "";
    if (ilen > 0) snprintf(shard_mods, sizeof(shard_mods), "%s", info);
    ilen = info ? resp_send_raw_reply(fd, info, pools_cap, 2, "HELLO", "2") : -1;
    int mods_ok = ilen > 0 && shard_mods[0] != '\0', compared = 0;
    for (const char *m = strstr(shard_mods, "module:name="); m && mods_ok; m = strstr(m + 1, "module:name=")) {
        char want[96], name[64];
        if (sscanf(m + 12, "%63[^,\r]", name) != 1) break;
        snprintf(want, sizeof(want), "$4\r\nname\r\n$%zu\r\n%s\r\n", strlen(name), name);
        if (!strstr(info, want)) mods_ok = 0;
        compared++;
    }
    /* A backend without modules (Valkey before 9.0) must give an empty
     * list, so the check never passes without comparing anything. */
    if (mods_ok && compared == 0) mods_ok = strstr(info, "$7\r\nmodules\r\n*0\r\n") != NULL;
    CHECK(mods_ok, "HELLO: modules are the ones the backends have loaded", pass, fail);
    free(pools);

    /* ── QUIT ────────────────────────────────────────────────────────── */
    /* Answered by the proxy: +OK, then the client's connection to the proxy
     * is closed after every earlier reply; anything pipelined after QUIT is
     * never run. Backend connections stay up. */
    {
        char out[4096];
        int n = send_read_to_eof(host, port, "*1\r\n$4\r\nQUIT\r\n", out, sizeof(out));
        CHECK(n >= 0 && !strcmp(out, "+OK\r\n"), "QUIT: replies +OK and closes the connection", pass, fail);

        n = send_read_to_eof(host, port, "*3\r\n$4\r\nquit\r\n$1\r\na\r\n$1\r\nb\r\n", out, sizeof(out));
        CHECK(n >= 0 && !strcmp(out, "+OK\r\n"), "QUIT: extra arguments are ignored", pass, fail);

        n = send_read_to_eof(host, port, "PING\r\nquit\r\nPING\r\n", out, sizeof(out));
        CHECK(n >= 0 && !strcmp(out, "+PONG\r\n+OK\r\n"), "QUIT: inline, nothing after it runs", pass, fail);

        n = send_read_to_eof(host, port,
                             "*3\r\n$3\r\nSET\r\n$11\r\ntc:gn:quit1\r\n$1\r\nv\r\n"
                             "*2\r\n$3\r\nGET\r\n$11\r\ntc:gn:quit1\r\n"
                             "*1\r\n$4\r\nQUIT\r\n"
                             "*3\r\n$3\r\nSET\r\n$11\r\ntc:gn:quit1\r\n$1\r\nw\r\n",
                             out, sizeof(out));
        CHECK(n >= 0 && !strcmp(out, "+OK\r\n$1\r\nv\r\n+OK\r\n"),
              "QUIT: pipelined, earlier replies first, nothing after it runs", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "GET", "tc:gn:quit1");
        CHECK(!strcmp(r, "v"), "QUIT: command pipelined after QUIT did not run", pass, fail);

        /* Not queued inside MULTI: runs at once, and the transaction is
         * discarded with the connection. */
        n = send_read_to_eof(host, port,
                             "*1\r\n$5\r\nMULTI\r\n"
                             "*3\r\n$3\r\nSET\r\n$11\r\ntc:gn:quit1\r\n$1\r\nx\r\n"
                             "*1\r\n$4\r\nQUIT\r\n",
                             out, sizeof(out));
        CHECK(n >= 0 && !strcmp(out, "+OK\r\n+QUEUED\r\n+OK\r\n"), "QUIT: inside MULTI runs at once", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "GET", "tc:gn:quit1");
        CHECK(!strcmp(r, "v"), "QUIT: inside MULTI discards the transaction", pass, fail);

        /* A RESP2 subscriber may QUIT; the SUBSCRIBE confirmation comes
         * first. */
        n = send_read_to_eof(host, port,
                             "*2\r\n$9\r\nSUBSCRIBE\r\n$10\r\ntc:gn:quit\r\n"
                             "*1\r\n$4\r\nQUIT\r\n",
                             out, sizeof(out));
        CHECK(n >= 0 && !strcmp(out, "*3\r\n$9\r\nsubscribe\r\n$10\r\ntc:gn:quit\r\n:1\r\n+OK\r\n"),
              "QUIT: RESP2 subscriber gets +OK after the confirmation", pass, fail);

        /* The proxy and its backend connections are unaffected. */
        proxy_cmd(fd, r, sizeof(r), 1, "PING");
        CHECK(!strcmp(r, "+PONG"), "QUIT: other clients keep working", pass, fail);
        proxy_cmd(fd, r, sizeof(r), 2, "DEL", "tc:gn:quit1");
    }

    for (int i = 0; i < _ntr; i++) printf("  [%s] %s\n", _tr[i].ok ? "PASS" : "FAIL", _tr[i].label);

    close(fd);
}
