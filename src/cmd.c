#include "proxy.h"

const char *POOL_NAME[POOL_TYPE_COUNT] = {"normal", "blocking", "subscription", "transaction", "acl", "shared"};

const char *CMD_CLASS_NAME[] = {"SINGLE_KEY", "MULTI_KEY", "NO_SLOT", "BLOCKING", "PUBSUB", "ACL"};

/* ── supported command lists ────────────────────────────────────────── */
static const char *NON_TXN_CMDS[] = {"ACL",
                                     "APPEND",
                                     "AUTH",
                                     "BF.ADD",
                                     "BF.CARD",
                                     "BF.EXISTS",
                                     "BF.INFO",
                                     "BF.INSERT",
                                     "BF.MADD",
                                     "BF.MEXISTS",
                                     "BF.RESERVE",
                                     "BITCOUNT",
                                     "BITFIELD",
                                     "BITFIELD_RO",
                                     "BITOP",
                                     "BITPOS",
                                     "BLMOVE",
                                     "BLMPOP",
                                     "BLPOP",
                                     "BRPOP",
                                     "BRPOPLPUSH",
                                     "BZMPOP",
                                     "BZPOPMAX",
                                     "BZPOPMIN",
                                     "CLIENT",
                                     "CLUSTER",
                                     "COMMAND",
                                     "COMMANDLOG",
                                     "CONFIG",
                                     "COPY",
                                     "DBSIZE",
                                     "DECR",
                                     "DECRBY",
                                     "DEL",
                                     "DELEX",
                                     "DELIFEQ",
                                     "DUMP",
                                     "ECHO",
                                     "EVAL",
                                     "EVAL_RO",
                                     "EVALSHA",
                                     "EVALSHA_RO",
                                     "EXISTS",
                                     "EXPIRE",
                                     "EXPIREAT",
                                     "EXPIRETIME",
                                     "FCALL",
                                     "FCALL_RO",
                                     "FLUSHALL",
                                     "FLUSHDB",
                                     "FT._LIST",
                                     "FT.AGGREGATE",
                                     "FT.CREATE",
                                     "FT.CURSOR",
                                     "FT.DROPINDEX",
                                     "FT.HYBRID",
                                     "FT.INFO",
                                     "FT.SEARCH",
                                     "FUNCTION",
                                     "GEOADD",
                                     "GEODIST",
                                     "GEOHASH",
                                     "GEOPOS",
                                     "GEORADIUS",
                                     "GEORADIUSBYMEMBER",
                                     "GEORADIUSBYMEMBER_RO",
                                     "GEORADIUS_RO",
                                     "GEOSEARCH",
                                     "GEOSEARCHSTORE",
                                     "GET",
                                     "GETBIT",
                                     "GETDEL",
                                     "GETEX",
                                     "GETRANGE",
                                     "GETSET",
                                     "HDEL",
                                     "HELLO",
                                     "HEXISTS",
                                     "HEXPIRE",
                                     "HEXPIREAT",
                                     "HEXPIRETIME",
                                     "HGET",
                                     "HGETALL",
                                     "HGETDEL",
                                     "HGETEX",
                                     "HINCRBY",
                                     "HINCRBYFLOAT",
                                     "HKEYS",
                                     "HLEN",
                                     "HMGET",
                                     "HMSET",
                                     "HOTKEYS",
                                     "HPERSIST",
                                     "HPEXPIRE",
                                     "HPEXPIREAT",
                                     "HPEXPIRETIME",
                                     "HPTTL",
                                     "HRANDFIELD",
                                     "HSCAN",
                                     "HSET",
                                     "HSETEX",
                                     "HSETNX",
                                     "HSTRLEN",
                                     "HTTL",
                                     "HVALS",
                                     "INCR",
                                     "INCRBY",
                                     "INCRBYFLOAT",
                                     "INCREX",
                                     "INFO",
                                     "JSON.ARRAPPEND",
                                     "JSON.ARRINDEX",
                                     "JSON.ARRINSERT",
                                     "JSON.ARRLEN",
                                     "JSON.ARRPOP",
                                     "JSON.ARRTRIM",
                                     "JSON.CLEAR",
                                     "JSON.DEL",
                                     "JSON.FORGET",
                                     "JSON.GET",
                                     "JSON.MGET",
                                     "JSON.MERGE",
                                     "JSON.MSET",
                                     "JSON.NUMINCRBY",
                                     "JSON.NUMMULTBY",
                                     "JSON.OBJKEYS",
                                     "JSON.OBJLEN",
                                     "JSON.RESP",
                                     "JSON.SET",
                                     "JSON.STRAPPEND",
                                     "JSON.STRLEN",
                                     "JSON.TOGGLE",
                                     "JSON.TYPE",
                                     "KEYS",
                                     "LCS",
                                     "LINDEX",
                                     "LINSERT",
                                     "LLEN",
                                     "LMOVE",
                                     "LMPOP",
                                     "LOLWUT",
                                     "LPOP",
                                     "LPOS",
                                     "LPUSH",
                                     "LPUSHX",
                                     "LRANGE",
                                     "LREM",
                                     "LSET",
                                     "LTRIM",
                                     "MEMORY",
                                     "MGET",
                                     "MODULE",
                                     "MSET",
                                     "MSETEX",
                                     "MSETNX",
                                     "OBJECT",
                                     "PERSIST",
                                     "PEXPIRE",
                                     "PEXPIREAT",
                                     "PEXPIRETIME",
                                     "PFADD",
                                     "PFCOUNT",
                                     "PFMERGE",
                                     "PHDEL",
                                     "PHGET",
                                     "PHGETALL",
                                     "PHMGET",
                                     "PHMSET",
                                     "PHPATHCOUNT",
                                     "PHPATHDEL",
                                     "PHPATHEXISTS",
                                     "PHPATHSCAN",
                                     "PHPREFIXES",
                                     "PHSCAN",
                                     "PHSET",
                                     "PING",
                                     "PROXY",
                                     "PSETEX",
                                     "PTTL",
                                     "PUBLISH",
                                     "PUBSUB",
                                     "QUIT",
                                     "RANDOMKEY",
                                     "RENAME",
                                     "RENAMENX",
                                     "RESTORE",
                                     "RPOP",
                                     "RPOPLPUSH",
                                     "RPUSH",
                                     "RPUSHX",
                                     "SADD",
                                     "SCARD",
                                     "SDIFF",
                                     "SDIFFSTORE",
                                     "SINTER",
                                     "SINTERCARD",
                                     "SINTERSTORE",
                                     "SISMEMBER",
                                     "SMEMBERS",
                                     "SMISMEMBER",
                                     "SMOVE",
                                     "SPOP",
                                     "SRANDMEMBER",
                                     "SREM",
                                     "SSCAN",
                                     "SUNION",
                                     "SUNIONSTORE",
                                     "ZADD",
                                     "ZCARD",
                                     "ZCOUNT",
                                     "ZDIFF",
                                     "ZDIFFSTORE",
                                     "ZINCRBY",
                                     "ZINTER",
                                     "ZINTERCARD",
                                     "ZINTERSTORE",
                                     "ZLEXCOUNT",
                                     "ZMPOP",
                                     "ZMSCORE",
                                     "ZPOPMAX",
                                     "ZPOPMIN",
                                     "ZRANDMEMBER",
                                     "ZRANGE",
                                     "ZRANGEBYLEX",
                                     "ZRANGEBYSCORE",
                                     "ZRANGESTORE",
                                     "ZRANK",
                                     "ZREM",
                                     "ZREMRANGEBYLEX",
                                     "ZREMRANGEBYRANK",
                                     "ZREMRANGEBYSCORE",
                                     "ZREVRANGE",
                                     "ZREVRANGEBYLEX",
                                     "ZREVRANGEBYSCORE",
                                     "ZREVRANK",
                                     "ZSCAN",
                                     "ZSCORE",
                                     "ZUNION",
                                     "ZUNIONSTORE",
                                     "SCAN",
                                     "SCRIPT",
                                     "SELECT",
                                     "SET",
                                     "SETBIT",
                                     "SETEX",
                                     "SETNX",
                                     "SETRANGE",
                                     "SLOWLOG",
                                     "SORT",
                                     "SORT_RO",
                                     "STRLEN",
                                     "SUBSTR",
                                     "TIME",
                                     "TOUCH",
                                     "TTL",
                                     "TYPE",
                                     "UNLINK",
                                     "WAIT",
                                     "WAITAOF",
                                     "XACK",
                                     "XACKDEL",
                                     "XADD",
                                     "XAUTOCLAIM",
                                     "XCLAIM",
                                     "XDEL",
                                     "XDELEX",
                                     "XGROUP",
                                     "XINFO",
                                     "XLEN",
                                     "XPENDING",
                                     "XRANGE",
                                     "XREAD",
                                     "XREADGROUP",
                                     "XREVRANGE",
                                     "XTRIM",
                                     NULL};
static const char *TXN_CMDS[] = {"DISCARD", "EXEC", "MULTI", "UNWATCH", "WATCH", NULL};
static const char *PUBSUB_CMDS[] = {"PSUBSCRIBE", "PUNSUBSCRIBE", "SUBSCRIBE", "UNSUBSCRIBE", NULL};

/* ── command routing ────────────────────────────────────────────────── */
typedef struct {
    const char *cmd;
    PoolType pool;
} CmdRoute;
static const CmdRoute CMD_ROUTE_TABLE[] = {
    {"ACL", POOL_ACL},
    {"AUTH", POOL_ACL},
    {"BLMOVE", POOL_BLOCKING},
    {"BLMPOP", POOL_BLOCKING},
    {"BLPOP", POOL_BLOCKING},
    {"BRPOP", POOL_BLOCKING},
    {"BRPOPLPUSH", POOL_BLOCKING},
    {"BZMPOP", POOL_BLOCKING},
    {"BZPOPMAX", POOL_BLOCKING},
    {"BZPOPMIN", POOL_BLOCKING},
    {"DISCARD", POOL_TRANSACTION},
    {"EXEC", POOL_TRANSACTION},
    {"MULTI", POOL_TRANSACTION},
    {"PSUBSCRIBE", POOL_SUBSCRIPTION},
    {"PUNSUBSCRIBE", POOL_SUBSCRIPTION},
    {"SUBSCRIBE", POOL_SUBSCRIPTION},
    {"UNSUBSCRIBE", POOL_SUBSCRIPTION},
    {"UNWATCH", POOL_TRANSACTION},
    {"WAIT", POOL_BLOCKING},
    {"WAITAOF", POOL_BLOCKING},
    {"WATCH", POOL_TRANSACTION},
};
static int cmd_route_cmp(const void *k, const void *e) {
    return strcmp((const char *)k, ((const CmdRoute *)e)->cmd);
}

PoolType cmd_get_pool_type(const char *cmd) {
    const CmdRoute *r = bsearch(cmd, CMD_ROUTE_TABLE, sizeof(CMD_ROUTE_TABLE) / sizeof(CMD_ROUTE_TABLE[0]),
                                sizeof(CmdRoute), cmd_route_cmp);
    return r ? r->pool : POOL_NORMAL;
}

int cmd_in_list(const char *cmd, const char **list) {
    for (int i = 0; list[i]; i++)
        if (!strcmp(cmd, list[i])) return 1;
    return 0;
}

int cmd_is_supported(const char *cmd) {
    return cmd_in_list(cmd, NON_TXN_CMDS) || cmd_in_list(cmd, TXN_CMDS) || cmd_in_list(cmd, PUBSUB_CMDS);
}

/* Container commands of which the proxy supports only some subcommands,
 * for COMMAND INFO / COMMAND DOCS to list just those (see
 * command_info_name_supported() in fanout.c). A container not listed here
 * has every subcommand listed. */
static const struct {
    const char *cmd;
    const char *subs[5];
} SUBCMD_ALLOW[] = {
    {"CONFIG", {"GET", "SET", NULL}},
    {"PUBSUB", {"CHANNELS", "HELP", "NUMPAT", "NUMSUB", NULL}},
};

/* 1 if sub[0..sublen) of the (upper-case) supported command cmd is
 * supported, compared case-insensitively. */
int cmd_subcmd_supported(const char *cmd, const char *sub, int sublen) {
    for (size_t i = 0; i < sizeof(SUBCMD_ALLOW) / sizeof(SUBCMD_ALLOW[0]); i++) {
        if (strcmp(cmd, SUBCMD_ALLOW[i].cmd) != 0) continue;
        for (int j = 0; SUBCMD_ALLOW[i].subs[j]; j++)
            if ((int)strlen(SUBCMD_ALLOW[i].subs[j]) == sublen &&
                !strncasecmp(SUBCMD_ALLOW[i].subs[j], sub, (size_t)sublen))
                return 1;
        return 0;
    }
    return 1;
}

void str_toupper(char *s) {
    for (; *s; s++) *s = (char)toupper((unsigned char)*s);
}

/* What a RESP3 subscriber still sends to its subscription connection. */
static const char *SUB_PATH_CMDS[] = {"SUBSCRIBE", "PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "PING", NULL};

/* Inside MULTI every command goes to txn_dispatch() (see client.c), which
 * owns all transaction state, so nothing here may change state then -- not
 * even a SUBSCRIBE, which the transaction rejects. */
PoolType route_command(ClientConn *client, const char *cmd) {
    if (client->in_transaction) return cmd_get_pool_type(cmd);
    /* in_subscribe follows the backend's confirmations (see pubsub.c). A
     * RESP3 subscriber may run any command, as on Valkey: only the
     * subscription commands and PING go to its subscription connection,
     * everything else is routed like any client's. A RESP2 subscriber's
     * other commands are refused in handle_pubsub_cmd(). */
    if (client->in_subscribe) {
        if (client->resp == 3 && !cmd_in_list(cmd, SUB_PATH_CMDS)) return cmd_get_pool_type(cmd);
        return POOL_SUBSCRIPTION;
    }
    return cmd_get_pool_type(cmd);
}

static const char *MULTI_KEY_CMDS[] = {"BITOP",
                                       "COPY",
                                       "DEL",
                                       "EVAL",
                                       "EVAL_RO",
                                       "EVALSHA",
                                       "EVALSHA_RO",
                                       "EXISTS",
                                       "FCALL",
                                       "FCALL_RO",
                                       "GEORADIUS",
                                       "GEORADIUSBYMEMBER",
                                       "GEOSEARCHSTORE",
                                       "JSON.MGET",
                                       "JSON.MSET",
                                       "LCS",
                                       "LMOVE",
                                       "LMPOP",
                                       "MGET",
                                       "MSET",
                                       "MSETEX",
                                       "MSETNX",
                                       "PFCOUNT",
                                       "PFMERGE",
                                       "RENAME",
                                       "RENAMENX",
                                       "RPOPLPUSH",
                                       "SDIFF",
                                       "SDIFFSTORE",
                                       "SINTER",
                                       "SINTERCARD",
                                       "SINTERSTORE",
                                       "SMOVE",
                                       "SUNION",
                                       "SUNIONSTORE",
                                       "TOUCH",
                                       "UNLINK",
                                       "XREAD",
                                       "XREADGROUP",
                                       "ZDIFF",
                                       "ZDIFFSTORE",
                                       "ZINTER",
                                       "ZINTERCARD",
                                       "ZINTERSTORE",
                                       "ZMPOP",
                                       "ZRANGESTORE",
                                       "ZUNION",
                                       "ZUNIONSTORE",
                                       NULL};
static const char *FANOUT_CMDS[] = {"DEL",  "EXISTS", "JSON.MGET", "JSON.MSET", "LCS", "MGET",
                                    "MSET", "MSETEX", "TOUCH",     "UNLINK",    NULL};
/* Commands not routed by key slot: answered by the proxy itself, broadcast
 * to every primary, or forwarded to an arbitrary node. Some take arguments
 * that look like keys (e.g. CLUSTER KEYSLOT) but are never used for routing. */
static const char *NO_SLOT_CMDS[] = {
    "CLIENT",    "CLUSTER", "COMMAND",   "COMMANDLOG",   "CONFIG",    "DBSIZE",    "ECHO",
    "FLUSHALL",  "FLUSHDB", "FT._LIST",  "FT.AGGREGATE", "FT.CREATE", "FT.CURSOR", "FT.DROPINDEX",
    "FT.HYBRID", "FT.INFO", "FT.SEARCH", "FUNCTION",     "HELLO",     "HOTKEYS",   "INFO",
    "KEYS",      "LOLWUT",  "MODULE",    "PING",         "PROXY",     "PUBSUB",    "QUIT",
    "RANDOMKEY", "SCAN",    "SCRIPT",    "SELECT",       "SLOWLOG",   "TIME",      NULL};

/* Commands whose RESP2 reply has a nil *array* rather than a nil bulk
 * string somewhere in it -- see resp3_downgrade()'s nil_array_depth
 * argument in resp.c. EXEC's nil is the one a WATCH abort answers with;
 * the elements of its array are downgraded per queued command instead
 * (see src/txn.c). */
static const char *RESP3_NIL_ARRAY_DEPTH0_CMDS[] = {
    /* Own top-level reply is nil array (e.g. a blocking command's timeout,
     * or a *MPOP with nothing to pop). */
    "BLPOP",      "BRPOP", "BZPOPMIN", "BZPOPMAX", "BLMPOP",     "BZMPOP", "BLMOVE",
    "BRPOPLPUSH", "LMPOP", "ZMPOP",    "XREAD",    "XREADGROUP", "EXEC",   NULL};
static const char *RESP3_NIL_ARRAY_DEPTH1_CMDS[] = {
    /* GEOPOS never returns a nil reply itself, but each individual queried
     * member's *slot* inside its outer array is a nil array (matching that
     * a present member's slot is always itself an array, [lon,lat]) when
     * that member doesn't exist -- confirmed against a real Valkey server;
     * this is a genuine exception to "nested nils are always nil bulk". */
    "GEOPOS", NULL};
int cmd_resp2_nil_array_depth(const char *cmd) {
    for (int i = 0; RESP3_NIL_ARRAY_DEPTH0_CMDS[i]; i++)
        if (!strcasecmp(cmd, RESP3_NIL_ARRAY_DEPTH0_CMDS[i])) return 0;
    for (int i = 0; RESP3_NIL_ARRAY_DEPTH1_CMDS[i]; i++)
        if (!strcasecmp(cmd, RESP3_NIL_ARRAY_DEPTH1_CMDS[i])) return 1;
    return -1;
}

/* Commands whose RESP3 reply restructures nesting depth with no
 * distinguishing type marker at all (see resp3_flatten_pairs()/
 * resp3_nest_pairs() in resp.c) -- a purely command-name-driven fixup, but
 * both transforms verify the actual byte shape before touching anything, so
 * listing a command here is harmless even for the invocations that don't
 * actually trigger the restructuring (e.g. ZRANGE without WITHSCORES). */
static const char *RESP3_FLATTEN_PAIRS_CMDS[] = {
    /* WITHSCORES/WITHVALUES-family: RESP3 nests each result as its own
     * [member,score] (or [field,value]) pair; RESP2 is the same 2N values
     * flattened into one array. */
    "ZRANGE", "ZREVRANGE",   "ZRANGEBYSCORE", "ZREVRANGEBYSCORE", "ZDIFF",      "ZINTER",
    "ZUNION", "ZRANDMEMBER", "ZPOPMIN",       "ZPOPMAX",          "HRANDFIELD", NULL};
static const char *RESP3_NEST_PAIRS_CMDS[] = {
    /* RESP3 wraps these as a map (stream name -> entries); resp3_downgrade()
     * dutifully flattens that map into "*2n" per the generic map==flat-
     * array-of-pairs rule (correct for e.g. HGETALL/CONFIG GET), but a
     * genuine RESP2 backend actually nests each [name,entries] pair in its
     * own sub-array for these two commands specifically. */
    "XREAD", "XREADGROUP", NULL};
int cmd_resp3_pair_transform(const char *cmd) {
    for (int i = 0; RESP3_FLATTEN_PAIRS_CMDS[i]; i++)
        if (!strcasecmp(cmd, RESP3_FLATTEN_PAIRS_CMDS[i])) return 1;
    for (int i = 0; RESP3_NEST_PAIRS_CMDS[i]; i++)
        if (!strcasecmp(cmd, RESP3_NEST_PAIRS_CMDS[i])) return 2;
    return 0;
}

/* Commands whose first argument is a subcommand rather than a data key (see
 * resp_parse_header()'s "key" = arg[1] convention) -- used to format the
 * CLIENT INFO "cmd" field as "cmd|subcommand", matching real Redis/Valkey. */
static const char *CONTAINER_CMDS[] = {"ACL",      "CLIENT",  "CLUSTER", "COMMAND", "COMMANDLOG", "CONFIG",
                                       "FUNCTION", "HOTKEYS", "MEMORY",  "MODULE",  "OBJECT",     "PROXY",
                                       "PUBSUB",   "SCRIPT",  "SLOWLOG", "XGROUP",  "XINFO",      NULL};

/* Records this command as the client's most recent one (see the "cmd" field
 * of CLIENT INFO, format_client_info_line() in fanout.c). */
void record_last_cmd(ClientConn *client, const char *cmd, const char *key, int keylen) {
    int cap = (int)sizeof(client->last_cmd);
    int n = (int)strlen(cmd);
    if (n >= cap) n = cap - 1;
    for (int i = 0; i < n; i++) client->last_cmd[i] = (char)tolower((unsigned char)cmd[i]);
    int off = n;

    if (keylen > 0 && off + 1 < cap && cmd_in_list(cmd, CONTAINER_CMDS)) {
        client->last_cmd[off++] = '|';
        int sub_n = keylen;
        if (off + sub_n >= cap) sub_n = cap - 1 - off;
        for (int i = 0; i < sub_n; i++) client->last_cmd[off + i] = (char)tolower((unsigned char)key[i]);
        off += sub_n;
    }
    client->last_cmd[off] = '\0';
}

int cmd_is_fanout(const char *cmd) {
    return cmd_in_list(cmd, FANOUT_CMDS);
}

CmdClass classify_command(const char *cmd, PoolType pt) {
    if (pt == POOL_BLOCKING) return CMD_CLASS_BLOCKING;
    if (pt == POOL_SUBSCRIPTION) return CMD_CLASS_PUBSUB;
    if (pt == POOL_ACL) return CMD_CLASS_ACL;
    for (int i = 0; MULTI_KEY_CMDS[i]; i++)
        if (!strcmp(cmd, MULTI_KEY_CMDS[i])) return CMD_CLASS_MULTI_KEY;
    for (int i = 0; NO_SLOT_CMDS[i]; i++)
        if (!strcmp(cmd, NO_SLOT_CMDS[i])) return CMD_CLASS_NO_SLOT;
    return CMD_CLASS_SINGLE_KEY;
}
