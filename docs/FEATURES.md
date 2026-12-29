# Supported Features and Commands

## 1. Six ways a command can be handled

| Handling | Description |
|---|---|
| **Single-key routing** | Compute `CRC16(key)` to find the slot, forward to that node, streaming the raw bytes through unparsed |
| **Multi-key (same-slot check)** | Extract every key in the command; if they don't all hash to the same slot, return `-CROSSSLOT` immediately, otherwise forward like a single-key command |
| **Multi-key fan-out** | Split the command per key into several sub-commands sent to their respective nodes, then merge the replies |
| **No-key broadcast** | Broadcast to every primary node and merge the replies |
| **Single-node forward** | Pick one master node, forward the command, and relay its reply verbatim (no broadcast, no merging) |
| **Local reply** | The proxy builds the reply itself, with no backend request at all |

## 2. Fan-out command details

These commands are split per key into several sub-commands sent to each key's owning node, then
merged into one reply (`FANOUT_CMDS` in `src/fanout.c`):

| Command | Merge strategy |
|---|---|
| `MGET` `JSON.MGET` | Results reassembled in original key order |
| `MSET` `JSON.MSET` | Broadcast write; returns `+OK` only if every node succeeds |
| `MSETEX key seconds value [...]` | **A proxy-specific extension** (not a native Valkey command); each triplet is translated into its own `SETEX` and dispatched individually |
| `DEL` `EXISTS` `TOUCH` `UNLINK` | Integer results summed across nodes; fails with an error if any sub-request fails instead of returning a partial count (for write commands such as `DEL`/`TOUCH`/`UNLINK`, other shards may already have executed their piece) |
| `LCS` | Dispatched per key pair; the proxy recomputes the LCS result itself (not a simple forward) |

> `MSETNX` is **not** a fan-out command — it's a multi-key, same-slot command (all keys must
> share a slot, otherwise `-CROSSSLOT`).

## 3. No-key broadcast / single-node forward command details

### 3.1 Local direct reply (no backend request)
`PING` (replies `+PONG` with no argument, echoes a bulk string with one), `ECHO`, `TIME`, `CLIENT
ID/GETNAME/SETNAME/INFO/HELP`, `SCRIPT HELP`, `FUNCTION HELP`, and the help-text portion of
`ACL HELP`.

### 3.2 Single-node forward (pick one master, relay its reply verbatim)
`RANDOMKEY` `LOLWUT` `FT._LIST` `FT.INFO` `FT.CREATE` `FT.DROPINDEX` `FT.SEARCH` `FT.AGGREGATE` `FT.HYBRID` `FT.CURSOR` `OBJECT HELP` `XGROUP HELP` `XINFO HELP`
`SCRIPT EXISTS/SHOW` `FUNCTION LIST` `MODULE LIST` `COMMAND HELP/GETKEYS/GETKEYSANDFLAGS`
`SLOWLOG HELP` `COMMANDLOG HELP` `HOTKEYS HELP` `PUBSUB HELP` `ACL LIST/USERS/WHOAMI/GETUSER/DRYRUN` (uses the
shared connection while unauthenticated / authenticated as the default user; once a client has
`AUTH`'d as a non-default user, it switches to that client's own dedicated authenticated
connection — see §8)

`COMMAND` (the bare command is equivalent to `COMMAND INFO` with no arguments); the reply to
`COMMAND INFO/DOCS/LIST` is forwarded and then **filtered** down to only the subset of commands
this proxy itself supports before being relayed to the client; `COMMAND COUNT` forwards
`COMMAND LIST` and counts the filtered result; `COMMAND GETKEYS/GETKEYSANDFLAGS` first checks
whether the target command is on the supported list and rejects it outright (without forwarding
anything) if it isn't.

### 3.3 Broadcast to all masters, results merged
`DBSIZE` (summed; errors if any node fails), `KEYS` (concatenated), `SCAN` (each node's cursor is encoded into the returned
cursor value; scanning proceeds per node and results are reassembled), `FLUSHALL`/`FLUSHDB`
(`+OK` only if every node succeeds), `PUBSUB CHANNELS` (deduplicated and
merged), `PUBSUB NUMSUB` (per-channel counts summed), `PUBSUB NUMPAT` (summed; errors if any node fails),
`SLOWLOG GET [count]` (each node's entries merged newest first by timestamp and truncated to
`count` — default 10, `-1` = all; entry ids are per-node and so not unique across the merged
reply), `SLOWLOG LEN` (summed; errors if any node fails), `SLOWLOG RESET` (`+OK` only if every node succeeds), `COMMANDLOG GET <count> <type>`
(merged newest first and truncated to `count`, same as `SLOWLOG GET`; `-1` = all), `COMMANDLOG LEN`
(summed; errors if any node fails), `COMMANDLOG RESET` (`+OK` only if every node succeeds), `HOTKEYS GET` (every node's entries
merged by `qps`, highest first, and not truncated, since each node already caps its own list at its
`hotkeys-top-k`; each entry is a `key`/`db`/`qps` map, a flat array in RESP2; needs Valkey 9.2+ backends
with `hotkeys-top-k` above 0, otherwise empty; a key whose slot is migrating can show up once per node),
`HOTKEYS RESET` (`+OK` only if every node succeeds), `CONFIG GET` / `CONFIG SET` (only while
`config-command-enable` is 1, see §6; sent to the replicas too, over one connection per replica that
each worker opens at startup, skipping replicas the cluster marks failed; a node that can't be reached
fails the command with `-ERR CONFIG <GET|SET> failed on <primary|replica> <ip:port>`; `GET` relays the reply only if every node answers the same
name/value pairs, compared regardless of order, else `-ERR all responses not same`; `SET` is `+OK`
only if every node succeeds, else a node's error, and the nodes that accepted it keep the new value; both are refused inside `MULTI`, since a transaction
runs on one node),
`SCRIPT KILL` (succeeds if
**any** node succeeds), `SCRIPT FLUSH [ASYNC|SYNC]` (**the argument is ignored** — always
rewritten as `SCRIPT FLUSH ASYNC` and broadcast to every primary **and every live replica**; `+OK`
only if every node succeeds), `SCRIPT LOAD` (broadcast to every primary **and every live replica**
so any shard's subsequent `EVALSHA` can find it, also after a failover; the sha1 is relayed only if
every node succeeds) — for both, a failure relays a node's error, or `-ERR SCRIPT <FLUSH|LOAD>
failed on <primary|replica> <ip:port>` for a node that gave no reply,
`FUNCTION KILL` (succeeds if **any** node succeeds), `FUNCTION FLUSH [ASYNC|SYNC]` (the argument
is ignored — always `ASYNC`, broadcast to every primary, always `+OK`), `FUNCTION DELETE` (succeeds only if
every node succeeds), `FUNCTION LOAD` (succeeds only if every node succeeds), `FUNCTION STATS`
(each node's execution state is reported separately, not merged).

### 3.4 INFO and PROXY introspection

`INFO` describes the proxy as one standalone server instead of relaying a single shard's reply.
Each section comes from one of three sources:

| Section | Source |
|---|---|
| `server` | Proxy. `redis_version`/`valkey_version` are the lowest seen across the shards (probed at startup and after each topology change, so an in-place upgrade that leaves the topology unchanged shows up only after the next change or a restart. A master that doesn't answer a probe is left out until the next one); `server_mode:standalone`; uptime, `process_id`, `run_id`, `tcp_port`, `executable`, `config_file` and listeners are the proxy's own; adds `proxy_version`, `proxy_release_stage`, `proxy_git_sha1`, `proxy_git_dirty` (0/1) and `proxy_build_id` |
| `tls` | Proxy. Serial and seconds to expiry of the certificate shown to clients (server), the one shown to the nodes (client) and the CA the nodes are checked against; `none`/`0` in a build without TLS |
| `clients` | Proxy. `connected_clients` across all workers, `maxclients` = `max-connection` |
| `replication` | Proxy. `role` is the one `HELLO` reports, `connected_slaves:0`. The backends' own replication is in `PROXY INFO replication` |
| `cluster` | Proxy. Always `cluster_enabled:0` |
| `keyspace` | Every master, summed per db (`avg_ttl` weighted by `expires`), so it agrees with `DBSIZE` |
| `memory` `persistence` `stats` `commandstats` `errorstats` `latencystats` | Every master, listed per shard without merging |
| `proxy` | Proxy. Workers, topology version, shard count, unmapped slots, and how many shards answered this reply (`info_shards_queried`/`_ok`/`_failed`), and one `worker<i>:connected_clients=<n>,peak_connected_clients=<n>` line per worker (current clients and the most it has held since startup). The main thread accepts every client and hands it to the worker with the fewest, so these stay within one of each other unless clients disconnect unevenly |
| `pools` | Proxy. Same as `PROXY POOLS` |

In a per-shard section each shard starts with `shard<idx>:addr=<ip>:<port>,node_id=<id>,status=ok|error`
and its own lines follow prefixed with `shard<idx>_` (e.g. `shard0_used_memory:...`), so the reply
stays a flat `key:value` list. `<idx>` is the shard's index in the proxy's topology, the same one
`PROXY POOLS` and `PROXY INFO ... SHARD` use.

`INFO` / `INFO default`: server, clients, cluster, keyspace, proxy. `INFO all`: adds tls, memory,
persistence, stats, replication, commandstats, errorstats, latencystats. `INFO everything`: adds pools. Section
names are case-insensitive and can be combined (`INFO server keyspace`); output follows the order
above. Unknown names are ignored, and a reply with no known section is empty, as in Valkey. Requests
that only name proxy-answered sections never contact a backend. A RESP3 client gets a verbatim
string, as from Valkey.

`HELLO` reports `server` `valkey-proxy` and `mode` `standalone`. `version`, `role` and `modules`
follow the backends: the lowest version across the masters (the same one `INFO server` shows),
`master`, and the modules loaded on every master. Each one can be overridden in the config with
`reported-version`, `reported-role` and `reported-modules`. `reported-version` also applies to
`INFO server`, and `reported-role` to `INFO replication`. On Valkey, `reported-version` changes
`valkey_version`; `redis_version` stays as the backends report it (7.2.4 on Valkey), as on a direct
connection.

`HELLO` says `server` `valkey-proxy`, while `INFO server` keeps `server_name:valkey`. Clients and
tools read `server_name` to tell Valkey from Redis, so it stays as on a direct connection: present
for a Valkey backend, left out for a Redis one.
`proxy_version` in `INFO server` shows that the server is the proxy.
The `proxy_*` build fields are the same ones `valkey-proxy --version` prints.

`PROXY INFO [section ...] [SHARD <idx>|<ip:port>]` sends `INFO [section ...]` to every master (or
just the given one) and returns each reply unmerged: an array of label/reply pairs (a map for a
RESP3 client), labelled `<idx>:<ip>:<port>`. A shard that can't be reached gets an error entry.
`SHARD` can come before, between or after the sections.

`PROXY POOLS` returns a bulk string in INFO's `key:value` format: a `# Pools` header, `workers:<n>`,
then one `pool_db<db>_n<node>_<type>` line per backend node and pool type (`normal`, `blocking`,
`subscription`, `transaction`, `acl`), summed across worker threads. Each line carries the node's
`addr`, `gen` and `has_slots` (from the answering worker's topology snapshot), `max` (summed over the
workers that have this pool), the gauges `open`, `in_use` and `waiting`, and the counters
`acquires` (every connection handed out, including after a wait), `waits`, `handoffs`,
`wait_us_sum`, `wait_us_max`, `wait_abandoned`, `wait_failed`, `connects`, `connect_failures`,
`reconnects` and `destroys`. Counters are never reset; they keep counting when a node index is
reassigned after a failover, which `gen` makes visible.

`PROXY CONFIG GET <pattern> [<pattern> ...]` returns the proxy's own `proxy.conf` settings whose
names match any of the glob patterns (case-insensitive, `*` `?` `\`), as name/value pairs (a map
for a RESP3 client); `tls-key-file` and `tls-backend-key-file` are never shown. `PROXY CONFIG SET <parameter> <value> [<parameter>
<value> ...]` changes them at runtime, in memory only until saved. Every pair is
checked before anything changes, so one bad pair leaves all of them as they were. Errors use
Valkey's `CONFIG SET` wording (`can't set immutable config`, `Unknown option ...`). Settable:

| Setting | Accepts | Takes effect |
|---|---|---|
| `max-pipeline-inflight`, `max-multikey-payload`, `backend-connect-timeout-ms` | ≥ 1 | On the next command / connect |
| `transaction-replay-buffer-size`, `cluster-node-fail-grace-ms` | ≥ 0 | On the next transaction / refresh cycle |
| `cluster-refresh-interval-ms` | ≥ 0 | From the next cycle; 0 stops periodic refresh (a `-MOVED` still triggers one, see §11) |
| `config-command-enable` | 0 or 1 | On the next `CONFIG` command; each change is logged (turning it on with a warning that the shards' configurations may end up inconsistent, which is also logged at startup when the config file sets it to 1) |
| `min-<pool>-connection` / `max-<pool>-connection` (`normal`, `blocking`, `subscription`, `transaction`, `acl`) | min ≥ 0, 1 ≤ max ≤ `max-connection`, min ≤ max | Each worker resizes its own pools as soon as it wakes: raising `min` opens connections up to it, raising `max` hands the new room to clients waiting for a connection, lowering `max` closes idle connections past it at once and busy ones as they're released |
| `log-level` | `trace`, `debug`, `info`, `warn` (or `warning`), `error`, `critical`, `off`, any case | At once, on every thread; `GET` and `SAVE` write the name (see §9) |

The rest (listen address, `worker-thread-no`, `max-connection`, `db`, `backend-multiplexing`,
`shared-connection-per-node`, `startup-fetch-timeout-ms`, TLS, `reported-*`, the `proxy-config-*-users` lists,
`log-path`) is fixed at startup. `PROXY CONFIG HELP` prints
the syntax and the settable parameters with the values each accepts.

`PROXY CONFIG SAVE [<file>]` writes the config file the proxy was started with again, with the
settable parameters' current values: over the startup file itself, or to `<file>` (relative to the
proxy's working directory). The startup file is the template either way, so the result is a whole
config the proxy can start from: every other line, comments included, is kept, and a settable
parameter keeps its line and only gets its value replaced. A settable parameter the file doesn't
mention is appended under `# Added by PROXY CONFIG SAVE`, but only if its value changed since
startup. The file is written to a temporary file beside it and renamed over it, keeping an existing
file's permissions, so a failed save leaves the old file intact.

Who may run `PROXY CONFIG` is set in `proxy.conf`, not by the users' ACL rules on the backends:

```
proxy-config-admin-users     ops,lucas    # GET, SET, SAVE and HELP
proxy-config-readonly-users  monitor      # GET and HELP only
```

A client must first `AUTH <user> <password>` (or `HELLO ... AUTH`) as an ACL user that exists on
the backends, which check the password; the proxy then lets it in by name. Names are
comma-separated without spaces, and either line may be repeated to extend its list. Neither set
means nobody may run `PROXY CONFIG`. The default identity -- a client that never sent `AUTH`, or
went back to it with `AUTH default` -- is always refused with `-NOPERM the default user can't run
the 'proxy|config|<sub>' command`; a user in neither list (or a read-only one running `SET` or
`SAVE`) gets `-NOPERM User <name> has no permissions to run the 'proxy|config|<sub>' command (not
in ...)`. Both lists are fixed at startup: `GET` shows them, `SET` refuses them. `PROXY HELP`
itself isn't restricted.

`CLIENT LIST` and `CLIENT KILL` are in Valkey's `@admin` category, so the proxy checks them as Valkey
would. For a client logged in as a non-default user, the proxy asks Valkey: it sends the same
subcommand (`CLIENT LIST ID` / `CLIENT KILL ID`) with an id that matches no client, on the user's
own connection, so nothing is listed or killed. Each subcommand is asked about on its own, since an
ACL can allow one and not the other (e.g. `+client|list`). Any error refuses the command, and the
client gets that error. A `-NOPERM` is kept per user and subcommand on each worker for 5 seconds,
as is an answer that allows it. Other errors (e.g. `-BUSY`) aren't kept. If Valkey can't be asked
(the connection was closed, the ACL pool for that node is full, or logging in to it fails), the
command gets an error such as `-ERR backend connection closed`. Clients using the default identity
aren't checked. `INFO` isn't an `@admin` command, and `PROXY POOLS` and `PROXY INFO` have no Valkey
equivalent, so none of them is checked.

## 4. Blocking commands

Blocking commands use a separate `POOL_BLOCKING` connection pool (long-lived, kept in blocking
mode) so they don't stall the non-blocking event loop.

| Command | Notes |
|---|---|
| `BLPOP` `BRPOP` | Block until an element is available in any of the listed lists |
| `BLMOVE` `BRPOPLPUSH` | Block until a source list is non-empty, then pop and move one element |
| `BLMPOP` | Block until any of the listed lists is non-empty, then pop one or more elements |
| `BZPOPMIN` `BZPOPMAX` | Block until a member is available in any of the listed sorted sets |
| `BZMPOP` | Block until any of the listed sorted sets is non-empty, then pop one or more members |
| `XREAD ... BLOCK ...` | Block until new entries arrive on the listed streams (only uses the blocking pool when `BLOCK` is present, otherwise takes the ordinary multi-key path) |
| `XREADGROUP ... BLOCK ...` | Same, for a consumer-group read |

## 5. Pub/Sub

`(P)SUBSCRIBE` pins the client connection to a dedicated `POOL_SUBSCRIPTION` backend connection
until it unsubscribes; subsequent subscribe/unsubscribe calls on the same client connection reuse
that same pinned connection. `PUBLISH` needs no dedicated connection — it's routed by channel like
an ordinary single-key command. Sharded pub/sub (`SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH`,
`PUBSUB SHARDCHANNELS`, `PUBSUB SHARDNUMSUB`) is not supported.

A RESP2 client in subscribe mode can only run `(P)SUBSCRIBE`, `(P)UNSUBSCRIBE` and `PING` (`PING`
answers `["pong", arg]`), as on Valkey; anything else gets `-ERR Can't execute '<command>': ...`. This
holds even after another client's `HELLO 3` has switched the backend subscription connections to
RESP3, where Valkey itself would run any command. A command sent while subscribed must fit in 16KB.

## 6. Key configuration knobs (`proxy.conf`) at a glance

See the comments in `proxy.conf` at the repo root for the full picture; only the settings that
directly affect command behavior are listed here:

| Setting | Default | Effect |
|---|---|---|
| `min-normal-connection` / `max-normal-connection` | 2 / 20 | Pool used by the vast majority of read/write commands |
| `min-blocking-connection` / `max-blocking-connection` | 2 / 10 | `BLPOP` and other blocking commands |
| `min-subscription-connection` / `max-subscription-connection` | 0 / 10 | Pub/Sub |
| `min-transaction-connection` / `max-transaction-connection` | 0 / 10 | Connections pinned by transactions (see §8); when all are in use, further transactions wait for one |
| `transaction-replay-buffer-size` | 1048576 | Most bytes of queued commands kept per transaction for replaying it on the new node after `-MOVED` (see §8); 0 disables replay |
| `min-acl-connection` / `max-acl-connection` | 0 / 10 | `ACL`/`AUTH`, plus each authenticated client's dedicated per-node connections: every client logged in as a non-default user holds one per primary (and replica, for `CONFIG`/`SCRIPT`) it has used, so size `max-acl-connection` for the number of such clients per worker |
| `cluster-refresh-interval-ms` | 500 | How often (ms) the cluster topology is refreshed in the background; 0 disables periodic refresh, but a `-MOVED` from a backend still triggers one (see §11) |
| `config-command-enable` | 0 | 1 lets clients run `CONFIG GET` / `CONFIG SET`, sent to every primary and replica (see §3.3); 0 refuses them. Settable at runtime with `PROXY CONFIG SET` |
| `proxy-config-admin-users` / `proxy-config-readonly-users` | unset | ACL users (after `AUTH`) who may run every `PROXY CONFIG` subcommand / only `GET` and `HELP`; unset means nobody (see §3.4) |
| `max-connection` | 4000 | Per-worker-thread fd budget (client sockets + backend connections + listener fd(s)) |
| `max-multikey-payload` | 67108864 (64MB) | Largest command held in full before forwarding (multi-key fan-out such as `MGET`/`MSET`/`DEL`, blocking commands, `AUTH`, `SCRIPT`, `FUNCTION`, `COMMAND`); a larger one gets `-ERR command too large` |
| `backend-multiplexing` | yes | Single-key and fan-out commands share a fixed set of connections per node and run concurrently within a pipeline (see §7) |
| `shared-connection-per-node` | 4 | Size of that shared pool, per node (per db, per worker thread); fixed, a restart is needed to change it |
| `max-pipeline-inflight` | 256 | Most commands one client may have in flight before the proxy stops reading from it |
| `log-level` | info | Lowest level logged: `trace`, `debug`, `info`, `warn`, `error`, `critical`, `off` (see §9). Settable at runtime with `PROXY CONFIG SET` |
| `log-path` | unset | Write to a file instead of stderr: a directory means `<dir>/valkey-proxy.log`, anything else is the file itself; rotated daily (see §9) |

## 7. Pipelining and backend multiplexing

With `backend-multiplexing yes` (the default):

- **Which commands are multiplexed**: single-key commands, and the fan-out commands in §2 (`MGET`, `MSET`, `DEL`, `EXISTS`, ...), whenever the whole command fits in 16KB. Instead of checking a connection out of the normal pool for one request, they are written to one of `shared-connection-per-node` connections to the target node, many requests at a time. Replies come back in write order on each connection.
- **Pipelines run concurrently**: a client's pipelined commands are all sent at once, across nodes, rather than one after the other. Replies are still returned to the client in command order.
- **Per-key order**: the shared connection is chosen by `slot % shared-connection-per-node`, so every command on one key, from any client, goes down the same connection and runs in the order the proxy received it.
- **Everything else is a barrier**: any other command in a pipeline (keyless commands, blocking commands, `SUBSCRIBE`, `AUTH`/`ACL`/`HELLO`/`SELECT`, `EVAL`, commands larger than 16KB, ...) waits until every reply before it has been written to the client, then runs exactly as with multiplexing off. The same applies to clients in a transaction or subscribed, and clients that `AUTH`ed as a non-default user.
- **Backpressure**: the proxy stops reading a client's commands while it has `max-pipeline-inflight` in flight, or more than 4MB of replies waiting to be written to it.
- **Failures**: if a shared connection breaks, or its node is replaced in a failover, every request in flight on it gets an `-ERR` reply (the client stays connected) and the connection is reopened on next use.
- **RESP3**: once a client has switched to RESP3 with `HELLO 3`, shared connections switch too (a `HELLO 3` queued ahead of the next request on each); RESP2 clients' replies are converted back as before.

`PROXY POOLS` reports the shared pool as `pool_db<N>_n<N>_shared`, where `open` is the number of connected shared connections and `in_use` the number of requests currently in flight on them.

With `backend-multiplexing no`, every command is handled one at a time per client on a connection checked out of the normal pool, as before.

## 8. Transactions

`MULTI` / `EXEC` / `DISCARD` / `WATCH` / `UNWATCH` work as on a Valkey cluster: a transaction runs
on one backend connection, pinned to the client from its first `WATCH` or first queued command until
`EXEC`, `DISCARD` or `UNWATCH`.

- **One slot**: every key in the transaction, including `WATCH`ed keys, must hash to the same slot.
  The first key used picks the slot and its node. A command with a key in another slot gets
  `-CROSSSLOT`.
- **What can be queued**: commands with keys (single-key, same-slot multi-key such as `MGET`/`MSET`/`DEL`,
  blocking commands, `EVAL`/`FCALL` with keys), and keyless commands that run on the transaction's
  node, as on the node a client is connected to: `PING`, `ECHO`, `TIME`, `UNWATCH`, `EVAL`/`FCALL`
  with no keys, `DBSIZE`, `INFO`, `KEYS`, `SCAN`, `RANDOMKEY`, `SLOWLOG GET`/`LEN`,
  `COMMANDLOG GET`/`LEN`, `MODULE LIST`, `SCRIPT EXISTS`, `FUNCTION LIST`/`DUMP`/`STATS` (and their
  `HELP`). Inside a transaction these answer for that one node only, not for the whole cluster.
  Anything else (`SCRIPT LOAD`, `CONFIG`, `FLUSHALL`, `CLIENT`, `SELECT`, `HELLO`, `AUTH`, `ACL`,
  Pub/Sub, ...) gets an error.
- **Keyless commands before the first key**: they are answered `+QUEUED` by the proxy and sent to
  the node together with the first keyed command. A transaction with no key at all runs, at `EXEC`,
  on any primary. An error such a command gets from the backend (a wrong number of arguments, for
  example) then shows up as `-EXECABORT` at `EXEC`, not as an error when it was queued.
- **Rejected commands**: a command rejected inside `MULTI`, by the proxy or by the backend, fails the
  transaction, and `EXEC` returns `-EXECABORT Transaction discarded because of previous errors.`.
  Errors raised while `EXEC` runs (for example `-WRONGTYPE`) come back as elements of `EXEC`'s array,
  as on Valkey.
- **`MULTI` is sent late**: the proxy answers `MULTI` itself and sends it to the backend just before
  the first queued command (or `EXEC`), as a separate request.
- **Lost connection**: if the pinned connection breaks, a `WATCH` on it is lost and `EXEC` returns nil
  (the client retries, as after any `WATCH` abort); a `MULTI` on it fails and `EXEC` returns
  `-EXECABORT`.
- **Slot moved (`-MOVED`)**: commands keep going to the node picked at the start. If the slot has
  moved since, the backend answers `-MOVED`, having run nothing. A transaction without `WATCH` is
  then replayed on the new node from the queued commands, and the client sees the normal replies.
  Replay is skipped, and the `-MOVED` returned, when the transaction has more than
  `transaction-replay-buffer-size` bytes of queued commands, the new node isn't in the proxy's
  topology yet, or it has already been redirected twice. A transaction's first `WATCH` that gets
  `-MOVED` is sent again to the new owner (the client sees `+OK`; `-TRYAGAIN` when the new node isn't
  in the topology yet, or after two redirects). Once a `WATCH` is in place it stays on the node it ran
  on: if the slot moves after it, `EXEC` returns nil instead (a later `WATCH` that gets `-MOVED` is
  answered `+OK`), and the client retries, as after any `WATCH` abort. Every `-MOVED` also updates the
  proxy's slot map and triggers a topology refresh, so only the first transaction after a move pays
  for it.
  `-ASK` and `-TRYAGAIN` (a slot migration in progress) are returned as-is. Outside transactions,
  `-MOVED` and `-ASK` are followed by the proxy (see §11).
- **RESP3**: a RESP2 client gets each element of `EXEC`'s reply converted like the reply to the
  command queued in its position.
- **ACL users** run their transactions on their own per-node connections instead of the transaction
  pool.
- `CLIENT INFO` / `CLIENT LIST` show `flags=x` and `multi=<queued count>` inside `MULTI`, and
  `watch=<key count>` after `WATCH`.

Known limitations:

- A client that `WATCH`es and never runs `EXEC`/`DISCARD`/`UNWATCH` keeps a transaction-pool
  connection until it disconnects.
- For a multi-key command with more than 512 keys inside `MULTI`, the proxy checks only the first
  512 keys' slots; a later key in another slot is caught by the backend's `-CROSSSLOT`.

## 9. Logging

All of the proxy's output is leveled log lines, with two exceptions. A `log-path` that can't be
opened at startup is reported as plain text on stderr before the proxy exits. And when the proxy
logs to a terminal (no `log-path`, stderr is a tty), it first draws its startup logo: a client,
the proxy and a three-shard valkey-cluster, with the version, commit, listener, pid, worker count
and seed node in the proxy's box. The logo is never written to a log file or to a redirected stderr; the startup
line below carries the same facts there.

**Format.** Each line uses the valkey-proxy log format, `[%Y-%m-%d %T.%e][%t][%l][%n] [%g:%#] %v`:

```
[2026-12-01 10:00:00.123][123456][info][main] [src/valkey-proxy.c:412] logging: level=info output=stderr
```

The fields are local time with milliseconds, the OS thread id, the level, the logger name, the
source file and line, and the message. Control characters in the message are escaped (`\n`,
`\r`, `\t`, `\xNN`), so one entry is always exactly one line. Each line is built in full and
written with a single `write()`, so lines from different threads never interleave. A message
longer than about 8 KB is cut and ends in `...(truncated)`.

The logger name says which part of the proxy wrote the line:

| Logger | Covers |
|---|---|
| `main` | Startup, threads |
| `config` | `proxy.conf`, `PROXY CONFIG` |
| `cluster` | Topology discovery and refresh |
| `pool` | Connection pools, multiplexing, backend connections |
| `valkey-proxy` | Client commands |

**Levels.** `trace`, `debug`, `info`, `warning`, `error`, `critical` (as logged), plus `off`.
`log-level` (default `info`) sets the lowest level logged; it is written `warn` or `warning` in
`proxy.conf`, and `PROXY CONFIG SET log-level <level>` changes it at runtime. The first line logged
at startup (at `info`) gives the version, commit, whether the tree had local changes, build id,
pid, port and worker count; the second states the level and the output.

What each level carries:

| Level | Logged |
|---|---|
| `critical` | The proxy, or one of its worker threads, can't go on: a bad `proxy.conf`, a listener that can't bind, an unreachable seed node at startup, a worker thread that fails to start or whose event loop fails |
| `error` | An operation failed and was given up: out of memory (the client's command gets `-ERR out of memory`), `accept()` errors (logged once per run of the same error), `PROXY CONFIG SAVE` failures |
| `warning` | Something was dropped, cut short or retried: a backend that can't be reached or that drops a connection, a command failed by a backend error, topology refresh failing (once when it starts failing, then `info` when it recovers), a `CLUSTER NODES` reply over 64 KB, more keys than a multi-key command handles, `MAX_NODES` / `MAX_REPLICAS` reached |
| `info` | Startup settings, topology changes, one line per worker and db when its pools are ready (node and connection count), backend connections destroyed or reconnected, clients connecting and disconnecting, `PROXY CONFIG SET` / `SAVE` |
| `debug` | Each pool as it is set up (per worker, node and pool type), replica `CONFIG` pools opened, non-master nodes skipped while reading `CLUSTER NODES`; per command: the command log line (below), each pool connection taken and given back, each new on-demand backend connection, clients waiting for a full pool, refreshes that found no change, refused logins (user name only) |
| `trace` | The command log's arguments (below) |

**Command log.** At `debug`, every client command gets one line when the first byte of its reply
is sent (for a multiplexed command, when its reply arrives from the backend):

```
[...][debug][valkey-proxy] [src/cmdlog.c:96] cmd=GET route=10.0.0.5:7001 slot=1234 client=127.0.0.1:52344 latency_us=183 status=OK
```

| Field | Meaning |
|---|---|
| `cmd` | Command name |
| `route` | For a single-key command, the primary and slot it went to; otherwise its kind: `multi-key`, `no-slot`, `blocking`, `pubsub`, `acl` or `txn` |
| `client` | Client address (`ip:port`, or the Unix socket path) |
| `latency_us` | Microseconds from dispatch to the reply |
| `status` | `OK`, `ERR:<code>` for an error reply (only its first word, such as `ERR:MOVED` or `ERR:WRONGTYPE`), or `closed` if the client went away first |

At `trace`, each command also gets a line with its arguments (`cmd=... client=... args=...`), each
cut to 64 bytes, with secrets written as `***` (see "Redaction"). Replies are never logged.

**Output.** Logs go to stderr unless `log-path` is set. A directory, or a path ending in `/`,
means `<dir>/valkey-proxy.log`; anything else is used as the file. The proxy appends to the file,
creating it if needed, and both stdout and stderr point at it, so the proxy's other output goes
there too. If the file can't be opened, the proxy refuses to start.

**Rotation.** The proxy rotates the file itself, daily. At local midnight (or the first write after
it) the file is renamed to `<file>.YYYY-MM-DD`, named after the day it holds, and a new file is
started. If that name is taken, `.1`, `.2`, ... is appended. A file left over from an earlier day
is archived the same way when the proxy starts. Archives are never deleted by the proxy. If a
rotation fails, the proxy keeps writing to the current file, logs an error and tries again the
next day.

**Redaction.** Secrets are never logged:

- At `info` and above, no command contents are logged. At `debug`, only the command name is.
- At `trace`, the following arguments are written as `***` (see `log_arg_is_secret()` in
  `src/log.c`):
  - every argument of `AUTH`;
  - the user and password after `HELLO ... AUTH`;
  - the value of a password-like parameter in `CONFIG SET`: `requirepass`, `masterauth`,
    `masteruser`, `primaryauth`, `primaryuser`, the `tls-*-pass` parameters, and anything ending
    in `password`;
  - the arguments after `MIGRATE ... AUTH` / `AUTH2`;
  - `ACL SETUSER` password and hash rules (`>`, `<`, `#`, `!`).
- Replies are never logged, since some carry secrets (`CONFIG GET requirepass`).

## 10. Stopping the proxy

`SIGTERM` (what `kill`, `systemctl stop` and container runtimes send) and `SIGINT` (Ctrl+C) stop
the proxy the way they stop valkey-server: the signal is only noted where it arrives, and the main
thread then

1. logs `received SIGTERM, shutting down` (or `SIGINT`) at `warning`;
2. closes the TCP and Unix listen sockets and removes the Unix socket file;
3. logs `valkey-proxy is now ready to exit, bye bye...` and exits with code 0.

Client and backend connections are closed as the process exits: requests still in flight get no
reply, and open transactions and subscriptions end, just as when valkey-server itself shuts down.
A second `SIGINT` while shutting down exits at once with code 1.

A signal that arrives during startup, before the cluster topology has been fetched, still ends the
process at once (exit status 143 for `SIGTERM`); one that arrives later in startup is handled as
soon as the proxy starts accepting clients.

## 11. Slot migration: `-MOVED` and `-ASK`

While a slot is being migrated, or after it has moved, a backend can answer `-MOVED <slot> <host:port>`
or `-ASK <slot> <host:port>`. Clients see the proxy as a standalone server and can't follow either,
so the proxy follows them itself: **a client never gets `-MOVED` or `-ASK`** (outside a transaction,
see §8).

- **`-MOVED`** (the slot now lives on another primary): the worker points its own slot map at the new
  owner straight away, so its next commands for the slot go there, and asks for a topology refresh
  so every worker learns it. The command is then resent to the new owner.
- **`-ASK`** (the slot is migrating and this key is already on the importing node): the command alone
  is resent to the importing node, preceded by `ASKING`. The slot map isn't changed.
- **Topology refresh on `-MOVED`**: the refresh runs even with `cluster-refresh-interval-ms 0`, which
  only turns periodic refresh off. Requests close together share one `CLUSTER NODES` fetch, with at
  least 100ms between fetches.
- **Where it applies**: single-key commands, same-slot multi-key commands (`EVAL`, `RENAME`, ...),
  each per-slot piece of fan-out commands (`MGET`, `MSET`, `DEL`, `EXISTS`, ...), blocking commands
  (a `BLPOP` waiting on a slot that moves away gets `-MOVED` from Valkey and is sent again to the new
  owner), and the commands of clients logged in as their own ACL user. Both with and without
  `backend-multiplexing`. Pipelined replies stay in command order.
- **When the proxy can't follow**: after 3 redirects for one command, when the address isn't a node
  the proxy knows (yet), or for a single-key command over 16KB that isn't multiplexed (it is streamed
  to the backend as it arrives, so the proxy never holds all of it), the client gets
  `-TRYAGAIN cluster topology is changing, please retry` instead. A `-MOVED` still corrects the slot
  map and triggers a refresh first, so a retry goes through.
- **Fan-out replies**: if a piece of `MGET`, `LCS` or `DEL`/`EXISTS`/`TOUCH`/`UNLINK` fails, the
  client gets that error rather than a nil, an empty string or a count that leaves the piece out.

Known limitations:

- During a migration, a command with several keys in one slot gets `-TRYAGAIN Multiple keys request
  during rehashing of slot` when some of its keys have already moved and some haven't. Valkey itself
  answers this (no node holds all the keys), and the proxy passes it on; clients retry `-TRYAGAIN`.
- A blocking command sent again after a redirect starts its timeout over, so it can wait a little
  longer in total than asked.
- Inside a transaction, `-ASK` and `-TRYAGAIN` are returned as they are (see §8).
