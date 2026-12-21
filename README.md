# valkey-proxy

A single-threaded, non-blocking proxy for Valkey/Redis Cluster written in C. It routes commands to the correct shard based on CRC16 key hashing, handles `MOVED` redirects automatically, and fans out multi-key commands across nodes.

## Build

Requires GCC and (optionally) OpenSSL for TLS support. Supported on Linux, macOS, and BSD.

```bash
make            # build → produces ./valkey-proxy
make NO_TLS=1   # build without TLS support
make clean      # remove binary
```

### RDMA (Linux only)

The default build has no RDMA dependency. Install the `librdmacm` and `libibverbs`
development packages and a driver for your RDMA NIC, then build with
`make USE_RDMA=1` (optionally `NO_TLS=1`). Use a clean build when changing TLS flags.

The TCP (`bind` / `port`) and RDMA (`rdma-bind` / `rdma-port`) listeners can
run together. `rdma-port` defaults to 0 (off). `rdma-bind` accepts one address;
omitting it binds RDMA to a wildcard, independently of `bind`. Use `port 0`
with a nonzero `rdma-port` for an RDMA-only frontend. TLS does not wrap the
RDMA listener.

```conf
bind 192.168.2.100
port 7777
rdma-bind 192.168.2.100
rdma-port 7778
# Optional tuning (matches Valkey's rdma-rx-size and rdma-completion-vector):
# rdma-rx-size 1048576
# rdma-completion-vector -1

server-ip 192.168.1.100
server-port 6379
backend-transport rdma
```

`rdma-rx-size` configures the per-connection RDMA RX transfer buffer size in bytes
(range `65536..16777216`, default `1048576`); larger values reduce stop-and-wait
window resets on large payloads. `rdma-completion-vector` selects the CQ interrupt
vector (`-1..1024`, default `-1` for round-robin across available vectors).

Backend transport defaults to `tcp`. `server-ip` and `server-port` always
specify the seed's TCP endpoint. The proxy uses TCP for `CLUSTER NODES` and,
in RDMA mode, queries each primary and replica with `CONFIG GET rdma-port`
over TCP at startup and on refresh. The backend ACL must permit these
commands on the discovery connections. The proxy dials the IP advertised by
`CLUSTER NODES` at the returned RDMA port, so each node must listen for RDMA
on its advertised IP. Startup requires a positive RDMA port for each
discovered node, and data connections never fall back to TCP.

The wire protocol is Valkey's native RDMA transport (`make BUILD_RDMA=yes`),
not the large-object module. Clients can use `valkey-cli --rdma -h <proxy> -p <rdma-port>`.
`make USE_RDMA=1 test-transport` builds `run-transport`; run it as
`./run-transport <proxy> <port> tcp|rdma` against both listeners with each backend
transport. It covers four concurrent connections with byte-for-byte 1 KiB SET/GET
checks, large values, pipelining, fan-out, transactions, RESP3 and Pub/Sub.
`./run-transport --bgsave-only <valkey-node> <port> tcp|rdma` checks the
BGSAVE reply directly on an isolated Valkey node. It writes an RDB; do not
run it on a shared backend. The proxy does not route BGSAVE.

### Code style

Sources are formatted with `clang-format` (config in `.clang-format`, based on Valkey's style).

```bash
make format        # format src/ and test/ in place
make format-check  # fail if any file is not formatted (for CI)
git config blame.ignoreRevsFile .git-blame-ignore-revs   # skip the bulk-format commit in git blame
```

### Regenerating the ACL CAT table

`ACL CAT [category]` is answered by the proxy from `src/acl_cat_data.h`, which lists only the commands `docs/COMMANDS.md` marks as supported. After adding a command to `COMMANDS.md`, regenerate it against a Valkey node that loads the bloom/json/search modules (Python 3, standard library only), then rebuild:

```bash
tools/gen_acl_cat.py --host <valkey-host> --port <port>
make
```

## Configuration
Create a `proxy.conf` file before starting the proxy. All four parameters are required:

```
# One node in the Valkey cluster (used to discover the full topology)
server-ip    192.168.1.100
server-port  6379

# Address clients connect to
bind  192.168.1.200
port  7777
```
`server-ip` accepts an IPv4 address or a DNS hostname of up to 253 characters,
for example `valkey-0.valkey-headless.session-storage.svc.cluster.local`.
Hostnames are resolved to IPv4 addresses on every new connection, including
periodic topology refresh, so a changed seed address is picked up without a
proxy restart. Each returned address is tried until a connection succeeds.

The proxy refuses to start if `server-port` or `port` is missing or outside
1-65535, or if the file contains an option it doesn't know. Option names use
`-` throughout (for example `max-connection`, not `max_connection`).
The backend connection timeout applies to each TCP connection attempt; DNS
resolution uses the system resolver's timeout.

Run `make test-config` for standalone configuration and hostname connection tests
(no running Valkey cluster required).

Optional parameters:
```
worker-thread-no  1    # number of worker threads (default: 1)
db                0    # default database (default: 0)

# Connection pool sizes
min-normal-connection        2
min-blocking-connection      2
min-subscription-connection  0
min-transaction-connection   0
min-acl-connection           0

# TLS (client ↔ proxy)
tls-enabled  no
# tls-cert  /etc/ssl/certs/proxy.crt
# tls-key   /etc/ssl/private/proxy.key

# Unix domain socket (optional)
# unix-socket  /tmp/valkey-proxy.sock
```

## Run

```bash
./valkey-proxy proxy.conf
./valkey-proxy --version   # v=<version> stage=<stage> sha=<commit> tls=... bits=... build=...
```

The version lives in `src/version.h` (edit it when cutting a release); the git commit and
build id are generated into `build/release.h` by `tools/mkreleasehdr.sh` on every `make`.

## Integration Tests

Build the test runner once; then point it at any running proxy:

```bash
make test                              # compiles → ./run-test
./run-test -h=<proxy-ip> -p=<proxy-port> [--cluster=<node-ip:port>]
```

Example:

```bash
./run-test -h=192.168.1.200 -p=7777                              # default suites
./run-test -h=192.168.1.200 -p=7777 --cluster=192.168.1.200:6379 # + AUTH / HELLO AUTH as real ACL users
```

### Options

| Option | Meaning |
|---|---|
| `-h=<host>` | proxy IP address (default `127.0.0.1`) |
| `-p=<port>` | proxy port (default `7777`) |
| `--cluster=<host:port>` | **optional**, any *backend* cluster node (not the proxy) — enables the tests that need a real non-default ACL user, see below |
| `--reported=<host:port>` | **optional**, a second proxy whose config sets `reported-version 8.0.2`, `reported-role replica` and `reported-modules search:10002,json`: checks that HELLO and INFO report the overrides (without it those tests SKIP) |
| `--bloomfilter` / `--json` / `--search` | run that module suite |
| `--string` / `--pubsub` | run only that suite |

Giving any suite option (`--bloomfilter`, `--json`, `--search`, `--string`, `--pubsub`) runs
**only** the selected suites — the default suites are skipped. Several can be combined, e.g.
`./run-test --bloomfilter --json -h=... -p=...`. `--cluster` and `--reported` are not suite
options and can be added to any run.

The runner prints a per-test result followed by a summary:

```
Running integration tests against proxy 10.30.50.180:7777

=== Bitmap Tests ===
  [PASS] SETBIT: set bit 7 to 1, returns prev value 0
  [PASS] GETBIT: get set bit returns 1
  ...
  [SKIP] AUTH as a real ACL user (needs --cluster=<host:port>)
  ...

========================================
Total: Passed: 868, Failed: 0
========================================
```

Exit code is `0` when all tests pass, `1` when any test fails. `[SKIP]` lines are not counted
as either.

### ACL user tests (`--cluster`)

Tests for `AUTH user pass` and `HELLO <ver> AUTH user pass` need a non-default user that exists on
**every** cluster node (ACLs are per node), and the proxy itself never forwards
`ACL SETUSER`/`DELUSER`. With `--cluster=<node>`, the runner (`test/acl/acl_fixture.c`) talks to
the cluster directly:

1. reads `CLUSTER NODES` from that node (masters and replicas; nodes flagged
   `fail`/`noaddr`/`handshake` are skipped),
2. creates two temporary users on every node before any suite runs:
   - `tc-proxy-acl` — full access (`~* &* +@all`)
   - `tc-proxy-acl-ro` — read-only (`~* +@read +@connection +acl|whoami`); a `SET` from a client
     logged in as this user must come back `-NOPERM`, which proves its traffic really runs on its
     own ACL connections rather than the shared default-identity pools,
3. deletes both users again after all suites have finished.

Without `--cluster` those tests print `[SKIP]` and everything else runs as before — the option
**writes ACL state on the backend**, which is why it is opt-in. If a run is interrupted (e.g.
Ctrl-C) the two users are left behind; the next `--cluster` run resets and removes them, or
remove them by hand with `ACL DELUSER tc-proxy-acl tc-proxy-acl-ro` on each node.

### RESP3 ordering note

The `resp3` suite runs last on purpose: its first successful `HELLO 3` flips a process-wide,
sticky "backend speaks RESP3" flag in the proxy, so every other suite runs against a proxy that has
never negotiated RESP3. For the same reason some RESP3 paths (e.g. the very first `HELLO 3` being a
`HELLO 3 AUTH ...`, which doubles as the RESP3 probe) are only really exercised on a **freshly
started** proxy — restart it before a run to cover them.

### Module tests

Bloom Filter, JSON and Search tests are **not** included in the default run. They require the
Bloom Filter module (RedisBloom/ValkeyBloom), the JSON module (RedisJSON/ValkeyJSON) and the
Search module to be loaded on the cluster, and must be invoked explicitly:

```bash
./run-test --bloomfilter -h=<proxy-ip> -p=<proxy-port>
./run-test --json        -h=<proxy-ip> -p=<proxy-port>
./run-test --search      -h=<proxy-ip> -p=<proxy-port>

# Several modules in one run (default suites are NOT included)
./run-test --bloomfilter --json -h=<proxy-ip> -p=<proxy-port>
```
