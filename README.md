# valkey-proxy

A single-threaded, non-blocking proxy for Valkey/Redis Cluster written in C. It routes commands to the correct shard based on CRC16 key hashing, follows `MOVED` and `ASK` redirects itself, and fans out multi-key commands across nodes.

## Install from packages

RPM and DEB packages for x86_64 and ARM are attached to the
[GitHub releases](https://github.com/valkey-io/valkey-proxy/releases), starting with the first release
made after packaging was added. There is no apt or yum repository, and the packages are not signed.

| Distribution | File name contains |
|---|---|
| RHEL, Oracle Linux, Rocky Linux, AlmaLinux 8 / 9 / 10 | `el8` / `el9` / `el10` |
| Amazon Linux 2023 | `amzn2023` |
| Fedora 44 / 45 | `fc44` / `fc45` |
| openSUSE Leap 16.0 / 16.1 | `lp160` |
| Debian 12 / 13 | `bookworm` / `trixie` |
| Ubuntu 22.04 / 24.04 | `jammy` / `noble` |

Download the package and `SHA256SUMS` from the same release, and check the file. This finds a damaged
download; it doesn't prove who built the package.

```bash
sha256sum --check --ignore-missing SHA256SUMS
```

Install it (the file names are examples):

```bash
sudo dnf install ./valkey-proxy-0.2.0-1.el9.x86_64.rpm                             # RHEL family, Fedora, Amazon Linux
sudo zypper install --allow-unsigned-rpm ./valkey-proxy-0.2.0-1.lp160.x86_64.rpm   # openSUSE
sudo apt install ./valkey-proxy_0.2.0-1.noble_amd64.deb                            # Debian, Ubuntu
```

The service is neither enabled nor started. Set `server-ip` and `server-port` in
`/etc/valkey-proxy/proxy.conf` to a node of your cluster, and `bind` to the address that clients connect
to (`127.0.0.1` in the packaged file). Then start it:

```bash
sudo systemctl enable --now valkey-proxy
sudo journalctl -u valkey-proxy   # its log
```

While the cluster node can't be reached, systemd restarts the proxy every 5 seconds. After editing the
file, run `sudo systemctl restart valkey-proxy`. An upgrade restarts the service if it is running and
keeps your edited `proxy.conf`; on Debian and Ubuntu it asks first if the packaged file changed too.

- **PROXY CONFIG** needs a user listed in `proxy-config-admin-users`. `PROXY CONFIG SAVE` writes
  `/etc/valkey-proxy/proxy.conf`.
- **Port**: use 1024 or higher. The service has no capabilities, so it can't bind a lower port.
- **Unix socket**: set `unix-socket /run/valkey-proxy/valkey-proxy.sock`. Only root and the `valkey-proxy`
  user can connect to it.
- **Log file**: with `log-path /var/log/valkey-proxy/` the proxy writes `valkey-proxy.log` there and
  rotates it daily by itself. Old files are never deleted: remove them yourself.
- **TLS key**: `tls-key` must be readable by the `valkey-proxy` user. Don't keep it in `/etc/valkey-proxy`,
  where that user can replace any file; use for example a directory under `/etc/ssl` or `/etc/pki`:

  ```bash
  sudo install -d -m 0750 -g valkey-proxy /etc/ssl/valkey-proxy
  sudo install -m 0640 -g valkey-proxy proxy.key /etc/ssl/valkey-proxy/
  ```

  TLS for clients has a known problem, see [issue #17](https://github.com/valkey-io/valkey-proxy/issues/17).

To build the packages yourself, see [packaging/README.md](packaging/README.md).

## Build

Requires GCC and (optionally) OpenSSL for TLS support. Supported on Linux, macOS, and BSD.

```bash
make            # build → produces ./valkey-proxy
make NO_TLS=1   # build without TLS support
make install    # install to /usr/local; also takes PREFIX and DESTDIR
make clean      # remove binary
```

Pass the same flags to `make install` as to `make` (for example `NO_TLS=1`), or it rebuilds with other
settings. `CPPFLAGS`, `CFLAGS` and `LDFLAGS` are added to the built-in flags, also when they are set in
the environment.

### Memory-leak testing (sanitizer builds)

```bash
make SANITIZER=address    # ASan + LeakSanitizer: leaks, use-after-free, buffer overflows
make SANITIZER=leak       # LeakSanitizer only: leaks, almost no slowdown
make SANITIZER=undefined  # UBSan
make SANITIZER=thread     # TSan: data races
```

Switching between a normal and a sanitizer build rebuilds every object automatically.

To check for leaks in one step, against a running cluster:

```bash
make sanitizer-test CONF=proxy.conf                                    # run-test -h=<bind> -p=<port> from the config
make sanitizer-test CONF=proxy.conf ARGS="-h=127.0.0.1 -p=7777 --acl"  # pass run-test arguments
make sanitizer-test CONF=proxy.conf SANITIZER=leak                     # LeakSanitizer only
```

This builds `./valkey-proxy` with the sanitizer and `./run-test`, starts the proxy, runs the tests through it, stops it with SIGTERM and prints the leaks found (with stack traces) followed by a summary:

```
========================================
Leak check: PASSED (no leaks, no sanitizer errors)
run-test:   PASSED
========================================
```

It exits non-zero when a leak, another sanitizer error or a failed test was found.

To check by hand instead, run the sanitizer build as usual and stop it with `kill -TERM <pid>` or a single Ctrl+C (a second Ctrl+C exits at once, without the leak check). LeakSanitizer prints the leaks to stderr on exit, which is the log file when `log-path` is set.

CI runs the same check in the `test-sanitizer-address` job of `.github/workflows/ci.yml`: the same test steps as the integration job (see [CI steps](#test-groups---group-and-ci-steps)) with the proxies built with `SANITIZER=address`. Every step stops its proxies with SIGTERM and fails if they wrote a sanitizer report; `tools/ci/integration.sh sanitizer` then fails the job if any step's proxies did (the reports are printed in the log and uploaded with the job's artifacts). Locally, `make SANITIZER=address valkey-proxy run-test && tools/ci/integration.sh all` does the same.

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
Run `make test-platform-cond` to check the topology refresh timer on the build host.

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

### Container image

Multi-arch images (`linux/amd64`, `linux/arm64`) are published to
`ghcr.io/valkey-io/valkey-proxy` for every release. The proxy reads `/proxy.conf` by default:

```bash
docker run --rm -v "$PWD/proxy.conf:/proxy.conf:ro" -p 7777:7777 ghcr.io/valkey-io/valkey-proxy:latest
```

The [Image workflow](.github/workflows/image.yml) builds and tests the image for pull requests and pushes to
`main` that touch it, without publishing it. To test an image locally:

```bash
docker build -t valkey-proxy:test .
tools/test-image.sh valkey-proxy:test
```

## Releasing

Before the first release, add a repository tag ruleset for `v*` that restricts tag creation, updates, and
deletion to the maintainers team. Release tags can publish `:latest`, so the tag ref must be protected
independently of this workflow.

1. Set these in `src/version.h` and merge it to `main`:
   - `PROXY_VERSION`: the new version, such as `0.2.0`, also for a pre-release.
   - `PROXY_VERSION_NUM`: the same as `0x00MMmmpp`, one byte each for major, minor and patch:
     `0x00000200` for `0.2.0`.
   - `PROXY_RELEASE_STAGE`: `rc1`, `rc2`, ... for a pre-release, `ga` for a release. `--version`, `INFO`
     and the log show it. Set it back to `dev` after the release.
2. Tag that commit and push the tag:

   ```bash
   git tag v0.1.0
   git push origin v0.1.0
   ```

The [Release workflow](.github/workflows/release.yml) fails if the tag doesn't match `PROXY_VERSION`; it
doesn't check the other two.
Otherwise it builds and tests the image and the [RPM and DEB packages](packaging/README.md) natively on
amd64 and arm64 runners. Only if all of them pass, it tags the image as `:X.Y.Z`, `:X.Y` and `:latest`, and
creates the GitHub release with the packages and generated notes. A pre-release tag must end in `-rcN`: `v0.2.0-rc1`
needs `PROXY_VERSION` set to `0.2.0`, is pushed only as `:0.2.0-rc1`, and is marked as a pre-release.
Release notes are grouped by PR label (`enhancement`, `bug`) as configured in
[.github/release.yml](.github/release.yml).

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
| `--group=<group>[,<group>...]` | **optional**, run only these groups of the default suites (default: all), see [below](#test-groups---group-and-ci-steps) |
| `--bloomfilter` / `--json` / `--search` | run that module suite |
| `--string` / `--pubsub` | run only that suite |
| `--redirect` | run only the MOVED / ASK suite (also part of the default run), see below |

Giving any suite option (`--bloomfilter`, `--json`, `--search`, `--string`, `--pubsub`) runs
**only** the selected suites — the default suites are skipped. Several can be combined, e.g.
`./run-test --bloomfilter --json -h=... -p=...`. `--cluster` and `--reported` are not suite
options and can be added to any run.

### Test groups (`--group`) and CI steps

The default suites' tests fall into five groups, by what they need besides the proxy.
`--group` runs only the ones given; CI runs one group per step, so each step reports its own
counts:

| CI step | `--group` | Needs | Tests |
|---|---|---|---|
| 1 | `base` | nothing but the proxy | every test the run without options runs |
| 2 | `cluster` | `--cluster` | AUTH / HELLO AUTH / transactions as real ACL users, the CLIENT LIST admin check, ACL scope, MOVED / ASK, PUBSUB NUMSUB with subscribers on every primary |
| 3 | `reported` | `--reported` | `reported_*` overrides |
| 4 | `replica` | `--cluster`, a cluster with replicas | SCRIPT LOAD / FLUSH and CONFIG reaching the replicas |
| 5 | `proxy-config` | `--cluster`, a proxy started with `proxy-config-admin-users tc-proxy-acl` and `proxy-config-readonly-users tc-proxy-acl-ro` | PROXY CONFIG as allowed users, and the CONFIG passthrough their admin turns on |

Step 6 (`base-nomux`) runs the `base` group again, on proxies started with
`backend-multiplexing no`, so single-key and fan-out commands go over `POOL_NORMAL` connections
instead of the shared ones. The module suites run after them, in a step of their own.
`tools/ci/integration.sh test <group>` (or `base-nomux`, `modules`) runs one step locally as CI does: it starts both proxies, runs the step, stops the
proxies and prints `Step <group>: Passed: N, Failed: N, Skipped: N`; `tools/ci/integration.sh summary`
prints the table of the steps run so far, which CI also adds to the job's summary page. Every step
starts on fresh proxies, so each one runs on a proxy that has never negotiated RESP3 (see
[RESP3 ordering note](#resp3-ordering-note)).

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

### MOVED / ASK tests (`--cluster`)

The `redirect` suite (`test/cluster_redirect/test_redirect.c`) needs `--cluster` and at least two
primaries; without them it prints `[SKIP]`. It migrates the slot of `{rdr}` to another primary by
talking to the nodes directly (`CLUSTER SETSLOT IMPORTING` / `MIGRATING`, `MIGRATE`,
`CLUSTER SETSLOT NODE`), checks through the proxy that commands get their normal replies while the
slot migrates (`-ASK`) and after it has moved (`-MOVED`), and moves it back at the end. It covers
single-key commands and pipelines, fan-out commands, an ACL user's commands, a `BLPOP` whose slot
moves while it waits, `OBJECT ENCODING` (never multiplexed) and a `SET` over 16KB.

- For the backend to really answer `-MOVED`, the suite turns periodic refresh off while it runs
  (`PROXY CONFIG SET cluster-refresh-interval-ms 0` as `tc-proxy-acl`, then puts the old value
  back), so start the proxy with `proxy-config-admin-users tc-proxy-acl`, as
  `tools/ci/integration.sh` does. Without it the suite still runs, with a `[NOTE]`.
- Run it against a proxy with `backend-multiplexing yes` and again with `no`: the two send most of
  these commands different ways.

### RESP3 ordering note

The `resp3` suites (`resp3`, and `resp3_cluster` with `--cluster`) run last on purpose: its first successful `HELLO 3` flips a process-wide,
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
