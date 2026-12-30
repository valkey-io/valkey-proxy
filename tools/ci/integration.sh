#!/usr/bin/env bash
# Bring up a local Valkey cluster plus two valkey-proxy instances and run the
# integration test suites against them. Used by .github/workflows/ci.yml and
# meant to be run the same way locally (see README "Test groups (--group) and
# CI steps").
#
# Usage: tools/ci/integration.sh <command>
#   cluster   start NODES valkey-server processes (cluster mode, modules
#             loaded when MODULE_DIR has them) and create the cluster
#   proxies   start the main proxy (PROXY_PORT) and the "reported identity"
#             proxy (REPORTED_PORT)
#   test <step>
#             start both proxies, run one step of the tests against them,
#             stop them (SIGTERM) and print the step's passed / failed counts
#             (also kept for "summary"); a sanitizer build also fails the
#             step on a report its proxies wrote. The steps, in CI's order:
#               base          the default suites' tests that need only the proxy
#               cluster       the ones that need --cluster
#               reported      the ones that need --reported
#               replica       the ones that need replicas
#               proxy-config  the ones that need proxy-config-*-users
#               base-nomux    base again, on proxies with backend-multiplexing
#                             off (POOL_NORMAL connections instead of shared)
#               modules       the module suites (bloomfilter / json / search)
#             "test" alone runs every step
#   summary   print the table of every step run so far (and add it to the
#             GitHub job summary)
#   sanitizer stop the proxies with SIGTERM and fail if a sanitizer build
#             (make SANITIZER=...) reported leaks or memory errors
#   stop      shut everything down
#   all       cluster + test (+ sanitizer when ./valkey-proxy is a sanitizer
#             build) + summary, always followed by stop
#
# TLS=1: run-test reaches the proxies, and they the nodes, over TLS (what a
# BUILD_TLS=yes proxy always does; TLS=0 needs one built without). Every node
# then also listens on tls-port TLS_BASE_PORT+i, with tls-cluster yes and
# tls-auth-clients yes, and the proxies are pointed at it with a client
# certificate; "cluster" makes a CA, a node certificate (IP SAN HOST) and a
# client certificate in CI_DIR/tls with openssl. The plain ports stay for
# valkey-cli and run-test's own --cluster connections: a node answers
# CLUSTER NODES / SLOTS and -MOVED / -ASK with the port of the connection's
# kind, so the proxies only ever learn the TLS ports, and every step runs
# unchanged.
#
# Needs: valkey-server and valkey-cli on PATH (or VALKEY_SERVER/VALKEY_CLI),
# ./valkey-proxy and ./run-test already built (make && make test); with
# TLS=1 also openssl, a valkey-server built with TLS, and valkey-proxy and
# run-test built with make BUILD_TLS=yes.
# Logs and node data go to CI_DIR (default build/ci), sanitizer reports to
# CI_DIR/sanitizer.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CI_DIR="${CI_DIR:-$ROOT/build/ci}"
VALKEY_SERVER="${VALKEY_SERVER:-valkey-server}"
VALKEY_CLI="${VALKEY_CLI:-valkey-cli}"
MODULE_DIR="${MODULE_DIR:-/usr/lib/valkey}"
HOST="${HOST:-127.0.0.1}"
BASE_PORT="${BASE_PORT:-7001}"
NODES="${NODES:-6}"
REPLICAS="${REPLICAS:-1}"
TLS="${TLS:-0}"
TLS_BASE_PORT="${TLS_BASE_PORT:-$((BASE_PORT + 100))}"
TLS_DIR="$CI_DIR/tls"
PROXY_PORT="${PROXY_PORT:-7777}"
REPORTED_PORT="${REPORTED_PORT:-7778}"
# Module suites to run; set to "" to skip them (e.g. a server without modules)
MODULE_SUITES="${MODULE_SUITES-bloomfilter json search}"
# The test client has no socket timeouts, so a proxy that stops answering
# would hang the run forever; cap each run-test invocation instead.
TEST_TIMEOUT="${TEST_TIMEOUT:-600}"
SAN_DIR="$CI_DIR/sanitizer"
SUMMARY="$CI_DIR/summary.tsv"
STEPS="base cluster reported replica proxy-config base-nomux modules"

log() { printf '==> %s\n' "$*"; }

wait_for_ping() { # host port what
    for _ in $(seq 1 100); do
        "$VALKEY_CLI" -h "$1" -p "$2" ping >/dev/null 2>&1 && return 0
        sleep 0.1
    done
    echo "error: $3 on $1:$2 did not come up" >&2
    return 1
}

# loadmodule lines for the modules MODULE_DIR has. Search runs with its
# coordinator so FT.SEARCH / FT.INFO ... ALLSHARDS cover every shard. They go
# in a config file: on the command line "--use-coordinator" would be taken
# as a new server option rather than a module argument.
module_conf() {
    local m
    for m in libvalkey_bloom.so libjson.so "libsearch.so --use-coordinator"; do
        [ -f "$MODULE_DIR/${m%% *}" ] && echo "loadmodule $MODULE_DIR/$m"
    done
    return 0
}

# A CA, a certificate for the nodes (also used on their cluster bus and
# replication links, so it is good for both server and client auth) and one
# for the proxies to show the nodes, and one for them to show their clients,
# in TLS_DIR.
gen_certs() {
    local d=$TLS_DIR who
    rm -rf "$d" && mkdir -p "$d"
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/O=valkey-proxy CI/CN=CI CA" \
        -keyout "$d/ca.key" -out "$d/ca.crt" 2>/dev/null
    printf 'subjectAltName=IP:%s,DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth\n' "$HOST" >"$d/node.ext"
    printf 'extendedKeyUsage=clientAuth\n' >"$d/client.ext"
    printf 'subjectAltName=IP:%s,DNS:localhost\nextendedKeyUsage=serverAuth\n' "$HOST" >"$d/proxy.ext"
    for who in node client proxy; do
        openssl req -newkey rsa:2048 -nodes -subj "/O=valkey-proxy CI/CN=$who" \
            -keyout "$d/$who.key" -out "$d/$who.csr" 2>/dev/null
        openssl x509 -req -in "$d/$who.csr" -CA "$d/ca.crt" -CAkey "$d/ca.key" -CAcreateserial -days 2 \
            -extfile "$d/$who.ext" -out "$d/$who.crt" 2>/dev/null
    done
    log "TLS certificates in $d"
}

# A node's TLS settings, for TLS=1.
node_tls_conf() { # tls-port
    cat <<EOF
tls-port $1
tls-cert-file $TLS_DIR/node.crt
tls-key-file $TLS_DIR/node.key
tls-ca-cert-file $TLS_DIR/ca.crt
tls-auth-clients yes
tls-cluster yes
tls-replication yes
EOF
}

# valkey-cli over TLS to a node's tls-port, with the proxies' certificate.
tls_ping() { # host port
    "$VALKEY_CLI" --tls --cacert "$TLS_DIR/ca.crt" --cert "$TLS_DIR/client.crt" --key "$TLS_DIR/client.key" \
        -h "$1" -p "$2" ping 2>/dev/null | grep -q PONG
}

start_cluster() {
    mkdir -p "$CI_DIR"
    rm -rf "$SAN_DIR" "$SUMMARY" # left by an earlier run
    local mods addrs="" i port dir tls_conf=""
    if [ "$TLS" = 1 ]; then gen_certs; fi
    mods="$(module_conf)"
    if [ -n "$mods" ]; then log "modules:" && echo "$mods"; else log "no modules found in $MODULE_DIR"; fi
    for i in $(seq 0 $((NODES - 1))); do
        port=$((BASE_PORT + i))
        dir="$CI_DIR/node-$port"
        rm -rf "$dir" && mkdir -p "$dir"
        if [ "$TLS" = 1 ]; then tls_conf="$(node_tls_conf $((TLS_BASE_PORT + i)))"; fi
        cat >"$dir/valkey.conf" <<EOF
port $port
bind $HOST
dir $dir
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 5000
appendonly no
save ""
enable-debug-command yes
enable-module-command yes
daemonize yes
pidfile $dir/valkey.pid
logfile $dir/valkey.log
$tls_conf
$mods
EOF
        "$VALKEY_SERVER" "$dir/valkey.conf"
        addrs="$addrs $HOST:$port"
    done
    for i in $(seq 0 $((NODES - 1))); do
        wait_for_ping "$HOST" $((BASE_PORT + i)) valkey-server
        if [ "$TLS" = 1 ] && ! tls_ping "$HOST" $((TLS_BASE_PORT + i)); then
            echo "error: valkey-server on $HOST:$((TLS_BASE_PORT + i)) doesn't answer over TLS" \
                "(built without TLS? see $CI_DIR/node-$((BASE_PORT + i))/valkey.log)" >&2
            return 1
        fi
    done
    log "creating cluster:$addrs (replicas $REPLICAS)"
    # shellcheck disable=SC2086
    "$VALKEY_CLI" --cluster create $addrs --cluster-replicas "$REPLICAS" --cluster-yes
    for _ in $(seq 1 100); do
        if "$VALKEY_CLI" -h "$HOST" -p "$BASE_PORT" cluster info | grep -q 'cluster_state:ok' &&
            "$VALKEY_CLI" --cluster check "$HOST:$BASE_PORT" >/dev/null 2>&1; then
            log "cluster is ok"
            "$VALKEY_CLI" -h "$HOST" -p "$BASE_PORT" cluster nodes
            return 0
        fi
        sleep 0.2
    done
    echo "error: cluster did not reach cluster_state:ok" >&2
    "$VALKEY_CLI" --cluster check "$HOST:$BASE_PORT" || true
    return 1
}

# The proxies' TLS settings, for TLS=1.
proxy_tls_conf() {
    cat <<EOF
tls-cert-file  $TLS_DIR/proxy.crt
tls-key-file   $TLS_DIR/proxy.key
tls-ca-cert-file  $TLS_DIR/ca.crt
tls-backend-ca-cert-file  $TLS_DIR/ca.crt
tls-backend-cert-file     $TLS_DIR/client.crt
tls-backend-key-file      $TLS_DIR/client.key
EOF
}

wait_for_proxy() { # port
    for _ in $(seq 1 100); do
        if [ "$TLS" = 1 ]; then
            "$VALKEY_CLI" --tls --cacert "$TLS_DIR/ca.crt" --cert "$TLS_DIR/client.crt" \
                --key "$TLS_DIR/client.key" -h "$HOST" -p "$1" ping 2>/dev/null | grep -q PONG && return 0
        else
            "$VALKEY_CLI" -h "$HOST" -p "$1" ping 2>/dev/null | grep -q PONG && return 0
        fi
        sleep 0.1
    done
    return 1
}

start_proxy() { # port extra-config
    local port=$1 conf="$CI_DIR/proxy-$1.conf" seed_port=$BASE_PORT tls_conf=""
    # TLS=1: seeded with a tls-port, so CLUSTER NODES gives the TLS ports.
    if [ "$TLS" = 1 ]; then
        seed_port=$TLS_BASE_PORT
        tls_conf="$(proxy_tls_conf)"
    fi
    cat >"$conf" <<EOF
server-ip    $HOST
server-port  $seed_port
bind         $HOST
port         $port
cluster-refresh-interval-ms  500
$tls_conf
$2
EOF
    # Sanitizer reports go to their own file: the proxy's stderr is its log.
    # Ignored by a normal build.
    mkdir -p "$SAN_DIR"
    ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}log_path=$SAN_DIR/proxy-$port" \
        LSAN_OPTIONS="${LSAN_OPTIONS:+$LSAN_OPTIONS:}log_path=$SAN_DIR/proxy-$port" \
        UBSAN_OPTIONS="${UBSAN_OPTIONS:+$UBSAN_OPTIONS:}log_path=$SAN_DIR/proxy-$port" \
        TSAN_OPTIONS="${TSAN_OPTIONS:+$TSAN_OPTIONS:}log_path=$SAN_DIR/proxy-$port" \
        "$ROOT/valkey-proxy" "$conf" >"$CI_DIR/proxy-$port.log" 2>&1 &
    echo $! >"$CI_DIR/proxy-$port.pid"
    if ! wait_for_proxy "$port"; then
        echo "error: valkey-proxy on $HOST:$port did not come up (built $([ "$TLS" = 1 ] && echo with || echo without)" \
            "BUILD_TLS=yes? see $CI_DIR/proxy-$port.log)" >&2
        tail -5 "$CI_DIR/proxy-$port.log" >&2
        return 1
    fi
    log "valkey-proxy listening on $HOST:$port"
}

start_proxies() { # [extra config for both]
    mkdir -p "$CI_DIR"
    # The users run-test --cluster creates (test/acl/acl_fixture.c), for the
    # PROXY CONFIG suite.
    start_proxy "$PROXY_PORT" "proxy-config-admin-users     tc-proxy-acl
proxy-config-readonly-users  tc-proxy-acl-ro
${1:-}"
    start_proxy "$REPORTED_PORT" "reported-version  8.0.2
reported-role     replica
reported-modules  search:10002,json
$([ "$TLS" = 1 ] && echo "tls-auth-clients  optional")
${1:-}"
}

# Extra proxy config for one step
step_config() {
    case "$1" in
    base-nomux) echo "backend-multiplexing  no" ;;
    esac
}

# run-test's arguments for one step (empty for modules without MODULE_SUITES)
step_args() {
    local s args=""
    case "$1" in
    base | base-nomux) echo "--group=base" ;;
    cluster) echo "--group=cluster --cluster=$HOST:$BASE_PORT" ;;
    reported) echo "--group=reported --reported=$HOST:$REPORTED_PORT" ;;
    replica) echo "--group=replica --cluster=$HOST:$BASE_PORT" ;;
    proxy-config) echo "--group=proxy-config --cluster=$HOST:$BASE_PORT" ;;
    modules)
        for s in $MODULE_SUITES; do args="$args --$s"; done
        echo "$args"
        ;;
    *) return 1 ;;
    esac
}

# One step: fresh proxies (so every step starts on a proxy that has never
# negotiated RESP3, see README "RESP3 ordering note"), run-test, proxies
# stopped, counts printed and kept in SUMMARY.
run_step() {
    local step=$1 args logf rc=0 port passed failed skipped reports before
    if ! args="$(step_args "$step")"; then
        echo "error: unknown step '$step' (steps: $STEPS)" >&2
        return 2
    fi
    if [ "$step" = modules ] && [ -z "$args" ]; then
        log "step $step: MODULE_SUITES is empty, nothing to run"
        return 0
    fi
    if [ "$TLS" = 1 ]; then args="--tls-ca=$TLS_DIR/ca.crt --tls-cert=$TLS_DIR/client.crt --tls-key=$TLS_DIR/client.key $args"; fi
    logf="$CI_DIR/run-test-$step.log"
    before="$(ls "$SAN_DIR" 2>/dev/null | sort || true)"
    start_proxies "$(step_config "$step")"
    log "step $step: run-test$([ -n "$args" ] && echo " $args")"
    # stdbuf: line-buffered output so a hang shows the last test that ran
    # shellcheck disable=SC2086
    timeout "$TEST_TIMEOUT" stdbuf -oL "$ROOT/run-test" -h="$HOST" -p="$PROXY_PORT" $args 2>&1 |
        tee "$logf" || rc=1
    # A proxy that died mid-run would otherwise only show up as failed tests.
    for port in "$PROXY_PORT" "$REPORTED_PORT"; do
        if ! running "$(cat "$CI_DIR/proxy-$port.pid")"; then
            echo "error: valkey-proxy on port $port is no longer running (see $CI_DIR/proxy-$port.log)" >&2
            rc=1
        fi
    done
    stop_proxies || rc=1
    # The sanitizer reports this step's proxies wrote on their way out.
    reports="$(comm -13 <(echo "$before") <(ls "$SAN_DIR" 2>/dev/null | sort || true) | sed '/^$/d' | wc -l)"
    if [ "$reports" -gt 0 ]; then
        echo "error: step $step: sanitizer reported leaks or memory errors ($reports report(s) in $SAN_DIR)" >&2
        rc=1
    fi
    passed="$(sed -n 's/^Total: Passed: \([0-9]*\), Failed: \([0-9]*\)$/\1/p' "$logf")"
    failed="$(sed -n 's/^Total: Passed: \([0-9]*\), Failed: \([0-9]*\)$/\2/p' "$logf")"
    skipped="$(grep -c '\[SKIP\]' "$logf" || true)"
    if [ -z "$passed" ]; then
        passed="?"
        failed="?"
        rc=1
        echo "error: step $step: run-test printed no Total line (timed out or crashed?)" >&2
    fi
    [ "$failed" != 0 ] && rc=1
    printf '%s\t%s\t%s\t%s\t%s\n' "$step" "$passed" "$failed" "$skipped" "$([ $rc = 0 ] && echo ok || echo FAILED)" \
        >>"$SUMMARY"
    echo "========================================"
    echo "Step $step: Passed: $passed, Failed: $failed, Skipped: $skipped$([ "$reports" -gt 0 ] && echo ", sanitizer reports: $reports")"
    echo "========================================"
    return $rc
}

run_tests() {
    local rc=0 step
    if [ $# -gt 0 ]; then
        for step in "$@"; do run_step "$step" || rc=1; done
    else
        for step in $STEPS; do run_step "$step" || rc=1; done
    fi
    return $rc
}

# The table of the steps run so far, in the log and, on GitHub Actions, in
# the job's summary page.
print_summary() {
    local table
    [ -s "$SUMMARY" ] || {
        log "no test step has run"
        return 0
    }
    table="$(
        echo "| Step | Passed | Failed | Skipped | Result |"
        echo "|---|---:|---:|---:|---|"
        awk -F'\t' '{ printf "| %s | %s | %s | %s | %s |\n", $1, $2, $3, $4, $5 }' "$SUMMARY"
        awk -F'\t' '$2 ~ /^[0-9]+$/ { p += $2; f += $3; s += $4 } END { printf "| **total** | %d | %d | %d | |\n", p, f, s }' "$SUMMARY"
    )"
    echo "$table"
    if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        {
            echo "### Integration tests$([ "$TLS" = 1 ] && echo " (TLS)")"
            echo
            echo "$table"
        } >>"$GITHUB_STEP_SUMMARY"
    fi
}

# True while pid runs. An exited proxy stays a zombie until it is reaped
# (never, for one an earlier CI step started in a container whose init
# doesn't reap): kill -0 alone would still see it. One this shell started
# is reaped by it at any moment, so /proc/<pid>/stat may vanish between
# kill -0 and reading it: that too means it's gone.
running() {
    local st
    kill -0 "$1" 2>/dev/null || return 1
    [ -d /proc/self ] || return 0 # no procfs (macOS): kill -0 is all there is
    st="$(cut -d' ' -f3 "/proc/$1/stat" 2>/dev/null)" || return 1
    [ -n "$st" ] && [ "$st" != Z ]
}

is_sanitizer_build() {
    local libs
    if command -v ldd >/dev/null 2>&1; then
        libs="$(ldd "$ROOT/valkey-proxy" 2>/dev/null)"
    else
        libs="$(otool -L "$ROOT/valkey-proxy" 2>/dev/null)"
    fi
    grep -qE 'lib(a|l|ub|t)san|libclang_rt\.(a|l|ub|t)san' <<<"$libs"
}

# Stops the proxies with SIGTERM and waits for them: LeakSanitizer only
# runs when the proxy exits normally. Fails if one doesn't exit in 30s.
stop_proxies() {
    local f pid rc=0
    for f in "$CI_DIR"/proxy-*.pid; do
        [ -f "$f" ] || continue
        pid="$(cat "$f")"
        kill -TERM "$pid" 2>/dev/null || continue
        for _ in $(seq 1 300); do
            running "$pid" || break
            sleep 0.1
        done
        if running "$pid"; then
            echo "error: valkey-proxy (pid $pid) did not exit within 30s of SIGTERM" >&2
            rc=1
        fi
    done
    return $rc
}

# Fails if a sanitizer build (make SANITIZER=...) of the proxies wrote any
# report, in any step: stops the ones still running first.
check_sanitizer() {
    local f rc=0
    stop_proxies || rc=1
    if ls "$SAN_DIR"/proxy-* >/dev/null 2>&1; then
        for f in "$SAN_DIR"/proxy-*; do
            log "sanitizer report: $f"
            cat "$f"
        done
        echo "error: sanitizer reported leaks or memory errors (above)" >&2
        rc=1
    else
        log "sanitizer: no leaks or memory errors reported"
    fi
    return $rc
}

stop_all() {
    local f
    for f in "$CI_DIR"/proxy-*.pid "$CI_DIR"/node-*/valkey.pid; do
        if [ -f "$f" ]; then kill "$(cat "$f")" 2>/dev/null || true; fi
    done
    log "stopped"
}

case "${1:-}" in
cluster) start_cluster ;;
proxies) start_proxies ;;
test)
    shift
    run_tests "$@"
    ;;
summary) print_summary ;;
sanitizer) check_sanitizer ;;
stop) stop_all ;;
all)
    trap stop_all EXIT
    start_cluster
    rc=0
    run_tests || rc=1
    if is_sanitizer_build; then check_sanitizer || rc=1; fi
    print_summary
    exit $rc
    ;;
*)
    sed -n '2,35p' "$0" >&2
    exit 2
    ;;
esac
