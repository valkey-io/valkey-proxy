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
# Needs: valkey-server and valkey-cli on PATH (or VALKEY_SERVER/VALKEY_CLI),
# ./valkey-proxy and ./run-test already built (make && make test).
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

start_cluster() {
    mkdir -p "$CI_DIR"
    rm -rf "$SAN_DIR" "$SUMMARY" # left by an earlier run
    local mods addrs="" i port dir
    mods="$(module_conf)"
    if [ -n "$mods" ]; then log "modules:" && echo "$mods"; else log "no modules found in $MODULE_DIR"; fi
    for i in $(seq 0 $((NODES - 1))); do
        port=$((BASE_PORT + i))
        dir="$CI_DIR/node-$port"
        rm -rf "$dir" && mkdir -p "$dir"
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
$mods
EOF
        "$VALKEY_SERVER" "$dir/valkey.conf"
        addrs="$addrs $HOST:$port"
    done
    for i in $(seq 0 $((NODES - 1))); do
        wait_for_ping "$HOST" $((BASE_PORT + i)) valkey-server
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

start_proxy() { # port extra-config
    local port=$1 conf="$CI_DIR/proxy-$1.conf"
    cat >"$conf" <<EOF
server-ip    $HOST
server-port  $BASE_PORT
bind         $HOST
port         $port
cluster-refresh-interval-ms  500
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
    wait_for_ping "$HOST" "$port" "valkey-proxy (log: $CI_DIR/proxy-$port.log)"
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
            echo "### Integration tests"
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
