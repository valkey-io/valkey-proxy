#!/usr/bin/env bash
# Memory-leak check: start a sanitizer build of valkey-proxy, drive the
# run-test suites through it, stop it with SIGTERM and print what
# LeakSanitizer (or another sanitizer) found, like a test result.
#
# Usage: tools/sanitizer-test.sh <proxy.conf> [run-test args...]
#   Without run-test args the suites run against the bind/port of the
#   config (-h=<bind> -p=<port>). With args they are passed through as-is,
#   e.g. tools/sanitizer-test.sh proxy.conf -h=127.0.0.1 -p=7777 --acl
#
# Normally run through "make sanitizer-test CONF=<proxy.conf> [ARGS=...]", which
# builds ./valkey-proxy with SANITIZER=address (or the SANITIZER you give)
# and ./run-test first.
#
# Exit status: 0 when no sanitizer report and run-test passed, 1 otherwise.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PROXY="$ROOT/valkey-proxy"
RUN_TEST="$ROOT/run-test"
TEST_TIMEOUT="${TEST_TIMEOUT:-600}"

if [ $# -lt 1 ] || [ ! -f "$1" ]; then
    sed -n '2,15p' "$0" >&2
    exit 2
fi
CONF="$1"
shift

# Detect the sanitizer runtime on Linux (ldd) and macOS (otool -L).
san_libs() {
    if command -v ldd >/dev/null 2>&1; then
        ldd "$PROXY" 2>/dev/null
    else
        otool -L "$PROXY" 2>/dev/null
    fi
}
SAN_LIBS="$(san_libs)"
if ! grep -qE 'lib(a|l|ub|t)san|libclang_rt\.(a|l|ub|t)san' <<<"$SAN_LIBS"; then
    echo "error: $PROXY is not a sanitizer build; run: make SANITIZER=address" >&2
    exit 2
fi

# Show which allocator backend this run exercises. ASan/LSan intercept libc
# malloc and cannot inspect jemalloc/tcmalloc arenas, so address/leak builds
# force the libc backend; UBSan/TSan don't replace malloc and run against the
# requested backend as-is.
runtime="$(grep -oE 'lib(a|l|ub|t)san[^[:space:]]*|libclang_rt\.(a|l|ub|t)san[^[:space:]]*' <<<"$SAN_LIBS" | sort -u | tr '\n' ' ' | sed 's/ *$//')"
echo "==> sanitizer runtime: ${runtime:-unknown}"
if [ -n "${MALLOC_LIB:-}" ] && [ "${MALLOC_LIB}" != "${MALLOC_EFFECTIVE:-$MALLOC_LIB}" ]; then
    echo "==> MALLOC_LIB=$MALLOC_LIB requested; ASan/LSan force the libc backend for accurate leak detection"
else
    echo "==> malloc backend: ${MALLOC_EFFECTIVE:-${MALLOC_LIB:-libc}}"
fi

# Address the proxy listens on, from the config (first bind address).
conf_val() { awk -v k="$1" '$1 == k { print $2; exit }' "$CONF"; }
HOST="$(conf_val bind)"
PORT="$(conf_val port)"
case "$HOST" in "" | 0.0.0.0 | "*") HOST=127.0.0.1 ;; "::") HOST=::1 ;; esac
PORT="${PORT:-7777}"
[ $# -eq 0 ] && set -- -h="$HOST" -p="$PORT"

# The sanitizer report goes to a temporary file rather than stderr: once
# log-path is set the proxy's stderr is its log file. Printed below.
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
REPORT="$TMP/report"
for v in ASAN_OPTIONS LSAN_OPTIONS UBSAN_OPTIONS TSAN_OPTIONS; do
    export "$v=${!v:+${!v}:}log_path=$REPORT"
done

echo "==> starting sanitizer build of valkey-proxy ($CONF)"
"$PROXY" "$CONF" >"$TMP/proxy.out" 2>&1 &
PID=$!

up=0
for _ in $(seq 1 100); do
    if ! kill -0 "$PID" 2>/dev/null; then
        echo "error: valkey-proxy exited during startup (port $HOST:$PORT in use?); its output:" >&2
        tail -20 "$TMP/proxy.out" >&2
        cat "$REPORT".* 2>/dev/null >&2
        exit 1
    fi
    if (exec 3<>"/dev/tcp/$HOST/$PORT") 2>/dev/null; then up=1 && break; fi
    sleep 0.1
done
if [ $up -eq 0 ]; then
    echo "error: valkey-proxy did not start listening on $HOST:$PORT; its output:" >&2
    tail -20 "$TMP/proxy.out" >&2
    kill -TERM "$PID" 2>/dev/null
    wait "$PID" 2>/dev/null
    cat "$REPORT".* 2>/dev/null >&2
    exit 1
fi

echo "==> run-test $*"
test_rc=0
timeout "$TEST_TIMEOUT" "$RUN_TEST" "$@" || test_rc=$?

alive=1
kill -0 "$PID" 2>/dev/null || alive=0
echo "==> stopping valkey-proxy (SIGTERM), checking for leaks"
kill -TERM "$PID" 2>/dev/null
wait "$PID"
proxy_rc=$?

report=""
if ls "$REPORT".* >/dev/null 2>&1; then report="$(cat "$REPORT".*)"; fi

echo
if [ -n "$report" ]; then
    echo "$report"
    echo
fi
echo "========================================"
direct=$(grep -c '^Direct leak' <<<"$report")
indirect=$(grep -c '^Indirect leak' <<<"$report")
summary=$(grep -m1 '^SUMMARY:' <<<"$report" | sed 's/^SUMMARY: //')
fail=0
if [ -z "$report" ] && [ "$proxy_rc" -eq 0 ]; then
    echo "Leak check: PASSED (no leaks, no sanitizer errors)"
elif [ $((direct + indirect)) -gt 0 ]; then
    echo "Leak check: FAILED ($direct direct, $indirect indirect leak(s))"
    echo "  $summary"
    fail=1
elif [ -n "$report" ]; then
    echo "Leak check: FAILED (sanitizer error, see report above)"
    [ -n "$summary" ] && echo "  $summary"
    fail=1
else
    echo "Leak check: FAILED (valkey-proxy exited with status $proxy_rc)"
    fail=1
fi
[ $alive -eq 0 ] && echo "  valkey-proxy had already exited before the tests finished" && fail=1
if [ "$test_rc" -eq 0 ]; then
    echo "run-test:   PASSED"
else
    echo "run-test:   FAILED (exit $test_rc)"
    fail=1
fi
echo "========================================"
exit $fail
