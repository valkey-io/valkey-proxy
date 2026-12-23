#!/usr/bin/env bash
# Runs a container image of the proxy the way the README does, with a mounted
# proxy.conf, and checks that it serves a one-node cluster and stops cleanly.
#
# Usage: tools/test-image.sh <image>
# Needs bash and docker. Exits 0 only if every check passed.
set -euo pipefail

[ $# -eq 1 ] || { echo "usage: $0 <image>" >&2; exit 2; }
image=$1
backend_image=valkey/valkey:9.2.0
# Not the default port: it shows that the proxy reads the mounted file.
port=7788

name=valkey-proxy-image-test-$$-$RANDOM
label=valkey-proxy-image-test=$name
proxy=$name-proxy
backend=$name-backend
dir=$(mktemp -d)

# Finds the containers by label, so that it removes only those of this run.
cleanup() {
    local ids
    ids=$(docker ps -aq --filter "label=$label")
    # shellcheck disable=SC2086 # one word per container
    [ -z "$ids" ] || docker rm -fv $ids >/dev/null
    rm -rf "$dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    echo "FAILED  $*" >&2
    echo "--- log of the proxy" >&2
    docker logs --tail 40 "$proxy" >&2 || true
    echo "--- log of the backend" >&2
    docker logs --tail 20 "$backend" >&2 || true
    exit 1
}
# is <what> <actual> <expected>
is() {
    [ "$2" = "$3" ] || fail "$1: got '$2', expected '$3'"
    echo "ok      $1"
}
# wait_for <seconds> <command...>
wait_for() {
    local deadline=$((SECONDS + $1))
    shift
    until "$@"; do
        [ "$SECONDS" -lt "$deadline" ] || return 1
        sleep 0.5
    done
}
# valkey-cli has no timeout of its own for a server that never replies.
cli() { docker exec "$backend" timeout 5 valkey-cli "$@" 2>&1 || true; }
backend_answers() { [ "$(cli PING)" = PONG ]; }
cluster_is_up() { [[ $(cli CLUSTER INFO) == *cluster_state:ok* ]]; }
proxy_answers() {
    [ "$(docker inspect -f '{{.State.Running}}' "$proxy")" = true ] || fail "the proxy has exited"
    [ "$(cli -p "$port" PING)" = PONG ]
}

docker run -d --name "$backend" --label "$label" "$backend_image" \
    valkey-server --cluster-enabled yes --cluster-announce-ip 127.0.0.1 --save '' >/dev/null
wait_for 30 backend_answers || fail "the backend does not answer"
is "cluster slots" "$(cli CLUSTER ADDSLOTSRANGE 0 16383)" OK
wait_for 30 cluster_is_up || fail "the cluster is not up"

cat >"$dir/proxy.conf" <<EOF
server-ip 127.0.0.1
server-port 6379
bind 127.0.0.1
port $port
EOF
chmod 755 "$dir"
chmod 644 "$dir/proxy.conf"
# In the network of the backend, whose valkey-cli is the client.
docker run -d --name "$proxy" --label "$label" --network "container:$backend" \
    -v "$dir/proxy.conf:/proxy.conf:ro" "$image" >/dev/null || fail "the image does not start"
wait_for 30 proxy_answers || fail "no PONG from the proxy within 30s"

is "SET through the proxy" "$(cli -p "$port" SET image-test works)" OK
is "GET through the proxy" "$(cli -p "$port" GET image-test)" works
is "the key is in the cluster" "$(cli GET image-test)" works

docker stop -t 10 "$proxy" >/dev/null
is "exit status after docker stop" "$(docker inspect -f '{{.State.ExitCode}}' "$proxy")" 0
