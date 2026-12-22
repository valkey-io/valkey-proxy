#!/bin/sh
# Usage: gen-conf.sh <in> <out>
# Turns the sample proxy.conf into the packaged one: loopback addresses and the
# unix socket under /run/valkey-proxy. Fails if any of the three settings is no
# longer where this script expects it.
set -eu

[ $# -eq 2 ] || { echo "usage: $0 <in> <out>" >&2; exit 2; }

require() {
    grep -Eq "$2" "$1" || { echo "gen-conf.sh: no $3 in $1" >&2; exit 1; }
}
require "$1" '^server-ip[[:space:]]+[^[:space:]]' "server-ip setting"
require "$1" '^bind[[:space:]]+[^[:space:]]' "bind setting"
require "$1" '/tmp/valkey-proxy\.sock' "/tmp/valkey-proxy.sock"

sed -E \
    -e 's|^(server-ip[[:space:]]+)[^[:space:]]+|\1127.0.0.1|' \
    -e 's|^(bind[[:space:]]+)[^[:space:]]+|\1127.0.0.1|' \
    -e 's|/tmp/valkey-proxy\.sock|/run/valkey-proxy/valkey-proxy.sock|g' \
    "$1" >"$2"
