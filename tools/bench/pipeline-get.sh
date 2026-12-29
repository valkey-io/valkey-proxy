#!/usr/bin/env bash
# Compare two local proxies connected to the same backend with key "k" absent.
# Usage: pipeline-get.sh <baseline-port> <candidate-port> [pipeline-depth]
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
    echo "Usage: $0 <baseline-port> <candidate-port> [pipeline-depth]" >&2
    exit 2
fi
baseline=$1
candidate=$2
depth=${3:-512}
requests=${REQUESTS:-262144}
if ! [[ $depth =~ ^[1-9][0-9]*$ && $requests =~ ^[1-9][0-9]*$ ]]; then
    echo "Pipeline depth and REQUESTS must be positive integers." >&2
    exit 2
fi

run() {
    valkey-benchmark -h 127.0.0.1 -p "$1" -c 1 -P "$depth" -n "$2" --csv GET k
}

# Warm both proxies, then alternate which one runs first in each pair.
run "$baseline" "$((depth * 20))" >/dev/null
run "$candidate" "$((depth * 20))" >/dev/null
printf 'round,variant,rps\n'
for round in 1 2 3 4 5; do
    order=(baseline candidate)
    if (( round % 2 == 0 )); then order=(candidate baseline); fi
    for variant in "${order[@]}"; do
        port=$baseline
        if [[ $variant == candidate ]]; then port=$candidate; fi
        run "$port" "$requests" | awk -F '"' -v round="$round" -v variant="$variant" '
            $2 == "GET k" && $4 + 0 > 0 { print round "," variant "," $4; found = 1 }
            END { if (!found) exit 1 }
        '
    done
done
