#!/usr/bin/env bash
# Tests the package of a platform in a container that runs systemd.
#
# Usage: packaging/test.sh <platform-id> [image]
#   image   default: every test_images entry of the platform
# Prepared images are kept as valkey-proxy-test:*, see README.md.
set -euo pipefail

usage() {
    echo "usage: $0 <platform-id> [image]" >&2
    exit 2
}
die() {
    echo "test.sh: $*" >&2
    exit 1
}

[ $# -eq 1 ] || [ $# -eq 2 ] || usage
platform_id=$1
packaging=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)

platform=$(jq -c --arg id "$platform_id" '.[] | select(.id == $id)' "$packaging/platforms.json")
if [ -z "$platform" ]; then
    known=$(jq -r 'map(.id) | join(" ")' "$packaging/platforms.json")
    echo "test.sh: unknown platform '$platform_id'; known: $known" >&2
    exit 2
fi
format=$(jq -r .format <<<"$platform")
if [ $# -eq 2 ]; then
    images=("$2")
else
    mapfile -t images < <(jq -r '.test_images // [] | .[]' <<<"$platform")
fi
[ ${#images[@]} -gt 0 ] || die "$platform_id: no test_images in platforms.json"

packages=$packaging/../build/packages/$platform_id
shopt -s nullglob
case $format in
rpm) found=("$packages"/valkey-proxy-[0-9]*[!c].rpm) ;;
deb) found=("$packages"/valkey-proxy_*.deb) ;;
*) die "$platform_id: unknown package format '$format'" ;;
esac
[ ${#found[@]} -eq 1 ] ||
    die "expected one package in build/packages/$platform_id, found ${#found[@]}; run packaging/build.sh $platform_id"
package=/packages/${found[0]##*/}

backend_image=valkey/valkey:9.2.0
conf=/etc/valkey-proxy/proxy.conf
socket=/run/valkey-proxy/valkey-proxy.sock
limits=(--cpus 2 --memory 2g)
box=valkey-proxy-test-$$-$RANDOM$RANDOM
backend=$box-backend
label=valkey-proxy-test.run

cleanup() {
    local ids
    mapfile -t ids < <(docker ps -aq --filter "label=$label=$box")
    [ ${#ids[@]} -eq 0 ] || docker rm -fv "${ids[@]}" >/dev/null 2>&1 || true
}
trap 'exit 130' INT
trap 'exit 143' TERM

# Includes the dependencies of the package: the test container has no network.
# shellcheck disable=SC2016 # expanded in the container
prepare_script='
set -e
if command -v zypper >/dev/null; then
    zypper --non-interactive install --no-recommends \
        systemd iproute2 socat util-linux libopenssl3 shadow
elif command -v dnf >/dev/null; then
    dnf install -y --setopt=install_weak_deps=False \
        systemd iproute socat util-linux openssl-libs shadow-utils
else
    export DEBIAN_FRONTEND=noninteractive
    apt-get update
    apt-get install -y --no-install-recommends systemd iproute2 socat adduser openssl
    # It keeps packages from restarting services.
    rm -f /usr/sbin/policy-rc.d
fi'
prepare_hash=$(sha256sum <<<"$prepare_script")
prepare_hash=${prepare_hash:0:8}

prepare_image() {
    if docker image inspect "$test_image" >/dev/null 2>&1; then return; fi
    docker run --name "$box" --label "$label=$box" "${limits[@]}" "$image" \
        bash -c "$prepare_script"
    docker commit --change "LABEL $label=" "$box" "$test_image" >/dev/null
    cleanup
}

# Not --privileged: /proc/sys and /sys stay read-only, so that the container
# can't change settings of the host. AppArmor would deny the unit's sandbox.
# shellcheck disable=SC2016
start_box() {
    docker run -d --name "$box" --label "$label=$box" "${limits[@]}" --network none \
        --cap-add SYS_ADMIN --security-opt apparmor=unconfined --cgroupns=private \
        --tmpfs /run --tmpfs /run/lock --tmpfs /tmp \
        -e container=docker --stop-signal SIGRTMIN+3 \
        -v "$packages:/packages:ro" "$test_image" \
        bash -c 'mount -o remount,bind,rw /sys/fs/cgroup && exec /usr/lib/systemd/systemd' \
        >/dev/null
    wait_for 60 booted || { docker logs "$box"; fail "systemd is not up"; }
    in_box systemctl --version
}
booted() { [[ $(in_box systemctl is-system-running 2>&1) =~ ^(running|degraded)$ ]]; }

start_backend() {
    docker run -d --name "$backend" --label "$label=$box" "${limits[@]}" \
        --network "container:$box" "$backend_image" \
        valkey-server --bind 127.0.0.1 --cluster-enabled yes \
        --cluster-announce-ip 127.0.0.1 --save '' >/dev/null
    wait_for 20 backend_answers || fail "the backend does not answer"
    is "slots" "$(backend_cli CLUSTER ADDSLOTSRANGE 0 16383)" OK
    wait_for 30 cluster_is_up || fail "the cluster is not up"
}
cluster_is_up() { [[ $(backend_cli CLUSTER INFO 2>&1) == *cluster_state:ok* ]]; }
backend_answers() { [ "$(backend_cli PING 2>&1)" = PONG ]; }

in_box() { docker exec "$box" "$@"; }
# valkey-cli has no timeout of its own.
backend_cli() { docker exec "$backend" timeout 5 valkey-cli "$@"; }
proxy_cli() { backend_cli -p 7777 "$@"; }
proxy_admin_cli() { proxy_cli --user ops --pass ops-password --no-auth-warning "$@"; }

fail() {
    echo "FAILED: $*"
    exit 1
}
# is <what> <actual> <expected>
is() { [ "$2" = "$3" ] || fail "$1: got '$2', expected '$3'"; }
# contains <what> <actual> <expected part>
contains() { [[ $2 == *"$3"* ]] || fail "$1: '$3' not in '$2'"; }
# wait_for <seconds> <command...>
wait_for() {
    local deadline=$((SECONDS + $1))
    shift
    until "$@"; do
        [ "$SECONDS" -lt "$deadline" ] || return 1
        sleep 0.5
    done
}
property() { in_box systemctl show -p "$1" --value valkey-proxy; }
owner_mode() { in_box stat -c '%U:%G %a' "$1"; }
# Not PING: the proxy answers that before it knows the slots.
proxy_answers() { [ "$(proxy_cli EXISTS no-such-key 2>&1)" = 0 ]; }
wait_until_serving() {
    wait_for "$1" proxy_answers || fail "the proxy does not serve within $1s"
    is "service" "$(in_box systemctl is-active valkey-proxy)" active
}
is_disabled() { is "is-enabled" "$(in_box systemctl is-enabled valkey-proxy)" disabled; }
restart_service() {
    in_box systemctl restart valkey-proxy
    wait_until_serving 20
}
append_to_conf() { in_box sh -c "echo '$1' | tee -a $conf >/dev/null"; }

# Fedora 45 rejects unsigned packages in rpm, though not in dnf.
install_package() {
    case $format in
    rpm) in_box rpm -U --nosignature "$package" ;;
    deb) in_box dpkg -i "$package" ;;
    esac
}
# Runs the scriptlets of an upgrade. On EL 8 "rpm -U --replacepkgs" skips %postun.
reinstall_package() {
    case $format in
    rpm) in_box rpm --reinstall --nosignature "$package" ;;
    deb) in_box dpkg -i "$package" ;;
    esac
}

# The checks build on each other.

check_install() {
    install_package
    in_box getent passwd valkey-proxy
    is_disabled
    is "is-active" "$(in_box systemctl is-active valkey-proxy)" inactive
    is "${conf%/*}" "$(owner_mode "${conf%/*}")" "root:valkey-proxy 770"
    is "$conf" "$(owner_mode "$conf")" "valkey-proxy:valkey-proxy 640"
    # tee opens with O_CREAT, as editors do; the shell's >> would hide a failure.
    in_box tee -a "$conf" </dev/null || fail "root cannot edit $conf"
}

has_retried() { [ "$(property NRestarts)" -ge 1 ]; }
check_retry_until_backend() {
    in_box systemctl start valkey-proxy
    wait_for 30 has_retried || fail "no restart while the backend is down"
    start_backend
    wait_until_serving 20
}

check_serving() {
    is "SET" "$(proxy_cli SET k v)" OK
    is "GET" "$(proxy_cli GET k)" v

    local listeners uid address rest
    listeners=$(in_box ss -Hltne)
    uid=$(in_box id -u valkey-proxy)
    contains "listeners" "$listeners" " 127.0.0.1:7777 "
    while read -r _ _ _ address rest; do
        [[ "$rest " != *" uid:$uid "* || $address == 127.0.0.1:* ]] ||
            fail "listens on $address"
    done <<<"$listeners"

    is "process user" "$(in_box stat -c %U:%G "/proc/$(property MainPID)")" \
        valkey-proxy:valkey-proxy
    contains "journal" "$(in_box journalctl --no-pager -o cat -u valkey-proxy)" "[info][main]"
}

check_sandbox() {
    is "ProtectSystem" "$(property ProtectSystem)" strict
    local status
    status=$(in_box cat "/proc/$(property MainPID)/status")
    contains "process status" "$status" $'CapBnd:\t0000000000000000'
    contains "process status" "$status" $'NoNewPrivs:\t1'
    contains "process status" "$status" $'Seccomp:\t2'

    append_to_conf "proxy-config-admin-users ops"
    is "ACL" "$(backend_cli ACL SETUSER ops on '>ops-password' '~*' '&*' +@all)" OK
    restart_service
    # Only the sandbox denies this write.
    in_box install -d -o valkey-proxy /usr/local/writable
    in_box runuser -u valkey-proxy -- touch /usr/local/writable/probe
    contains "write outside of the sandbox" \
        "$(proxy_admin_cli PROXY CONFIG SAVE /usr/local/writable/proxy.conf 2>&1)" \
        "Read-only file system"
}

check_config_save() {
    is "CONFIG SET" "$(proxy_admin_cli PROXY CONFIG SET log-level debug)" OK
    is "CONFIG SAVE" "$(proxy_admin_cli PROXY CONFIG SAVE)" OK
    is "$conf" "$(owner_mode "$conf")" "valkey-proxy:valkey-proxy 640"
    restart_service
    is "log-level after a restart" "$(proxy_admin_cli PROXY CONFIG GET log-level)" \
        $'log-level\ndebug'
    is "CONFIG SET" "$(proxy_admin_cli PROXY CONFIG SET log-level info)" OK
    is "CONFIG SAVE" "$(proxy_admin_cli PROXY CONFIG SAVE)" OK
}

check_unix_socket() {
    append_to_conf "unix-socket $socket"
    restart_service
    contains "PING" "$(in_box sh -c "printf 'PING\r\n' | socat -t 5 - UNIX-CONNECT:$socket")" +PONG
}

# is_restarted <old pid>
is_restarted() {
    local pid
    pid=$(property MainPID)
    [[ $pid =~ ^[1-9][0-9]*$ ]] && [ "$pid" != "$1" ]
}
check_reinstall_running() {
    local pid checksum
    pid=$(property MainPID)
    checksum=$(in_box sha256sum "$conf")
    reinstall_package
    # The restart may come after the RPM transaction.
    wait_for 30 is_restarted "$pid" || fail "not restarted"
    wait_until_serving 20
    is_restarted "$pid" || fail "the old process answers"
    is_disabled
    is "checksum" "$(in_box sha256sum "$conf")" "$checksum"
    is "$conf" "$(owner_mode "$conf")" "valkey-proxy:valkey-proxy 640"
}

check_reinstall_stopped() {
    in_box systemctl stop valkey-proxy
    reinstall_package
    sleep 5 # as above
    is "is-active" "$(in_box systemctl is-active valkey-proxy)" inactive
    is "MainPID" "$(property MainPID)" 0
    is_disabled
}

check_remove() {
    in_box systemctl start valkey-proxy
    wait_until_serving 20
    local pid unit
    pid=$(property MainPID)
    unit=$(property FragmentPath)
    case $format in
    rpm) in_box rpm -e valkey-proxy ;;
    deb) in_box dpkg -r valkey-proxy ;;
    esac
    in_box test ! -e "/proc/$pid" || fail "the proxy still runs"
    in_box test ! -e /usr/bin/valkey-proxy || fail "the binary is still there"
    in_box test ! -e "$unit" || fail "the unit is still there"
    # Other units may fail in a container.
    is "failed units" "$(in_box systemctl list-units --failed --no-legend 'valkey-proxy*')" ""
    if [ "$format" = rpm ]; then
        is "unit" "$(property LoadState)" not-found
        return
    fi
    in_box dpkg -P valkey-proxy
    # After the purge: Ubuntu 22.04's debhelper masks a removed unit.
    is "unit" "$(property LoadState)" not-found
    in_box test ! -e "${conf%/*}" || fail "purge leaves ${conf%/*}"
}

check_purge_symlink() {
    local target=/root/symlink-target steps step
    for steps in "-P" "-r -P"; do
        install_package
        in_box sh -c "echo secret >$target"
        in_box runuser -u valkey-proxy -- ln -sf "$target" "$conf"
        for step in $steps; do in_box dpkg "$step" valkey-proxy; done
        is "symlink target after dpkg $steps" "$(in_box cat "$target")" secret
        in_box test ! -e "${conf%/*}" || fail "dpkg $steps leaves ${conf%/*}"
    done
}

check_install_symlink() {
    local target=/root/symlink-target
    install_package
    in_box dpkg-statoverride --remove "$conf"
    in_box sh -c "echo secret >$target && chmod 600 $target"
    in_box runuser -u valkey-proxy -- ln -sf "$target" "$conf"
    reinstall_package
    is "symlink target" "$(owner_mode "$target")" "root:root 600"
    is "symlink target" "$(in_box cat "$target")" secret
}

diagnose() {
    in_box systemctl status --no-pager --full --lines 0 valkey-proxy
    in_box journalctl --no-pager -n 40 -u valkey-proxy
    in_box systemctl list-units --failed --no-legend
}

# run_check <image> <name> <function>; sets failed.
# Don't call it in a condition (if, &&, ||): bash would ignore set -e in the check.
run_check() {
    local rc
    set +e
    (set -e; "$3") >"$log" 2>&1
    rc=$?
    set -e
    if [ "$rc" -eq 0 ]; then
        echo "ok      $platform_id $1: $2"
        return
    fi
    failed=1
    echo "FAILED  $platform_id $1: $2"
    { cat "$log"; diagnose 2>&1 || true; } | while IFS= read -r line; do echo "    $line"; done
}

checks=(
    "prepare image" prepare_image
    "start systemd" start_box
    "1 install" check_install
    "2 retry until the backend is up" check_retry_until_backend
    "3 serving" check_serving
    "4 sandbox" check_sandbox
    "4 PROXY CONFIG SAVE" check_config_save
    "5 unix socket" check_unix_socket
    "6 reinstall while running" check_reinstall_running
    "6 reinstall while stopped" check_reinstall_stopped
    "7 remove" check_remove
)
[ "$format" = rpm ] || checks+=(
    "7 purge with a symlinked proxy.conf" check_purge_symlink
    "7 reinstall with a symlinked proxy.conf" check_install_symlink
)

test_image() {
    local i failed=0
    test_image=valkey-proxy-test:$platform_id-${1//[\/:]/-}-$prepare_hash
    for ((i = 0; i < ${#checks[@]} && !failed; i += 2)); do
        run_check "$1" "${checks[i]}" "${checks[i + 1]}"
    done
    cleanup
    failures=$((failures + failed))
}

log=$(mktemp)
trap 'cleanup; rm -f "$log"' EXIT
failures=0
echo "test.sh: testing ${package##*/}"
for image in "${images[@]}"; do
    test_image "$image"
done
[ "$failures" -eq 0 ] || die "$failures of ${#images[@]} images failed"
