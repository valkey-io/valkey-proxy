#!/usr/bin/env bash
# Collects the files of a GitHub release from the packages that packages.yml
# built, and writes their SHA256SUMS.
#
# Usage: packaging/collect-release.sh <artifacts-dir> <output-dir>
#   artifacts-dir   one directory packages-<platform-id>-<arch> per platform of
#                   platforms.json and architecture (x86_64, aarch64)
#   output-dir      created if missing; must be empty
# Takes the main package of each, and one source RPM: that of el9 or, without el9
# in platforms.json, of the first RPM platform there. Debug packages, the other
# source packages and build records are left out.
set -euo pipefail

die() {
    echo "collect-release.sh: $*" >&2
    exit 1
}

[ $# -eq 2 ] || { echo "usage: $0 <artifacts-dir> <output-dir>" >&2; exit 2; }
artifacts=$1
output=$2
platforms=$(dirname -- "${BASH_SOURCE[0]}")/platforms.json
arches=(x86_64 aarch64)
declare -A deb_arch=([x86_64]=amd64 [aarch64]=arm64)

[ -d "$artifacts" ] || die "no directory $artifacts"
mkdir -p "$output"
[ -z "$(ls -A "$output")" ] || die "$output is not empty"

shopt -s nullglob
errors=0
error() {
    echo "collect-release.sh: $*" >&2
    errors=$((errors + 1))
}

# collect <artifact> <file name pattern>: copies the one file that matches.
collect() {
    local dir=$artifacts/$1 files name
    [ -d "$dir" ] || { error "missing artifact $1"; return; }
    # shellcheck disable=SC2206 # the pattern has to expand
    files=("$dir"/$2)
    [ ${#files[@]} -eq 1 ] || { error "$1: ${#files[@]} files match $2, expected 1"; return; }
    # GitHub replaces "~" in the names of release files with ".": do it first,
    # so that SHA256SUMS has the names that users download.
    name=${files[0]##*/}
    name=${name//\~/.}
    [ ! -e "$output/$name" ] || { error "$1: duplicate file name $name"; return; }
    cp -- "${files[0]}" "$output/$name"
}

list=$(jq -r '.[] | "\(.id) \(.format)"' "$platforms")
expected=1 # the source RPM
while read -r id format; do
    for arch in "${arches[@]}"; do
        expected=$((expected + 1))
        case $format in
        rpm) collect "packages-$id-$arch" "valkey-proxy-[0-9]*.$arch.rpm" ;;
        deb) collect "packages-$id-$arch" "valkey-proxy_*_${deb_arch[$arch]}.deb" ;;
        *) die "$id: unknown package format '$format'" ;;
        esac
    done
done <<<"$list"
# Both architectures build the same source RPM: take one.
source_id=$(jq -r 'map(select(.format == "rpm").id) | if index("el9") then "el9" else first end' "$platforms")
collect "packages-$source_id-x86_64" "valkey-proxy-[0-9]*.src.rpm"

[ "$errors" -eq 0 ] || die "$errors errors"
collected=("$output"/*)
[ ${#collected[@]} -eq "$expected" ] ||
    die "collected ${#collected[@]} files, expected $expected"

(cd "$output" && sha256sum valkey-proxy* >SHA256SUMS)
echo "collect-release.sh: $expected packages and SHA256SUMS in $output"
