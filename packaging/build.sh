#!/usr/bin/env bash
# Builds the packages for one platform of platforms.json, in a container, from
# the committed source (HEAD).
#
# Usage: packaging/build.sh <platform-id> [version]
#   version   a tag version: 0.2.0 or 0.2.0-rc1
#             default: <PROXY_VERSION>~git<commit date>.<commit id>
#   IMAGE     environment variable, overrides the platform's container image
# Packages are written to build/packages/<platform-id>/.
set -euo pipefail

usage() {
    echo "usage: $0 <platform-id> [version, like 0.2.0 or 0.2.0-rc1]" >&2
    exit 2
}
die() {
    echo "build.sh: $*" >&2
    exit 1
}

[ $# -eq 1 ] || [ $# -eq 2 ] || usage
platform_id=$1
packaging=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(git -C "$packaging" rev-parse --show-toplevel)

platform=$(jq -c --arg id "$platform_id" '.[] | select(.id == $id)' "$packaging/platforms.json")
if [ -z "$platform" ]; then
    known=$(jq -r 'map(.id) | join(" ")' "$packaging/platforms.json")
    echo "build.sh: unknown platform '$platform_id'; known: $known" >&2
    exit 2
fi
field() { jq -r ".$1" <<<"$platform"; }
format=$(field format)
image=${IMAGE:-$(field image)}

full_sha=$(git -C "$repo" rev-parse HEAD)
sha=${full_sha:0:8}
epoch=$(git -C "$repo" log -1 --format=%ct HEAD)

base=$(git -C "$repo" show HEAD:src/version.h |
    sed -n 's/^#define PROXY_VERSION[[:space:]]*"\(.*\)"$/\1/p')
# "~" sorts before the release: 0.2.0~rc1 is older than 0.2.0
tilde='~'
if [ $# -eq 2 ]; then
    [[ $2 =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc[0-9]+)?$ ]] || usage
    version=${2/-/$tilde}
    [ "${2%%-*}" = "$base" ] ||
        echo "build.sh: warning: version $2, but PROXY_VERSION in src/version.h is '$base'" >&2
else
    [[ $base =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "no usable PROXY_VERSION in src/version.h"
    date=$(TZ=UTC0 git -C "$repo" log -1 --date=format-local:%Y%m%d --format=%cd HEAD)
    version=$base${tilde}git$date.$sha
fi

if [ -n "$(git -C "$repo" status --porcelain)" ]; then
    echo "build.sh: warning: the tree is dirty; uncommitted changes are not in the" \
        "source that is built (only packaging/ is used as it is on disk)" >&2
fi

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
# source_tarball <name>: HEAD, under valkey-proxy-<version>/
source_tarball() {
    git -C "$repo" archive --format=tar.gz --prefix="valkey-proxy-$version/" \
        -o "$stage/$1" HEAD
}
case $format in
rpm)
    source_tarball "valkey-proxy-$version.tar.gz"
    {
        sed -e "s/^Version:.*/Version:        $version/" \
            -e "s/^%global git_sha1 .*/%global git_sha1 $sha/" \
            "$packaging/rpm/valkey-proxy.spec"
        printf '* %s lucasyonge <lucasyonge@gmail.com> - %s-1\n- Build of %s\n' \
            "$(LC_ALL=C date -u -d "@$epoch" '+%a %b %d %Y')" "$version" "$sha"
    } >"$stage/valkey-proxy.spec"
    ;;
deb)
    source_tarball "valkey-proxy_$version.orig.tar.gz"
    codename=$(field codename)
    cp -r "$packaging/debian" "$stage/debian"
    cp "$packaging/common/valkey-proxy.service" "$packaging/common/gen-conf.sh" \
        "$stage/debian/"
    echo "$sha" >"$stage/debian/git-sha1"
    sed -i -e "1s/.*/valkey-proxy ($version-1.$codename) $codename; urgency=medium/" \
        -e "s/^  \* .*/  * Build of $sha/" \
        -e "s/^\( -- .*>  \).*/\1$(LC_ALL=C date -u -R -d "@$epoch")/" \
        "$stage/debian/changelog"
    ;;
*) die "$platform_id: unknown package format '$format'" ;;
esac

output=$repo/build/packages/$platform_id
mkdir -p "$output"
rm -f "$output"/*

echo "build.sh: valkey-proxy $version ($sha) for $platform_id in $image"
docker run --rm \
    -e SOURCE_DATE_EPOCH="$epoch" \
    -e RPM_DIST="$(field dist)" \
    -e HOST_UID="$(id -u)" \
    -e HOST_GID="$(id -g)" \
    -v "$stage:/input:ro" \
    -v "$packaging:/packaging:ro" \
    -v "$output:/output" \
    "$image" bash /packaging/build-in-container.sh

echo "build.sh: packages in $output"
ls -1 "$output"
