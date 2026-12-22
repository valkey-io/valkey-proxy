#!/usr/bin/env bash
# Runs as root inside the build container; started by build.sh, which mounts
# the source tarball and stamped spec on /input, this directory on /packaging
# and the output directory on /output.
set -euo pipefail

# Hand the packages back to the user who called build.sh, also on failure.
trap 'chown -R "$HOST_UID:$HOST_GID" /output' EXIT

install_build_deps() {
    local packages=(rpm-build gcc make tar gzip systemd-rpm-macros)
    local install=(dnf install -y) missing=() package
    if command -v zypper >/dev/null; then
        packages+=(libopenssl-devel sysuser-shadow sysuser-tools)
        install=(zypper --non-interactive install --no-recommends)
    else
        packages+=(openssl-devel)
    fi
    # Only what is missing, so that a prepared image needs no package mirror.
    for package in "${packages[@]}"; do
        rpm -q --whatprovides "$package" >/dev/null || missing+=("$package")
    done
    [ ${#missing[@]} -eq 0 ] || "${install[@]}" "${missing[@]}"
}

install_build_deps

topdir=/tmp/rpmbuild
mkdir -p "$topdir/SOURCES"
cp /input/*.tar.gz /packaging/common/* "$topdir/SOURCES/"
rpmbuild -ba --define "_topdir $topdir" ${RPM_DIST:+--define "dist $RPM_DIST"} \
    /input/valkey-proxy.spec
cp "$topdir"/RPMS/*/*.rpm "$topdir"/SRPMS/*.rpm /output/
