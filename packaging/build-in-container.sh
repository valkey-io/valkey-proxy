#!/usr/bin/env bash
# Runs as root inside the build container; started by build.sh, which mounts on
# /input the source tarball with the stamped spec (RPM) or debian/ directory
# (DEB), this directory on /packaging and the output directory on /output.
set -euo pipefail

# Hand the packages back to the user who called build.sh, also on failure.
trap 'chown -R "$HOST_UID:$HOST_GID" /output' EXIT

install_rpm_build_deps() {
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

build_rpm() {
    install_rpm_build_deps
    local topdir=/tmp/rpmbuild
    mkdir -p "$topdir/SOURCES"
    cp /input/*.tar.gz /packaging/common/* "$topdir/SOURCES/"
    rpmbuild -ba --define "_topdir $topdir" ${RPM_DIST:+--define "dist $RPM_DIST"} \
        /input/valkey-proxy.spec
    cp "$topdir"/RPMS/*/*.rpm "$topdir"/SRPMS/*.rpm /output/
}

install_deb_build_deps() {
    local missing=() package
    for package in build-essential debhelper libssl-dev; do
        dpkg -s "$package" >/dev/null 2>&1 || missing+=("$package")
    done
    [ ${#missing[@]} -eq 0 ] && return
    export DEBIAN_FRONTEND=noninteractive
    apt-get update
    apt-get install -y --no-install-recommends "${missing[@]}"
}

build_deb() {
    install_deb_build_deps
    local work=/tmp/debbuild
    mkdir "$work"
    cp /input/*.orig.tar.gz "$work/"
    tar -C "$work" -xzf "$work"/*.orig.tar.gz
    cp -r /input/debian "$work"/valkey-proxy-*/
    (cd "$work"/valkey-proxy-*/ && dpkg-buildpackage -us -uc)
    # Binary and source packages, .buildinfo and .changes
    find "$work" -maxdepth 1 -type f -exec cp -t /output/ {} +
}

if [ -d /input/debian ]; then
    build_deb
else
    build_rpm
fi
