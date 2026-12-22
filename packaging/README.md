# Packaging

Builds RPM and DEB packages of valkey-proxy in containers, and tests them.
To install a package, see the [main README](../README.md#install-from-packages).

| Path | Contents |
|---|---|
| `platforms.json` | the platforms, with the images to build and test on |
| `build.sh`, `build-in-container.sh` | build the packages of one platform |
| `test.sh` | installs a built package and checks the service |
| `collect-release.sh` | picks the files of a GitHub release |
| `common/` | systemd unit, user definition and the script that makes the packaged `proxy.conf` |
| `rpm/`, `debian/` | spec file and `debian/` directory |

## Build

Needs bash, git, jq and docker. Packages are built for the architecture of the host.

```bash
packaging/build.sh el9             # snapshot: <PROXY_VERSION>~git<date>.<commit>
packaging/build.sh el9 0.2.0-rc1   # the version of a tag, without the "v"
```

The source is the last commit; uncommitted changes outside `packaging/` are not built. The packages
are written to `build/packages/<platform>/`. That directory is emptied first, and `make clean` removes it.

A pre-release has a `~` in its package version (`0.2.0~rc1`), so that `0.2.0` is an upgrade from it.

To save time, set `IMAGE` to an image of the same distribution with the build dependencies installed:

```bash
IMAGE=my-el9-build packaging/build.sh el9
```

## Test

```bash
packaging/test.sh el9               # on every test image of the platform
packaging/test.sh el9 almalinux:9   # on one image
```

This installs the package from `build/packages/` in a container that runs systemd, starts the service
against a one-node cluster, and checks serving, the sandbox, `PROXY CONFIG SAVE`, the Unix socket,
reinstalling and removal. The container gets `SYS_ADMIN` and runs without the AppArmor profile, which
systemd needs. Prepared images are kept; `docker rmi $(docker images -q valkey-proxy-test)` removes them.

There is no older release to upgrade from yet, so the upgrade checks reinstall the same version.

## Add a platform

Add an entry to `platforms.json`:

| Field | Meaning |
|---|---|
| `id` | name used by the scripts and in CI |
| `format` | `rpm` or `deb` |
| `image` | image to build in |
| `dist` | RPM: release suffix such as `.lp156`, if the image doesn't define one |
| `codename` | DEB: release name such as `noble`, part of the package version |
| `test_images` | images to test on |

Then build and test it. The images must exist for x86_64 and ARM. CI and the release take the platform
from this file. Its package file names must differ from those of every other platform.

## CI and releases

The [Packages workflow](../.github/workflows/packages.yml) builds and tests every platform on x86_64 and
ARM for pushes to `main` and for pull requests that touch the packages. The results are artifacts of the
run, named `packages-<platform>-<arch>`.

A release tag runs the same workflow on the tagged commit (see [Releasing](../README.md#releasing)).
`collect-release.sh` then takes the main package of every platform and architecture and one source RPM
(from el9 or, without it, the first RPM platform), changes `~` to `.` in the file names as GitHub would,
and writes `SHA256SUMS`. It fails if a package is missing, and also runs at the end of every Packages
run. Debug packages stay in the artifacts of the run, which are kept for 7 days.
