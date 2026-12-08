#!/bin/sh
# Generates <outdir>/release.h with the git commit, dirty marker and build id
# of this build (see src/release.c). Run by the Makefile on every make; the
# header is rewritten only when the commit or dirty marker changed, so an
# unchanged tree doesn't recompile release.c.
#
# PROXY_GIT_SHA1 / PROXY_GIT_DIRTY override the values read from git, for
# builds without a .git directory (e.g. the Dockerfile).
OUT_DIR=${1:-build}
cd "$(dirname "$0")/.." || exit 1

GIT_SHA1=${PROXY_GIT_SHA1:-$( (git rev-parse --short=8 HEAD 2>/dev/null || echo 00000000) | head -n1)}
GIT_DIRTY=${PROXY_GIT_DIRTY:-$(git diff --no-ext-diff HEAD -- src Makefile 2>/dev/null | wc -l | tr -d ' ')}
[ -n "$GIT_DIRTY" ] || GIT_DIRTY=0
if [ -n "$SOURCE_DATE_EPOCH" ]; then
    BUILD_ID=$SOURCE_DATE_EPOCH
else
    BUILD_ID=$(uname -n)-$(date +%s)
fi

mkdir -p "$OUT_DIR"
HDR="$OUT_DIR/release.h"
if [ -f "$HDR" ] &&
   grep -q "PROXY_GIT_SHA1 \"$GIT_SHA1\"" "$HDR" &&
   grep -q "PROXY_GIT_DIRTY \"$GIT_DIRTY\"" "$HDR"; then
    exit 0 # already up to date
fi

TMP="$HDR.tmp"
{
    echo "#define PROXY_GIT_SHA1 \"$GIT_SHA1\""
    echo "#define PROXY_GIT_DIRTY \"$GIT_DIRTY\""
    echo "#define PROXY_BUILD_ID \"$BUILD_ID\""
} > "$TMP" && mv "$TMP" "$HDR"
