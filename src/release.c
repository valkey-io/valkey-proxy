/* Build information: the git commit and dirty marker of the tree this binary
 * was built from, and a build id. release.h is generated into the build
 * directory by tools/mkreleasehdr.sh on every make. */
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "release.h"
#include "version.h"

const char *proxy_git_sha1(void) {
    return PROXY_GIT_SHA1;
}

/* Line count of `git diff HEAD -- src Makefile`; "0" means a clean tree. */
const char *proxy_git_dirty(void) {
    return PROXY_GIT_DIRTY;
}

/* Hex FNV-1a hash of everything identifying this build, so two binaries
 * built from different trees, hosts or times tell apart. */
const char *proxy_build_id(void) {
    static char buf[17];
    if (!buf[0]) {
        const char *raw = PROXY_NAME PROXY_VERSION PROXY_BUILD_ID PROXY_GIT_DIRTY PROXY_GIT_SHA1;
        uint64_t h = 1469598103934665603ULL;
        for (const unsigned char *p = (const unsigned char *)raw; *p; p++) {
            h ^= *p;
            h *= 1099511628211ULL;
        }
        snprintf(buf, sizeof(buf), "%llx", (unsigned long long)h);
    }
    return buf;
}

void proxy_version_string(char *buf, size_t cap) {
#ifdef USE_TLS
    const char *tls = "yes";
#else
    const char *tls = "no";
#endif
    snprintf(buf, cap, "v=%s stage=%s sha=%s tls=%s bits=%d build=%s", PROXY_VERSION, PROXY_RELEASE_STAGE,
             proxy_git_sha1(), tls, (int)(sizeof(long) * 8), proxy_build_id());
}
