#include "zmalloc.h"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;

#define CHECK(cond, msg)                                            \
    do {                                                            \
        if (!(cond)) {                                              \
            printf("  [FAIL] %s (%s:%d)\n", msg, __FILE__, __LINE__); \
            failures++;                                             \
        } else {                                                    \
            printf("  [PASS] %s\n", msg);                           \
        }                                                           \
    } while (0)

int main(void) {
    printf("=== zmalloc (%s) ===\n", zmalloc_allocator_name());
    size_t base = zmalloc_used_memory();

    /* No prefix: z* returns the underlying allocator's pointer directly. ASan
     * (accounting off) can return 8-byte aligned memory; normal builds are
     * 16-byte aligned. */
    int accounting = 0;

    void *p = zmalloc(100);
    CHECK(p != NULL, "zmalloc returns non-NULL");
    accounting = zmalloc_used_memory() > base;
    CHECK(((uintptr_t)p % (accounting ? 16 : 8)) == 0, "zmalloc result is aligned");
    CHECK(zmalloc_used_memory() >= base + 100, "zmalloc updates used_memory");
    memset(p, 0x5a, 100);

    void *q = zcalloc(16, 8);
    CHECK(q != NULL, "zcalloc returns non-NULL");
    const unsigned char *z = q;
    int zeroed = 1;
    for (int i = 0; i < 128; i++)
        if (z[i] != 0) zeroed = 0;
    CHECK(zeroed, "zcalloc zeroes memory");

    void *r = zrealloc(p, 4096);
    CHECK(r != NULL, "zrealloc grows");
    CHECK(((uintptr_t)r % (accounting ? 16 : 8)) == 0, "zrealloc result is aligned");
    int kept = 1;
    for (int i = 0; i < 100; i++)
        if (((unsigned char *)r)[i] != 0x5a) kept = 0;
    CHECK(kept, "zrealloc preserves contents");
    zfree(r);
    zfree(q);

    char *s = zstrdup("valkey-proxy");
    CHECK(s != NULL && strcmp(s, "valkey-proxy") == 0, "zstrdup copies string");
    zfree(s);

    zfree(NULL);
    CHECK(1, "zfree(NULL) is safe");

    void *e = zrealloc(NULL, 32);
    CHECK(e != NULL, "zrealloc(NULL, n) allocates");
    e = zrealloc(e, 0);
    CHECK(e == NULL, "zrealloc(p, 0) frees and returns NULL");

    /* Stress allocate / realloc / free in mixed sizes; used_memory must return
     * to its starting value (no leaks in the allocator layer). */
    void *arr[64];
    for (int round = 0; round < 20; round++) {
        for (int i = 0; i < 64; i++) {
            arr[i] = zmalloc((size_t)(i * 17 + 1));
            if (!arr[i]) {
                printf("  [FAIL] stress allocation round %d index %d\n", round, i);
                failures++;
                return 1;
            }
            memset(arr[i], i, (size_t)(i * 17 + 1));
        }
        for (int i = 0; i < 64; i += 2)
            arr[i] = zrealloc(arr[i], (size_t)(i * 31 + 8));
        for (int i = 0; i < 64; i++)
            zfree(arr[i]);
    }
    CHECK(zmalloc_used_memory() == base, "used_memory returns to baseline (no leaks)");

    printf("zmalloc tests: %d failure(s)\n", failures);
    return failures ? 1 : 0;
}
