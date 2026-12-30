#include "zmalloc.h"
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* Backend selection (from the Makefile):
 *   ZMALLOC_LIB_JEMALLOC / ZMALLOC_LIB_TCMALLOC / none (= libc)
 * ZMALLOC_FORCE_LIBC is set for ASan/LSan builds: ASan intercepts libc malloc
 * and cannot inspect jemalloc/tcmalloc arenas, so leak detection always uses
 * the libc backend regardless of MALLOC_LIB. */

#if defined(ZMALLOC_FORCE_LIBC)
#undef ZMALLOC_LIB_JEMALLOC
#undef ZMALLOC_LIB_TCMALLOC
#endif

#if defined(ZMALLOC_LIB_JEMALLOC) && defined(ZMALLOC_LIB_TCMALLOC)
#error "define only one of ZMALLOC_LIB_JEMALLOC / ZMALLOC_LIB_TCMALLOC"
#endif

/* No size prefix on allocations: each backend queries the block size from its
 * pointer, so z* returns the exact pointer from the underlying allocator with
 * zero per-allocation overhead and full alignment. This keeps OpenSSL, Lua and
 * other libraries on libc malloc unaffected. */
#if defined(ZMALLOC_LIB_JEMALLOC)
#define ZMALLOC_BACKEND "jemalloc"
extern void *je_malloc(size_t);
extern void *je_calloc(size_t, size_t);
extern void *je_realloc(void *, size_t);
extern void je_free(void *);
extern size_t je_malloc_usable_size(void *);
#define ZALLOC_RAW(s)      je_malloc(s)
#define ZCALLOC_RAW(n, s)  je_calloc(n, s)
#define ZREALLOC_RAW(p, s) je_realloc(p, s)
#define ZFREE_RAW(p)       je_free(p)
#define ZALLOC_SIZE(p)     je_malloc_usable_size(p)
#define ZMALLOC_HAS_SIZE   1
#elif defined(ZMALLOC_LIB_TCMALLOC)
#define ZMALLOC_BACKEND "tcmalloc"
extern void *tc_malloc(size_t);
extern void *tc_calloc(size_t, size_t);
extern void *tc_realloc(void *, size_t);
extern void tc_free(void *);
extern size_t tc_malloc_size(const void *);
#define ZALLOC_RAW(s)      tc_malloc(s)
#define ZCALLOC_RAW(n, s)  tc_calloc(n, s)
#define ZREALLOC_RAW(p, s) tc_realloc(p, s)
#define ZFREE_RAW(p)       tc_free(p)
#define ZALLOC_SIZE(p)     tc_malloc_size(p)
#define ZMALLOC_HAS_SIZE   1
#else
#define ZMALLOC_BACKEND "libc"
#define ZALLOC_RAW(s)      malloc(s)
#define ZCALLOC_RAW(n, s)  calloc(n, s)
#define ZREALLOC_RAW(p, s) realloc(p, s)
#define ZFREE_RAW(p)       free(p)
#if defined(__linux__)
#include <malloc.h>
#define ZALLOC_SIZE(p)   malloc_usable_size(p)
#define ZMALLOC_HAS_SIZE 1
#elif defined(__APPLE__)
#include <malloc/malloc.h>
#define ZALLOC_SIZE(p)   malloc_size(p)
#define ZMALLOC_HAS_SIZE 1
#else
#define ZMALLOC_HAS_SIZE 0
#endif
#endif

/* ASan builds disable accounting (its allocator may not implement the usable-
 * size query consistently); leak detection is LSan's job there. */
#if defined(ZMALLOC_NO_ACCOUNTING)
#undef ZMALLOC_HAS_SIZE
#define ZMALLOC_HAS_SIZE 0
#endif

static _Atomic size_t used_memory = 0;
static void (*oom_handler)(size_t) = NULL;

static void zmalloc_oom(size_t size) {
    if (oom_handler) oom_handler(size);
}

void zmalloc_set_oom_handler(void (*handler)(size_t)) {
    oom_handler = handler;
}

const char *zmalloc_allocator_name(void) {
    return ZMALLOC_BACKEND;
}

size_t zmalloc_used_memory(void) {
    return atomic_load_explicit(&used_memory, memory_order_relaxed);
}

void *zmalloc(size_t size) {
    void *p = ZALLOC_RAW(size);
    if (!p) {
        zmalloc_oom(size);
        return NULL;
    }
#if ZMALLOC_HAS_SIZE
    atomic_fetch_add_explicit(&used_memory, ZALLOC_SIZE(p), memory_order_relaxed);
#endif
    return p;
}

void *zcalloc(size_t count, size_t size) {
    if (count && size > SIZE_MAX / count) {
        zmalloc_oom(size);
        return NULL;
    }
    void *p = ZCALLOC_RAW(count, size);
    if (!p) {
        zmalloc_oom(count * size);
        return NULL;
    }
#if ZMALLOC_HAS_SIZE
    atomic_fetch_add_explicit(&used_memory, ZALLOC_SIZE(p), memory_order_relaxed);
#endif
    return p;
}

void *zrealloc(void *ptr, size_t size) {
    if (!ptr) return zmalloc(size);
    if (size == 0) {
        zfree(ptr);
        return NULL;
    }
#if ZMALLOC_HAS_SIZE
    size_t oldsize = ZALLOC_SIZE(ptr);
#endif
    void *p = ZREALLOC_RAW(ptr, size);
    if (!p) {
        zmalloc_oom(size);
        return NULL;
    }
#if ZMALLOC_HAS_SIZE
    atomic_fetch_sub_explicit(&used_memory, oldsize, memory_order_relaxed);
    atomic_fetch_add_explicit(&used_memory, ZALLOC_SIZE(p), memory_order_relaxed);
#endif
    return p;
}

void zfree(void *ptr) {
    if (!ptr) return;
#if ZMALLOC_HAS_SIZE
    atomic_fetch_sub_explicit(&used_memory, ZALLOC_SIZE(ptr), memory_order_relaxed);
#endif
    ZFREE_RAW(ptr);
}

char *zstrdup(const char *s) {
    size_t len = strlen(s) + 1;
    char *p = zmalloc(len);
    if (p) memcpy(p, s, len);
    return p;
}
