#ifndef ZMALLOC_H
#define ZMALLOC_H

#include <stddef.h>

/* Allocation for valkey-proxy's own code. Third-party libraries (OpenSSL,
 * Lua, ...) keep using the libc allocator: malloc/free are never redefined as
 * macros, call sites opt in explicitly via the z* names. */

void *zmalloc(size_t size);
void *zcalloc(size_t count, size_t size);
void *zrealloc(void *ptr, size_t size);
void zfree(void *ptr);
char *zstrdup(const char *s);

/* Bytes currently held by the z* allocator, derived from the underlying
 * allocator's usable size (actual block sizes, not requested bytes).
 * Thread-safe; 0 where no usable-size query is available and in ASan builds. */
size_t zmalloc_used_memory(void);

/* Active backend: "libc", "jemalloc" or "tcmalloc". */
const char *zmalloc_allocator_name(void);

/* Called on allocation failure, before the z* function returns NULL. Default
 * is NULL: call sites handle OOM themselves (e.g. "out of memory" replies). */
void zmalloc_set_oom_handler(void (*oom_handler)(size_t size));

#endif /* ZMALLOC_H */
