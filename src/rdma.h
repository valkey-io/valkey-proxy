#ifndef PROXY_RDMA_H
#define PROXY_RDMA_H

#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>
#include <sys/socket.h>

#define RDMA_READABLE 1
#define RDMA_WRITABLE 2
#define RDMA_CLOSED   4

#define RDMA_MIN_RX_SIZE      (64u * 1024u)
#define RDMA_DEFAULT_RX_SIZE  (1024u * 1024u)
#define RDMA_MAX_RX_SIZE      (16u * 1024u * 1024u)
#define RDMA_COMP_VECTOR_AUTO (-1)
#define RDMA_MAX_COMP_VECTOR  1024

/* Preserve the fd API name without interposing librdmacm's rdma_listen symbol. */
#define rdma_listen proxy_rdma_listen

#if defined(USE_RDMA) && USE_RDMA

/* Registry slots grant no reference; each fd needs one owner, including close. */
int rdma_configure(uint32_t rx_size, int completion_vector);
int rdma_init(int fd_limit);
int rdma_is_fd(int fd);
int rdma_listen(const char *ip, int port);
int rdma_accept_fd(int listener);
int rdma_connect_fd(const char *host, int port, int timeout_ms);
ssize_t rdma_read_fd(int fd, void *buf, size_t size);
ssize_t rdma_write_fd(int fd, const void *buf, size_t size);
int rdma_flush_fd(int fd);
void rdma_close_fd(int fd);
void rdma_nonblocking(int fd);
void rdma_timeout(int fd, int ms);
/* Keep physical READ interest at mask zero so control traffic can progress. */
int rdma_watch(int fd, int mask);
/* Returns 1 if fd is already registered on el (skip epoll_ctl), 0 if it must be added, -1 on error. */
int rdma_watch_el(int fd, int mask, const void *el);
/* Record el after el_api_add() succeeds so a failed add is not cached. */
void rdma_mark_el(int fd, const void *el);
int rdma_events(int fd);
/* Suppress CQ notification re-arm while the worker is actively polling in userspace. */
int rdma_events_ex(int fd, int rearm);
/* Pure userspace CQ poll (0 syscalls); returns ready business mask. */
int rdma_poll_ready(int fd);
/* Re-arm CQ interrupts and drain any final events before sleeping in el_poll(-1). */
int rdma_arm_before_sleep(int fd);
int rdma_sockname(int fd, struct sockaddr *addr, socklen_t *len, int peer);

#else

static inline int rdma_configure(uint32_t rx_size, int completion_vector) {
    (void)rx_size;
    (void)completion_vector;
    return 0;
}
static inline int rdma_init(int fd_limit) {
    (void)fd_limit;
    return 0;
}
static inline int rdma_is_fd(int fd) {
    (void)fd;
    return 0;
}
static inline int rdma_listen(const char *ip, int port) {
    (void)ip;
    (void)port;
    errno = ENOTSUP;
    return -1;
}
static inline int rdma_accept_fd(int listener) {
    (void)listener;
    errno = ENOTSUP;
    return -1;
}
static inline int rdma_connect_fd(const char *host, int port, int timeout_ms) {
    (void)host;
    (void)port;
    (void)timeout_ms;
    errno = ENOTSUP;
    return -1;
}
static inline ssize_t rdma_read_fd(int fd, void *buf, size_t size) {
    (void)fd;
    (void)buf;
    (void)size;
    errno = ENOTSUP;
    return -1;
}
static inline ssize_t rdma_write_fd(int fd, const void *buf, size_t size) {
    (void)fd;
    (void)buf;
    (void)size;
    errno = ENOTSUP;
    return -1;
}
static inline int rdma_flush_fd(int fd) {
    (void)fd;
    return 1;
}
static inline void rdma_close_fd(int fd) {
    (void)fd;
}
static inline void rdma_nonblocking(int fd) {
    (void)fd;
}
static inline void rdma_timeout(int fd, int ms) {
    (void)fd;
    (void)ms;
}
static inline int rdma_watch(int fd, int mask) {
    (void)fd;
    return mask;
}
static inline int rdma_watch_el(int fd, int mask, const void *el) {
    (void)fd;
    (void)mask;
    (void)el;
    return 0;
}
static inline void rdma_mark_el(int fd, const void *el) {
    (void)fd;
    (void)el;
}
static inline int rdma_events(int fd) {
    (void)fd;
    return 0;
}
static inline int rdma_events_ex(int fd, int rearm) {
    (void)fd;
    (void)rearm;
    return 0;
}
static inline int rdma_poll_ready(int fd) {
    (void)fd;
    return 0;
}
static inline int rdma_arm_before_sleep(int fd) {
    (void)fd;
    return 0;
}
static inline int rdma_sockname(int fd, struct sockaddr *addr, socklen_t *len, int peer) {
    (void)fd;
    (void)addr;
    (void)len;
    (void)peer;
    errno = ENOTSUP;
    return -1;
}

#endif
#endif
