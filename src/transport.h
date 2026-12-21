#ifndef PROXY_TRANSPORT_H
#define PROXY_TRANSPORT_H

#include <unistd.h>
#include <sys/socket.h>
#include <sys/time.h>
#include "rdma.h"

static inline ssize_t transport_read(int fd, void *buf, size_t len) {
    return rdma_is_fd(fd) ? rdma_read_fd(fd, buf, len) : read(fd, buf, len);
}

static inline ssize_t transport_write(int fd, const void *buf, size_t len) {
    return rdma_is_fd(fd) ? rdma_write_fd(fd, buf, len) : write(fd, buf, len);
}

static inline void transport_close(int fd) {
    if (rdma_is_fd(fd))
        rdma_close_fd(fd);
    else
        close(fd);
}

static inline int transport_accept(int fd) {
    return rdma_is_fd(fd) ? rdma_accept_fd(fd) : accept(fd, NULL, NULL);
}

static inline void transport_recv_timeout(int fd, int ms) {
    if (rdma_is_fd(fd)) {
        rdma_timeout(fd, ms);
    } else {
        struct timeval tv = {.tv_sec = ms / 1000, .tv_usec = (ms % 1000) * 1000};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    }
}

static inline int transport_sockname(int fd, struct sockaddr *addr, socklen_t *len, int peer) {
    if (rdma_is_fd(fd)) return rdma_sockname(fd, addr, len, peer);
    return peer ? getpeername(fd, addr, len) : getsockname(fd, addr, len);
}

#endif
