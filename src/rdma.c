#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#if defined(USE_RDMA) && USE_RDMA
#ifndef __linux__
#error "USE_RDMA requires Linux, librdmacm and libibverbs"
#endif

/* Capture librdmacm's listen before the alias to avoid symbol interposition. */
#include <rdma/rdma_cma.h>
static int rdma_cm_listen(struct rdma_cm_id *id, int backlog) {
    return rdma_listen(id, backlog);
}
#endif

#include "rdma.h"

#if defined(USE_RDMA) && USE_RDMA
#include <arpa/inet.h>
#include <endian.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <poll.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/timerfd.h>
#include <time.h>
#include <unistd.h>

#define RDMA_CMD_SIZE        32u
#define RDMA_MAX_WR          1024u
#define RDMA_MIN_WR          16u
#define RDMA_CONTROL_RESERVE 8u
#define RDMA_SIGNAL_BATCH    64u
#define RDMA_MAX_INLINE      96u
#define RDMA_CQ_ACK_BATCH    64u
#define RDMA_MIN_WINDOW      RDMA_MIN_RX_SIZE
#define RDMA_MAX_WINDOW      RDMA_MAX_RX_SIZE
#define RDMA_HANDSHAKE_MS    5000
#define RDMA_SEND_WR_BASE    (1ULL << 32)
#define RDMA_DATA_WR_BASE    (2ULL << 32)

enum RdmaPhase { RP_NEW, RP_ADDR, RP_ROUTE, RP_CONNECT, RP_ESTABLISHED };
enum RdmaOpcode { RC_GET_FEATURE, RC_SET_FEATURE, RC_KEEPALIVE, RC_REGISTER };
enum RdmaEvent { RE_CM = 1, RE_CQ, RE_KICK, RE_TIMER };

typedef struct RdmaQueuedControl {
    struct RdmaQueuedControl *next;
    unsigned char wire[RDMA_CMD_SIZE];
} RdmaQueuedControl;

typedef struct RdmaWindow {
    uint64_t addr;
    uint32_t size;
    uint32_t key;
} RdmaWindow;

typedef struct RdmaFd {
    int fd;
    int kick_fd;
    int timer_fd;
    int listener;
    int nonblocking;
    int timeout_ms;
    int desired;
    int failed;
    int eof;
    int ready;
    int flushing;
    int started;
    int kicked;
    int cq_armed;
    int rx_drained;
    int polled_fast;
    const void *registered_el;
    enum RdmaPhase phase;
    int64_t handshake_deadline;
    struct rdma_event_channel *cm;
    struct rdma_cm_id *id;
    struct ibv_pd *pd;
    struct ibv_comp_channel *comp;
    struct ibv_cq *cq;
    unsigned int cq_events_to_ack;
    unsigned int wr_limit;
    unsigned int signal_batch;
    uint32_t max_inline_data;
    uint32_t max_msg_sz;
    unsigned int sq_used;
    unsigned int data_outstanding;
    unsigned int unsignaled_data;
    unsigned int queued_controls;
    RdmaQueuedControl *pending_head;
    RdmaQueuedControl *pending_tail;
    /* Combined command MR: [0..wr_limit-1] recv, [wr_limit..2*wr_limit-1] send. */
    unsigned char *cmd_buf;
    struct ibv_mr *cmd_mr;
    uint16_t *send_free;
    unsigned int send_free_top;
    uint32_t *send_data_credits;
    unsigned char *rx;
    struct ibv_mr *rx_mr;
    uint32_t rx_size;
    uint32_t rx_received;
    uint32_t rx_consumed;
    int rx_announced;
    int credit_pending;
    unsigned char *tx;
    struct ibv_mr *tx_mr;
    RdmaWindow peer;
    uint32_t tx_offset;
    int peer_pending;
    RdmaWindow next_peer;
} RdmaFd;

typedef struct RdmaRegistry {
    int limit;
    _Atomic(RdmaFd *) slots[];
} RdmaRegistry;

/* Registry slots grant no reference; callers must own the connection. */
static _Atomic(RdmaRegistry *) rdma_registry;
static _Atomic(unsigned int) rdma_next_comp_vec;
static _Atomic(uint32_t) rdma_cfg_rx_size = RDMA_DEFAULT_RX_SIZE;
static _Atomic(int) rdma_cfg_comp_vector = RDMA_COMP_VECTOR_AUTO;

_Static_assert(sizeof(uintptr_t) <= sizeof(uint64_t), "RDMA addresses require <=64-bit pointers");

static int64_t rdma_now(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) < 0) return -1;
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int rdma_remaining(int64_t deadline) {
    int64_t now, left;
    if (deadline < 0) return INT_MAX;
    now = rdma_now();
    if (now < 0) return -1;
    left = deadline - now;
    if (left <= 0) {
        errno = ETIMEDOUT;
        return -1;
    }
    return left > INT_MAX ? INT_MAX : (int)left;
}

static int rdma_deadline(int ms, int64_t *deadline) {
    int64_t now = rdma_now();
    if (now < 0) return -1;
    *deadline = ms < 0 ? -1 : now + ms;
    return 0;
}

int rdma_configure(uint32_t rx_size, int completion_vector) {
    if (rx_size < RDMA_MIN_RX_SIZE || rx_size > RDMA_MAX_RX_SIZE || completion_vector < RDMA_COMP_VECTOR_AUTO ||
        completion_vector > RDMA_MAX_COMP_VECTOR) {
        errno = EINVAL;
        return -1;
    }
    atomic_store_explicit(&rdma_cfg_rx_size, rx_size, memory_order_relaxed);
    atomic_store_explicit(&rdma_cfg_comp_vector, completion_vector, memory_order_relaxed);
    return 0;
}

int rdma_init(int fd_limit) {
    RdmaRegistry *r, *expected = NULL;
    size_t size;
    if (fd_limit <= 0 || (size_t)fd_limit > (SIZE_MAX - sizeof(*r)) / sizeof(r->slots[0])) {
        errno = EINVAL;
        return -1;
    }
    r = atomic_load_explicit(&rdma_registry, memory_order_acquire);
    if (r) {
        if (r->limit == fd_limit) return 0;
        errno = EALREADY;
        return -1;
    }
    size = sizeof(*r) + (size_t)fd_limit * sizeof(r->slots[0]);
    r = malloc(size);
    if (!r) return -1;
    r->limit = fd_limit;
    for (int i = 0; i < fd_limit; i++) atomic_init(&r->slots[i], NULL);
    if (!atomic_compare_exchange_strong_explicit(&rdma_registry, &expected, r, memory_order_acq_rel,
                                                 memory_order_acquire)) {
        free(r);
        if (expected->limit != fd_limit) {
            errno = EALREADY;
            return -1;
        }
    }
    return 0;
}

static RdmaFd *rdma_lookup(int fd) {
    RdmaRegistry *r = atomic_load_explicit(&rdma_registry, memory_order_acquire);
    if (!r || fd < 0 || fd >= r->limit) return NULL;
    return atomic_load_explicit(&r->slots[fd], memory_order_acquire);
}

int rdma_is_fd(int fd) {
    return rdma_lookup(fd) != NULL;
}

static RdmaFd *rdma_require(int fd) {
    RdmaFd *c = rdma_lookup(fd);
    if (!c) errno = EBADF;
    return c;
}

static int rdma_publish(RdmaFd *c) {
    RdmaRegistry *r = atomic_load_explicit(&rdma_registry, memory_order_acquire);
    RdmaFd *expected = NULL;
    if (!r || c->fd < 0 || c->fd >= r->limit) {
        errno = EMFILE;
        return -1;
    }
    if (!atomic_compare_exchange_strong_explicit(&r->slots[c->fd], &expected, c, memory_order_release,
                                                 memory_order_relaxed)) {
        errno = EEXIST;
        return -1;
    }
    return c->fd;
}

static void rdma_fail(RdmaFd *c, int error) {
    if (!c->failed) c->failed = error > 0 ? error : EIO;
}

static int rdma_verbs(RdmaFd *c, int ret) {
    if (!ret) return 0;
    rdma_fail(c, ret > 0 ? ret : EIO);
    errno = c->failed;
    return -1;
}

static int rdma_fd_flags(int fd) {
    int flags = fcntl(fd, F_GETFL);
    int fdflags;
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) return -1;
    fdflags = fcntl(fd, F_GETFD);
    if (fdflags < 0 || fcntl(fd, F_SETFD, fdflags | FD_CLOEXEC) < 0) return -1;
    return 0;
}

static int rdma_add_internal(RdmaFd *c, int fd, unsigned int tag) {
    struct epoll_event ev = {.events = EPOLLIN | EPOLLET, .data.u32 = tag};
    return epoll_ctl(c->fd, EPOLL_CTL_ADD, fd, &ev);
}

static int rdma_counter_drain(int fd) {
    uint64_t value;
    ssize_t n;
    for (;;) {
        n = read(fd, &value, sizeof(value));
        if (n == (ssize_t)sizeof(value)) continue;
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && errno == EAGAIN) return 0;
        if (n >= 0) errno = EIO;
        return -1;
    }
}

static int rdma_writable(const RdmaFd *c) {
    return c->ready && !c->failed && !c->eof && !c->flushing && !c->peer_pending && c->tx_offset < c->peer.size &&
           c->sq_used < c->wr_limit - RDMA_CONTROL_RESERVE;
}

static int rdma_business(const RdmaFd *c) {
    int flags = 0;
    if (c->failed || c->eof) return c->desired | RDMA_READABLE | RDMA_CLOSED;
    if (c->ready && c->rx_received > c->rx_consumed) flags |= RDMA_READABLE;
    if (rdma_writable(c) || (c->flushing && !c->data_outstanding)) flags |= RDMA_WRITABLE;
    return flags & c->desired;
}

static void rdma_kick(RdmaFd *c) {
    uint64_t one = 1;
    ssize_t n;
    if (c->kicked || !rdma_business(c)) return;
    do n = write(c->kick_fd, &one, sizeof(one));
    while (n < 0 && errno == EINTR);
    if (n == (ssize_t)sizeof(one))
        c->kicked = 1;
    else if (!(n < 0 && errno == EAGAIN))
        rdma_fail(c, errno);
}

/* Dedicated pages keep provider DONTFORK from affecting unrelated heap storage. */
static unsigned char *rdma_buffer(size_t size) {
    void *p = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    return p == MAP_FAILED ? NULL : p;
}

static void rdma_put16(unsigned char *p, uint16_t value) {
    value = htons(value);
    memcpy(p, &value, sizeof(value));
}
static void rdma_put32(unsigned char *p, uint32_t value) {
    value = htonl(value);
    memcpy(p, &value, sizeof(value));
}
static void rdma_put64(unsigned char *p, uint64_t value) {
    value = htobe64(value);
    memcpy(p, &value, sizeof(value));
}
static uint16_t rdma_get16(const unsigned char *p) {
    uint16_t value;
    memcpy(&value, p, sizeof(value));
    return ntohs(value);
}
static uint32_t rdma_get32(const unsigned char *p) {
    uint32_t value;
    memcpy(&value, p, sizeof(value));
    return ntohl(value);
}
static uint64_t rdma_get64(const unsigned char *p) {
    uint64_t value;
    memcpy(&value, p, sizeof(value));
    return be64toh(value);
}

static int rdma_post_control_wire(RdmaFd *c, const unsigned char *wire) {
    unsigned int slot;
    unsigned char *dst;
    struct ibv_sge sge;
    struct ibv_send_wr wr = {0}, *bad;
    if (!c->send_free_top) {
        rdma_fail(c, ENOBUFS);
        return -1;
    }
    slot = c->send_free[--c->send_free_top];
    dst = c->cmd_buf + (size_t)(c->wr_limit + slot) * RDMA_CMD_SIZE;
    memcpy(dst, wire, RDMA_CMD_SIZE);
    sge.addr = (uint64_t)(uintptr_t)dst;
    sge.length = RDMA_CMD_SIZE;
    sge.lkey = c->cmd_mr->lkey;
    wr.wr_id = RDMA_SEND_WR_BASE + slot;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = IBV_SEND_SIGNALED | (RDMA_CMD_SIZE <= c->max_inline_data ? IBV_SEND_INLINE : 0);
    if (rdma_verbs(c, ibv_post_send(c->id->qp, &wr, &bad)) < 0) {
        c->send_free[c->send_free_top++] = (uint16_t)slot;
        return -1;
    }
    /* RC/iWARP SQ executes in FIFO order: this signaled SEND also reaps any earlier unsignaled data WRs. */
    c->send_data_credits[slot] = c->unsignaled_data;
    c->unsignaled_data = 0;
    c->sq_used++;
    return 0;
}

static int rdma_queue_control(RdmaFd *c, const unsigned char *wire) {
    RdmaQueuedControl *cmd;
    if (c->queued_controls >= c->wr_limit) {
        rdma_fail(c, ENOBUFS);
        return -1;
    }
    cmd = malloc(sizeof(*cmd));
    if (!cmd) {
        rdma_fail(c, errno);
        return -1;
    }
    cmd->next = NULL;
    memcpy(cmd->wire, wire, RDMA_CMD_SIZE);
    if (c->pending_tail)
        c->pending_tail->next = cmd;
    else
        c->pending_head = cmd;
    c->pending_tail = cmd;
    c->queued_controls++;
    return 0;
}

static void rdma_update_ready(RdmaFd *c) {
    struct itimerspec off = {0};
    if (c->ready || c->failed || c->eof || c->phase != RP_ESTABLISHED || !c->rx_announced || !c->tx_mr) return;
    if (rdma_remaining(c->handshake_deadline) < 0) {
        rdma_fail(c, errno);
        return;
    }
    if (c->timer_fd >= 0 && timerfd_settime(c->timer_fd, 0, &off, NULL) < 0) {
        rdma_fail(c, errno);
        return;
    }
    c->ready = 1;
    c->handshake_deadline = -1;
}

static void rdma_flush_controls(RdmaFd *c) {
    unsigned char wire[RDMA_CMD_SIZE] = {0};
    if (c->phase != RP_ESTABLISHED || c->failed || c->eof) return;
    if (c->credit_pending && c->sq_used < c->wr_limit && c->send_free_top > 0) {
        rdma_put16(wire, RC_REGISTER);
        rdma_put64(wire + 16, (uint64_t)(uintptr_t)c->rx);
        rdma_put32(wire + 24, c->rx_size);
        rdma_put32(wire + 28, c->rx_mr->rkey);
        if (rdma_post_control_wire(c, wire) < 0) return;
        /* Reset offsets only after SEND grants the peer permission to reuse RX. */
        c->rx_received = c->rx_consumed = 0;
        c->credit_pending = 0;
        c->rx_announced = 1;
    }
    while (c->pending_head && c->sq_used < c->wr_limit && c->send_free_top > 0 && !c->failed) {
        RdmaQueuedControl *cmd = c->pending_head;
        if (rdma_post_control_wire(c, cmd->wire) < 0) return;
        c->pending_head = cmd->next;
        if (!c->pending_head) c->pending_tail = NULL;
        c->queued_controls--;
        free(cmd);
    }
    rdma_update_ready(c);
}

static int rdma_resources(RdmaFd *c) {
    struct ibv_device_attr device;
    struct ibv_port_attr port;
    struct ibv_qp_init_attr attr = {0};
    unsigned int limit = RDMA_MAX_WR;
    int comp_vec;
    if (!c->id->verbs || c->pd) {
        errno = EPROTO;
        goto fail;
    }
    if (rdma_verbs(c, ibv_query_device(c->id->verbs, &device)) < 0) return -1;
    if (c->id->port_num > 0 && ibv_query_port(c->id->verbs, c->id->port_num, &port) == 0 && port.max_msg_sz > 0)
        c->max_msg_sz = port.max_msg_sz;
    if (device.max_qp_wr < (int)RDMA_MIN_WR || device.max_cqe < (int)(2 * RDMA_MIN_WR) || device.max_sge < 1 ||
        c->id->verbs->num_comp_vectors < 1) {
        errno = ENOTSUP;
        goto fail;
    }
    if (limit > (unsigned int)device.max_qp_wr) limit = (unsigned int)device.max_qp_wr;
    if (limit > (unsigned int)device.max_cqe / 2) limit = (unsigned int)device.max_cqe / 2;
    if (limit > UINT16_MAX) limit = UINT16_MAX;
    c->wr_limit = limit;
    c->signal_batch = limit / 4;
    if (c->signal_batch > RDMA_SIGNAL_BATCH) c->signal_batch = RDMA_SIGNAL_BATCH;
    if (c->signal_batch < 1) c->signal_batch = 1;
    c->pd = ibv_alloc_pd(c->id->verbs);
    if (!c->pd) goto fail;
    c->comp = ibv_create_comp_channel(c->id->verbs);
    if (!c->comp || rdma_fd_flags(c->comp->fd) < 0) goto fail;
    if (rdma_add_internal(c, c->comp->fd, RE_CQ) < 0) goto fail;
    int cfg_vec = atomic_load_explicit(&rdma_cfg_comp_vector, memory_order_relaxed);
    if (cfg_vec >= 0) {
        comp_vec = cfg_vec % c->id->verbs->num_comp_vectors;
    } else {
        comp_vec = (int)(atomic_fetch_add_explicit(&rdma_next_comp_vec, 1, memory_order_relaxed) %
                         (unsigned int)c->id->verbs->num_comp_vectors);
    }
    c->cq = ibv_create_cq(c->id->verbs, (int)(2 * limit), c, c->comp, comp_vec);
    if (!c->cq) goto fail;
    if (rdma_verbs(c, ibv_req_notify_cq(c->cq, 0)) < 0) return -1;
    c->cq_armed = 1;
    attr.send_cq = c->cq;
    attr.recv_cq = c->cq;
    attr.qp_type = IBV_QPT_RC;
    attr.cap.max_send_wr = limit;
    attr.cap.max_recv_wr = limit;
    attr.cap.max_send_sge = 1;
    attr.cap.max_recv_sge = 1;
    attr.cap.max_inline_data = RDMA_MAX_INLINE;
    if (rdma_create_qp(c->id, c->pd, &attr) < 0) {
        memset(&attr, 0, sizeof(attr));
        attr.send_cq = c->cq;
        attr.recv_cq = c->cq;
        attr.qp_type = IBV_QPT_RC;
        attr.cap.max_send_wr = limit;
        attr.cap.max_recv_wr = limit;
        attr.cap.max_send_sge = 1;
        attr.cap.max_recv_sge = 1;
        if (rdma_create_qp(c->id, c->pd, &attr) < 0) goto fail;
    }
    if (attr.cap.max_send_wr < limit || attr.cap.max_recv_wr < limit) {
        errno = ENOTSUP;
        goto fail;
    }
    c->max_inline_data = attr.cap.max_inline_data > RDMA_MAX_INLINE ? RDMA_MAX_INLINE : attr.cap.max_inline_data;
    c->cmd_buf = rdma_buffer((size_t)limit * 2u * RDMA_CMD_SIZE);
    if (!c->cmd_buf) goto fail;
    c->cmd_mr = ibv_reg_mr(c->pd, c->cmd_buf, (size_t)limit * 2u * RDMA_CMD_SIZE, IBV_ACCESS_LOCAL_WRITE);
    if (!c->cmd_mr) goto fail;
    c->send_free = malloc((size_t)limit * sizeof(*c->send_free));
    c->send_data_credits = calloc((size_t)limit, sizeof(*c->send_data_credits));
    if (!c->send_free || !c->send_data_credits) goto fail;
    for (unsigned int i = 0; i < limit; i++) c->send_free[i] = (uint16_t)(limit - 1u - i);
    c->send_free_top = limit;
    c->rx_size = atomic_load_explicit(&rdma_cfg_rx_size, memory_order_relaxed);
    c->rx = rdma_buffer(c->rx_size);
    if (!c->rx) goto fail;
    c->rx_mr = ibv_reg_mr(c->pd, c->rx, c->rx_size, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    if (!c->rx_mr) goto fail;
    for (unsigned int base = 0; base < limit; base += 64u) {
        struct ibv_recv_wr rwr[64], *bad;
        struct ibv_sge rsge[64];
        unsigned int batch = limit - base < 64u ? limit - base : 64u;
        for (unsigned int i = 0; i < batch; i++) {
            unsigned int slot = base + i;
            rsge[i].addr = (uint64_t)(uintptr_t)(c->cmd_buf + (size_t)slot * RDMA_CMD_SIZE);
            rsge[i].length = RDMA_CMD_SIZE;
            rsge[i].lkey = c->cmd_mr->lkey;
            rwr[i].wr_id = slot + 1;
            rwr[i].sg_list = &rsge[i];
            rwr[i].num_sge = 1;
            rwr[i].next = (i + 1 < batch) ? &rwr[i + 1] : NULL;
        }
        if (rdma_verbs(c, ibv_post_recv(c->id->qp, &rwr[0], &bad)) < 0) return -1;
    }
    return 0;
fail:
    rdma_fail(c, errno);
    errno = c->failed;
    return -1;
}

static void rdma_apply_peer(RdmaFd *c) {
    unsigned char *tx;
    struct ibv_mr *mr;
    if (!c->peer_pending || c->data_outstanding || c->failed || c->eof) return;
    /* Peer resets can precede WRITE completions; keep TX registered until then. */
    if (!c->tx_mr || c->peer.size != c->next_peer.size) {
        tx = rdma_buffer(c->next_peer.size);
        if (!tx) goto fail;
        mr = ibv_reg_mr(c->pd, tx, c->next_peer.size, IBV_ACCESS_LOCAL_WRITE);
        if (!mr) {
            int error = errno;
            munmap(tx, c->next_peer.size);
            errno = error;
            goto fail;
        }
        if (c->tx_mr && ibv_dereg_mr(c->tx_mr)) {
            ibv_dereg_mr(mr);
            munmap(tx, c->next_peer.size);
            errno = EIO;
            goto fail;
        }
        if (c->tx) munmap(c->tx, c->peer.size);
        c->tx = tx;
        c->tx_mr = mr;
    }
    c->peer = c->next_peer;
    c->tx_offset = 0;
    c->peer_pending = 0;
    rdma_update_ready(c);
    return;
fail:
    rdma_fail(c, errno);
}

static void rdma_receive_control(RdmaFd *c, const unsigned char *wire, uint32_t size) {
    RdmaWindow window;
    unsigned char reply[RDMA_CMD_SIZE] = {0};
    if (size != RDMA_CMD_SIZE) goto invalid;
    switch (rdma_get16(wire)) {
        case RC_KEEPALIVE: return;
        case RC_GET_FEATURE:
            rdma_put16(reply, RC_GET_FEATURE);
            memcpy(reply + 2, wire + 2, 2);
            rdma_queue_control(c, reply);
            return;
        case RC_SET_FEATURE:
            if (rdma_get64(wire + 24) != 0) goto invalid;
            return;
        case RC_REGISTER:
            window.addr = rdma_get64(wire + 16);
            window.size = rdma_get32(wire + 24);
            window.key = rdma_get32(wire + 28);
            if (window.size < RDMA_MIN_WINDOW || window.size > RDMA_MAX_WINDOW || !window.addr ||
                window.addr > UINT64_MAX - window.size || c->peer_pending ||
                (c->peer.size && c->tx_offset != c->peer.size))
                goto invalid;
            c->next_peer = window;
            c->peer_pending = 1;
            rdma_apply_peer(c);
            return;
        default: break;
    }
invalid:
    rdma_fail(c, EPROTO);
}

static void rdma_completion(RdmaFd *c, const struct ibv_wc *wc, unsigned int *repost_slots, int *repost_count) {
    unsigned int slot;
    if (wc->status != IBV_WC_SUCCESS) {
        rdma_fail(c, EIO);
        return;
    }
    switch (wc->opcode) {
        case IBV_WC_RECV:
        case IBV_WC_RECV_RDMA_WITH_IMM:
            if (wc->wr_id < 1 || wc->wr_id > c->wr_limit) goto invalid;
            slot = (unsigned int)(wc->wr_id - 1);
            if (!c->failed && (!c->eof || wc->opcode == IBV_WC_RECV_RDMA_WITH_IMM)) {
                if (wc->opcode == IBV_WC_RECV) {
                    rdma_receive_control(c, c->cmd_buf + (size_t)slot * RDMA_CMD_SIZE, wc->byte_len);
                } else {
                    uint32_t n = ntohl(wc->imm_data);
                    if (!(wc->wc_flags & IBV_WC_WITH_IMM) || !c->rx_announced || wc->byte_len != n ||
                        n > c->rx_size - c->rx_received) {
                        rdma_fail(c, EPROTO);
                    } else {
                        c->rx_received += n;
                    }
                }
            }
            /* WRITE_WITH_IMM also consumes an RQ WQE; batch repost to avoid per-CQE lock/doorbell. */
            if (!c->failed && !c->eof) repost_slots[(*repost_count)++] = slot;
            return;
        case IBV_WC_RDMA_WRITE: {
            if (wc->wr_id <= RDMA_DATA_WR_BASE) goto invalid;
            uint64_t count64 = wc->wr_id - RDMA_DATA_WR_BASE;
            if (count64 > c->data_outstanding || count64 > c->sq_used) goto invalid;
            unsigned int count = (unsigned int)count64;
            c->data_outstanding -= count;
            c->sq_used -= count;
            rdma_apply_peer(c);
            return;
        }
        case IBV_WC_SEND: {
            if (wc->wr_id < RDMA_SEND_WR_BASE || wc->wr_id >= RDMA_SEND_WR_BASE + c->wr_limit) goto invalid;
            slot = (unsigned int)(wc->wr_id - RDMA_SEND_WR_BASE);
            uint32_t dc = c->send_data_credits[slot];
            if (dc > c->data_outstanding || 1u + dc > c->sq_used || c->send_free_top >= c->wr_limit) goto invalid;
            c->send_data_credits[slot] = 0;
            c->data_outstanding -= dc;
            c->sq_used -= 1u + dc;
            c->send_free[c->send_free_top++] = (uint16_t)slot;
            if (dc > 0) rdma_apply_peer(c);
            return;
        }
        default: break;
    }
invalid:
    rdma_fail(c, EPROTO);
}

static int rdma_poll_cq(RdmaFd *c) {
    struct ibv_wc wc[32];
    unsigned int repost_slots[32];
    struct ibv_recv_wr rwr[32], *bad;
    struct ibv_sge rsge[32];
    int n, total = 0;
    if (!c->cq) return 0;
    do {
        n = ibv_poll_cq(c->cq, 32, wc);
        if (n < 0) {
            rdma_fail(c, EIO);
            return total;
        }
        total += n;
        int repost_count = 0;
        for (int i = 0; i < n; i++) rdma_completion(c, &wc[i], repost_slots, &repost_count);
        if (repost_count > 0 && !c->failed && !c->eof) {
            for (int i = 0; i < repost_count; i++) {
                unsigned int slot = repost_slots[i];
                rsge[i].addr = (uint64_t)(uintptr_t)(c->cmd_buf + (size_t)slot * RDMA_CMD_SIZE);
                rsge[i].length = RDMA_CMD_SIZE;
                rsge[i].lkey = c->cmd_mr->lkey;
                rwr[i].wr_id = slot + 1;
                rwr[i].sg_list = &rsge[i];
                rwr[i].num_sge = 1;
                rwr[i].next = (i + 1 < repost_count) ? &rwr[i + 1] : NULL;
            }
            if (rdma_verbs(c, ibv_post_recv(c->id->qp, &rwr[0], &bad)) < 0) return total;
        }
    } while (n == 32);
    return total;
}

static void rdma_drain_cq(RdmaFd *c, int saw_cq, int rearm) {
    struct ibv_cq *cq;
    void *context;
    int ret;
    if (!c->cq) return;
    if (saw_cq) {
        /* Drain comp->fd to EAGAIN so EPOLLET never misses a future notification edge. */
        for (;;) {
            ret = ibv_get_cq_event(c->comp, &cq, &context);
            if (ret < 0) {
                if (errno == EINTR) continue;
                if (errno != EAGAIN) {
                    rdma_fail(c, errno);
                    epoll_ctl(c->fd, EPOLL_CTL_DEL, c->comp->fd, NULL);
                }
                break;
            }
            if (cq != c->cq) {
                ibv_ack_cq_events(cq, 1);
                rdma_fail(c, EPROTO);
                break;
            }
            c->cq_armed = 0;
            c->cq_events_to_ack++;
        }
        if (c->cq_events_to_ack >= RDMA_CQ_ACK_BATCH) {
            ibv_ack_cq_events(c->cq, c->cq_events_to_ack);
            c->cq_events_to_ack = 0;
        }
    }
    if (rearm && !c->cq_armed && !c->failed && !c->eof) {
        if (rdma_verbs(c, ibv_req_notify_cq(c->cq, 0)) == 0) c->cq_armed = 1;
    }
    rdma_poll_cq(c);
    rdma_apply_peer(c);
    rdma_flush_controls(c);
}

static struct rdma_conn_param rdma_parameters(void) {
    struct rdma_conn_param p = {0};
    p.retry_count = 7;
    p.rnr_retry_count = 7;
    return p;
}

static void rdma_cm_event(RdmaFd *c, enum rdma_cm_event_type type, int status) {
    struct rdma_conn_param param;
    int remaining;
    if (status && type != RDMA_CM_EVENT_DISCONNECTED) {
        rdma_fail(c, status < 0 ? -status : status);
        return;
    }
    if (c->failed) return;
    switch (type) {
        case RDMA_CM_EVENT_ADDR_RESOLVED:
            if (c->phase != RP_ADDR) goto invalid;
            remaining = rdma_remaining(c->handshake_deadline);
            if (remaining < 0 || rdma_resolve_route(c->id, remaining) < 0) goto fail;
            c->phase = RP_ROUTE;
            return;
        case RDMA_CM_EVENT_ROUTE_RESOLVED:
            if (c->phase != RP_ROUTE) goto invalid;
            if (rdma_remaining(c->handshake_deadline) < 0 || rdma_resources(c) < 0) goto fail;
            param = rdma_parameters();
            if (rdma_connect(c->id, &param) < 0) goto fail;
            c->started = 1;
            c->phase = RP_CONNECT;
            return;
        case RDMA_CM_EVENT_ESTABLISHED:
            if (c->phase != RP_CONNECT) goto invalid;
            c->phase = RP_ESTABLISHED;
            c->credit_pending = 1;
            rdma_flush_controls(c);
            return;
        case RDMA_CM_EVENT_DISCONNECTED:
            if (status)
                rdma_fail(c, status < 0 ? -status : status);
            else if (c->ready)
                c->eof = 1;
            else
                rdma_fail(c, ECONNRESET);
            return;
        case RDMA_CM_EVENT_TIMEWAIT_EXIT:
            if (!c->eof && !c->failed) rdma_fail(c, ECONNRESET);
            return;
        case RDMA_CM_EVENT_REJECTED: rdma_fail(c, ECONNREFUSED); return;
        case RDMA_CM_EVENT_UNREACHABLE: rdma_fail(c, EHOSTUNREACH); return;
        case RDMA_CM_EVENT_ADDR_ERROR:
        case RDMA_CM_EVENT_ROUTE_ERROR:
        case RDMA_CM_EVENT_CONNECT_ERROR: rdma_fail(c, ENETUNREACH); return;
        case RDMA_CM_EVENT_DEVICE_REMOVAL: rdma_fail(c, ENODEV); return;
        case RDMA_CM_EVENT_ADDR_CHANGE: rdma_fail(c, ENETRESET); return;
        default: break;
    }
invalid:
    rdma_fail(c, EPROTO);
    return;
fail:
    rdma_fail(c, errno);
}

static void rdma_drain_cm(RdmaFd *c) {
    struct rdma_cm_event *event;
    enum rdma_cm_event_type type;
    struct rdma_cm_id *id;
    int status;
    for (;;) {
        if (rdma_get_cm_event(c->cm, &event) < 0) {
            if (errno == EINTR) continue;
            if (errno != EAGAIN) {
                rdma_fail(c, errno);
                epoll_ctl(c->fd, EPOLL_CTL_DEL, c->cm->fd, NULL);
            }
            return;
        }
        type = event->event;
        status = event->status;
        id = event->id;
        /* ACK before CM operations that could otherwise wait on this event. */
        if (rdma_ack_cm_event(event) < 0) {
            rdma_fail(c, errno);
            continue;
        }
        if (id != c->id)
            rdma_fail(c, EPROTO);
        else
            rdma_cm_event(c, type, status);
    }
}

static void rdma_check_handshake(RdmaFd *c) {
    if (!c->ready && !c->failed && c->handshake_deadline >= 0 && rdma_remaining(c->handshake_deadline) < 0)
        rdma_fail(c, errno);
}

/* Inner fds are registered EPOLLET, so a single epoll_wait drains c->fd's ready list. */
static int rdma_process_ex(RdmaFd *c, int wait_ms, int rearm) {
    struct epoll_event events[4];
    int n = epoll_wait(c->fd, events, 4, wait_ms);
    int timer = 0, saw_cm = 0, saw_cq = 0;
    if (n < 0) {
        if (errno == EINTR) return 0;
        rdma_fail(c, errno);
        return -1;
    }
    for (int i = 0; i < n; i++) {
        unsigned int tag = events[i].data.u32;
        int source = -1;
        if (tag == RE_CM) {
            source = c->cm->fd;
            saw_cm = 1;
        } else if (tag == RE_CQ && c->comp) {
            source = c->comp->fd;
            saw_cq = 1;
        } else if (tag == RE_KICK) {
            source = c->kick_fd;
        } else if (tag == RE_TIMER) {
            source = c->timer_fd;
        }
        if (source < 0) {
            rdma_fail(c, EPROTO);
            continue;
        }
        if (events[i].events & (EPOLLERR | EPOLLHUP)) {
            rdma_fail(c, EIO);
            /* A permanent HUP cannot drain to EAGAIN; remove it to avoid spinning. */
            epoll_ctl(c->fd, EPOLL_CTL_DEL, source, NULL);
        }
        if (tag == RE_KICK) {
            c->kicked = 0;
            if (rdma_counter_drain(c->kick_fd) < 0) rdma_fail(c, errno);
        } else if (tag == RE_TIMER) {
            timer = 1;
            if (rdma_counter_drain(c->timer_fd) < 0) rdma_fail(c, errno);
        }
    }
    if (!c->ready) rdma_check_handshake(c);
    if (saw_cm || !c->ready) rdma_drain_cm(c);
    rdma_drain_cq(c, saw_cq, rearm);
    if (timer && !c->ready) rdma_fail(c, ETIMEDOUT);
    if (!c->ready) rdma_check_handshake(c);
    return 1;
}

static int rdma_process(RdmaFd *c, int wait_ms) {
    return rdma_process_ex(c, wait_ms, 1);
}

/* CM id destruction waits for retrieved events to be ACKed. */
static void rdma_discard_cm(RdmaFd *c) {
    struct rdma_cm_event *event;
    /* Failed flag setup can leave an idle channel blocking; do not wait on it. */
    if (!c->cm || !c->id) return;
    for (;;) {
        if (rdma_get_cm_event(c->cm, &event) < 0) {
            if (errno == EINTR) continue;
            break;
        }
        struct rdma_cm_id *id = event->id;
        enum rdma_cm_event_type type = event->event;
        rdma_ack_cm_event(event);
        if (c->listener && id != c->id && type == RDMA_CM_EVENT_CONNECT_REQUEST) {
            rdma_reject(id, NULL, 0);
            rdma_destroy_id(id);
        }
    }
}

static void rdma_destroy(RdmaFd *c) {
    RdmaQueuedControl *cmd, *next;
    int saved = errno;
    if (!c) return;
    /* Destroy the QP before freeing MRs or buffers so DMA is quiescent. */
    if (c->id && c->id->qp) {
        struct ibv_qp_attr attr = {.qp_state = IBV_QPS_ERR};
        if (c->started) rdma_disconnect(c->id);
        ibv_modify_qp(c->id->qp, &attr, IBV_QP_STATE);
        rdma_destroy_qp(c->id);
    }
    if (c->rx_mr) ibv_dereg_mr(c->rx_mr);
    if (c->rx) munmap(c->rx, c->rx_size);
    if (c->tx_mr) ibv_dereg_mr(c->tx_mr);
    if (c->tx) munmap(c->tx, c->peer.size);
    if (c->cmd_mr) ibv_dereg_mr(c->cmd_mr);
    if (c->cmd_buf) munmap(c->cmd_buf, (size_t)c->wr_limit * 2u * RDMA_CMD_SIZE);
    free(c->send_free);
    free(c->send_data_credits);
    for (cmd = c->pending_head; cmd; cmd = next) {
        next = cmd->next;
        free(cmd);
    }
    if (c->cq) {
        struct ibv_cq *cq;
        void *context;
        /* CQ destruction waits for ACKs, including batched & flush events from QP teardown. */
        for (;;) {
            if (ibv_get_cq_event(c->comp, &cq, &context) < 0) {
                if (errno == EINTR) continue;
                break;
            }
            if (cq == c->cq)
                c->cq_events_to_ack++;
            else
                ibv_ack_cq_events(cq, 1);
        }
        if (c->cq_events_to_ack > 0) {
            ibv_ack_cq_events(c->cq, c->cq_events_to_ack);
            c->cq_events_to_ack = 0;
        }
        ibv_destroy_cq(c->cq);
    }
    if (c->comp) ibv_destroy_comp_channel(c->comp);
    if (c->pd) ibv_dealloc_pd(c->pd);
    rdma_discard_cm(c);
    if (c->id) rdma_destroy_id(c->id);
    if (c->cm) rdma_destroy_event_channel(c->cm);
    if (c->kick_fd >= 0) close(c->kick_fd);
    if (c->timer_fd >= 0) close(c->timer_fd);
    if (c->fd >= 0) close(c->fd);
    free(c);
    errno = saved;
}

static RdmaFd *rdma_new(int listener) {
    RdmaRegistry *r = atomic_load_explicit(&rdma_registry, memory_order_acquire);
    RdmaFd *c;
    if (!r) {
        errno = EINVAL;
        return NULL;
    }
    c = calloc(1, sizeof(*c));
    if (!c) return NULL;
    c->fd = c->kick_fd = c->timer_fd = -1;
    c->handshake_deadline = -1;
    c->listener = listener;
    c->nonblocking = listener;
    c->timeout_ms = RDMA_HANDSHAKE_MS;
    c->fd = epoll_create1(EPOLL_CLOEXEC);
    if (c->fd < 0) goto fail;
    if (c->fd >= r->limit) {
        errno = EMFILE;
        goto fail;
    }
    c->cm = rdma_create_event_channel();
    if (!c->cm || rdma_fd_flags(c->cm->fd) < 0) goto fail;
    c->kick_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (c->kick_fd < 0 || rdma_add_internal(c, c->cm->fd, RE_CM) < 0 || rdma_add_internal(c, c->kick_fd, RE_KICK) < 0)
        goto fail;
    return c;
fail:
    rdma_destroy(c);
    return NULL;
}

static int rdma_handshake_timer(RdmaFd *c, int64_t deadline) {
    struct itimerspec timer = {0};
    c->handshake_deadline = deadline;
    c->timer_fd = timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC | TFD_NONBLOCK);
    if (c->timer_fd < 0 || rdma_add_internal(c, c->timer_fd, RE_TIMER) < 0) return -1;
    timer.it_value.tv_sec = (time_t)(deadline / 1000);
    timer.it_value.tv_nsec = (long)(deadline % 1000) * 1000000;
    return timerfd_settime(c->timer_fd, TFD_TIMER_ABSTIME, &timer, NULL);
}

static int rdma_addresses(const char *host, int port, int passive, struct addrinfo **addresses) {
    struct addrinfo hints = {0};
    char service[6];
    int ret;
    if (port < 0 || port > UINT16_MAX || (!passive && (!host || !*host))) {
        errno = EINVAL;
        return -1;
    }
    if (passive && (!host || !*host || !strcmp(host, "*"))) host = NULL;
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = passive ? AI_PASSIVE : 0;
    snprintf(service, sizeof(service), "%d", port);
    ret = getaddrinfo(host, service, &hints, addresses);
    if (ret) {
        if (ret != EAI_SYSTEM) errno = ret == EAI_MEMORY ? ENOMEM : EADDRNOTAVAIL;
        return -1;
    }
    return 0;
}

int rdma_listen(const char *ip, int port) {
    struct addrinfo *addresses, *a;
    RdmaFd *c;
    int fd = -1, error = EADDRNOTAVAIL;
    if (rdma_addresses(ip, port, 1, &addresses) < 0) return -1;
    for (a = addresses; a; a = a->ai_next) {
        if (a->ai_family != AF_INET && a->ai_family != AF_INET6) continue;
        c = rdma_new(1);
        if (!c) {
            error = errno;
            break;
        }
        if (rdma_create_id(c->cm, &c->id, c, RDMA_PS_TCP) == 0 && rdma_bind_addr(c->id, a->ai_addr) == 0 &&
            rdma_cm_listen(c->id, 128) == 0) {
            fd = rdma_publish(c);
            if (fd >= 0) break;
        }
        error = errno;
        rdma_destroy(c);
    }
    freeaddrinfo(addresses);
    if (fd < 0) errno = error;
    return fd;
}

static int rdma_listener_readable(RdmaFd *c) {
    struct pollfd pfd = {.fd = c->cm->fd, .events = POLLIN};
    int n;
    do n = poll(&pfd, 1, 0);
    while (n < 0 && errno == EINTR);
    if (n < 0)
        rdma_fail(c, errno);
    else if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL))
        rdma_fail(c, EIO);
    return n > 0 && (pfd.revents & POLLIN);
}

/* Clear stale inner readiness at EAGAIN so the next request gets an outer edge. */
static int rdma_listener_idle(RdmaFd *c) {
    struct epoll_event events[2];
    for (;;) {
        int n = epoll_wait(c->fd, events, 2, 0);
        int readable;
        if (n < 0) {
            if (errno == EINTR) continue;
            rdma_fail(c, errno);
            errno = c->failed;
            return -1;
        }
        for (int i = 0; i < n; i++) {
            unsigned int tag = events[i].data.u32;
            if (tag == RE_KICK) {
                c->kicked = 0;
                if (rdma_counter_drain(c->kick_fd) < 0) rdma_fail(c, errno);
            } else if (tag != RE_CM) {
                rdma_fail(c, EPROTO);
            }
            if (events[i].events & (EPOLLERR | EPOLLHUP)) rdma_fail(c, EIO);
        }
        readable = rdma_listener_readable(c);
        if (c->failed) {
            epoll_ctl(c->fd, EPOLL_CTL_DEL, c->cm->fd, NULL);
            errno = c->failed;
            return -1;
        }
        if (readable) return 1;
        if (!n) return 0;
    }
}

/* Reinsert CM interest so queued requests get an edge if an error stops accept. */
static void rdma_listener_reschedule(RdmaFd *c) {
    struct epoll_event events[2];
    int saved = errno;
    if (epoll_ctl(c->fd, EPOLL_CTL_DEL, c->cm->fd, NULL) < 0 && errno != ENOENT) {
        rdma_fail(c, errno);
        rdma_kick(c);
        errno = saved;
        return;
    }
    for (;;) {
        int n = epoll_wait(c->fd, events, 2, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            rdma_fail(c, errno);
            break;
        }
        if (!n) break;
        c->kicked = 0;
        if (rdma_counter_drain(c->kick_fd) < 0) rdma_fail(c, errno);
    }
    if (!c->failed && rdma_add_internal(c, c->cm->fd, RE_CM) < 0) rdma_fail(c, errno);
    if (c->failed) rdma_kick(c);
    errno = saved;
}

int rdma_accept_fd(int listener) {
    RdmaFd *l = rdma_require(listener), *c;
    struct rdma_cm_event *event;
    struct rdma_cm_id *id;
    enum rdma_cm_event_type type;
    struct rdma_conn_param param;
    int status, fd, error;
    int64_t deadline;
    if (!l) return -1;
    if (!l->listener) {
        errno = EINVAL;
        return -1;
    }
    if (l->failed) {
        errno = l->failed;
        return -1;
    }
    for (;;) {
        if (rdma_get_cm_event(l->cm, &event) < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN) {
                int idle = rdma_listener_idle(l);
                if (idle > 0) continue;
                if (!idle) errno = EAGAIN;
            } else {
                rdma_fail(l, errno);
                epoll_ctl(l->fd, EPOLL_CTL_DEL, l->cm->fd, NULL);
            }
            if (l->failed) {
                rdma_kick(l);
                errno = l->failed;
            }
            return -1;
        }
        id = event->id;
        type = event->event;
        status = event->status;
        /* ACK before migration: migrate_id waits for this event and would deadlock. */
        if (rdma_ack_cm_event(event) < 0) {
            error = errno;
            rdma_fail(l, error);
            if (type == RDMA_CM_EVENT_CONNECT_REQUEST && id != l->id) {
                rdma_reject(id, NULL, 0);
                rdma_destroy_id(id);
            }
            rdma_kick(l);
            errno = error;
            return -1;
        }
        if (type != RDMA_CM_EVENT_CONNECT_REQUEST) {
            if (id == l->id && (status || type == RDMA_CM_EVENT_DEVICE_REMOVAL || type == RDMA_CM_EVENT_ADDR_CHANGE)) {
                rdma_fail(l, status ? (status < 0 ? -status : status) : ENODEV);
                rdma_kick(l);
                errno = l->failed;
                return -1;
            }
            continue;
        }
        if (id == l->id) {
            rdma_fail(l, EPROTO);
            rdma_kick(l);
            errno = EPROTO;
            return -1;
        }
        if (status) {
            rdma_reject(id, NULL, 0);
            rdma_destroy_id(id);
            continue;
        }
        if (rdma_deadline(RDMA_HANDSHAKE_MS, &deadline) < 0) {
            error = errno;
            rdma_reject(id, NULL, 0);
            rdma_destroy_id(id);
            rdma_listener_reschedule(l);
            errno = error;
            return -1;
        }
        c = rdma_new(0);
        if (!c) {
            error = errno;
            rdma_reject(id, NULL, 0);
            rdma_destroy_id(id);
            rdma_listener_reschedule(l);
            errno = error;
            return -1;
        }
        c->id = id;
        id->context = c;
        if (rdma_migrate_id(id, c->cm) < 0 || rdma_handshake_timer(c, deadline) < 0 || rdma_resources(c) < 0 ||
            rdma_remaining(deadline) < 0)
            goto reject;
        param = rdma_parameters();
        if (rdma_accept(id, &param) < 0) goto reject;
        c->started = 1;
        c->phase = RP_CONNECT;
        fd = rdma_publish(c);
        if (fd < 0) goto reject;
        return fd;
    reject:
        error = c->failed ? c->failed : errno;
        if (!c->started) rdma_reject(id, NULL, 0);
        rdma_destroy(c);
        rdma_listener_reschedule(l);
        errno = error;
        return -1;
    }
}

static int rdma_wait_until(RdmaFd *c, int64_t deadline) {
    int remaining = rdma_remaining(deadline);
    if (remaining < 0) return -1;
    return rdma_process(c, deadline < 0 ? -1 : remaining) < 0 ? -1 : 0;
}

int rdma_connect_fd(const char *host, int port, int timeout_ms) {
    struct addrinfo *addresses, *a;
    RdmaFd *c;
    int64_t deadline;
    int fd = -1, error = EHOSTUNREACH, remaining;
    if (rdma_deadline(timeout_ms, &deadline) < 0 || rdma_addresses(host, port, 0, &addresses) < 0) return -1;
    for (a = addresses; a; a = a->ai_next) {
        if (a->ai_family != AF_INET && a->ai_family != AF_INET6) continue;
        remaining = rdma_remaining(deadline);
        if (remaining < 0) {
            error = errno;
            break;
        }
        c = rdma_new(0);
        if (!c) {
            error = errno;
            break;
        }
        c->timeout_ms = timeout_ms;
        c->handshake_deadline = deadline;
        if (rdma_create_id(c->cm, &c->id, c, RDMA_PS_TCP) < 0) goto failed;
        c->phase = RP_ADDR;
        remaining = rdma_remaining(deadline);
        if (remaining < 0 || rdma_resolve_addr(c->id, NULL, a->ai_addr, remaining) < 0) goto failed;
        for (;;) {
            if (rdma_remaining(deadline) < 0) goto failed;
            rdma_process(c, 0);
            if (c->failed || c->eof) {
                errno = c->failed ? c->failed : ECONNRESET;
                goto failed;
            }
            if (c->ready) {
                if (rdma_remaining(deadline) < 0) goto failed;
                fd = rdma_publish(c);
                if (fd < 0) goto failed;
                freeaddrinfo(addresses);
                return fd;
            }
            if (rdma_wait_until(c, deadline) < 0) goto failed;
        }
    failed:
        error = c->failed ? c->failed : errno;
        rdma_destroy(c);
        if (error == ETIMEDOUT) break;
    }
    freeaddrinfo(addresses);
    errno = error;
    return -1;
}

ssize_t rdma_read_fd(int fd, void *buf, size_t size) {
    RdmaFd *c = rdma_require(fd);
    int64_t deadline = -1;
    int have_deadline = 0;
    size_t n;
    if (!c) return -1;
    if (c->listener || (!buf && size)) {
        errno = EINVAL;
        return -1;
    }
    if (!size) return 0;
    /* Zero-syscall fast path for established nonblocking connections. */
    if (c->nonblocking && c->ready && !c->failed && !c->eof) {
        n = c->rx_received - c->rx_consumed;
        if (!n) {
            if (c->rx_drained) {
                /* CQ was already drained to empty in this event cycle; avoid a redundant poll/lock. */
                c->rx_drained = 0;
                errno = EAGAIN;
                return -1;
            }
            int was_writable = rdma_writable(c);
            rdma_poll_cq(c);
            rdma_apply_peer(c);
            rdma_flush_controls(c);
            if (!was_writable && rdma_writable(c) && (c->desired & RDMA_WRITABLE)) rdma_kick(c);
            n = c->rx_received - c->rx_consumed;
            c->rx_drained = n > 0;
        }
        if (n) {
            if (n >= size) {
                n = size;
                c->rx_drained = 0;
            }
            memcpy(buf, c->rx + c->rx_consumed, n);
            c->rx_consumed += (uint32_t)n;
            if (c->rx_consumed == c->rx_size && !c->failed && !c->eof) {
                c->rx_drained = 0;
                c->credit_pending = 1;
                rdma_flush_controls(c);
            }
            /* Only kick when unread bytes remain so partial handlers do not lose READ edges. */
            if (c->rx_received > c->rx_consumed && (c->desired & RDMA_READABLE)) rdma_kick(c);
            return (ssize_t)n;
        }
        c->rx_drained = 0;
        if (c->eof) return 0;
        if (c->failed) {
            errno = c->failed;
            return -1;
        }
        errno = EAGAIN;
        return -1;
    }
    for (;;) {
        rdma_process(c, 0);
        n = c->rx_received - c->rx_consumed;
        if (n && (c->ready || c->failed || c->eof)) {
            if (n > size) n = size;
            memcpy(buf, c->rx + c->rx_consumed, n);
            c->rx_consumed += (uint32_t)n;
            if (c->rx_consumed == c->rx_size && !c->failed && !c->eof) {
                c->credit_pending = 1;
                rdma_flush_controls(c);
            }
            if (c->rx_received > c->rx_consumed) rdma_kick(c);
            return (ssize_t)n;
        }
        if (c->eof) return 0;
        if (c->failed) {
            errno = c->failed;
            return -1;
        }
        if (c->nonblocking) {
            errno = EAGAIN;
            return -1;
        }
        if (!have_deadline) {
            if (rdma_deadline(c->timeout_ms, &deadline) < 0) return -1;
            have_deadline = 1;
        }
        if (rdma_wait_until(c, deadline) < 0) {
            int error = errno;
            rdma_kick(c);
            errno = error;
            return -1;
        }
    }
}

ssize_t rdma_write_fd(int fd, const void *buf, size_t size) {
    RdmaFd *c = rdma_require(fd);
    struct ibv_sge sge;
    struct ibv_send_wr wr = {0}, *bad;
    int64_t deadline = -1;
    int have_deadline = 0;
    uint32_t n;
    int signal;
    if (!c) return -1;
    if (c->listener || (!buf && size)) {
        errno = EINVAL;
        return -1;
    }
    if (!size) return 0;
    if (c->nonblocking && c->ready && !c->failed && !c->eof) {
        if (!rdma_writable(c)) {
            rdma_poll_cq(c);
            rdma_apply_peer(c);
            rdma_flush_controls(c);
            if (c->rx_received > c->rx_consumed && (c->desired & RDMA_READABLE)) rdma_kick(c);
            if (c->failed || c->eof) {
                rdma_kick(c);
                errno = c->eof ? EPIPE : c->failed;
                return -1;
            }
            if (!rdma_writable(c)) {
                errno = EAGAIN;
                return -1;
            }
        }
    } else {
        for (;;) {
            rdma_process(c, 0);
            if (c->failed || c->eof) {
                rdma_kick(c);
                errno = c->eof ? EPIPE : c->failed;
                return -1;
            }
            if (rdma_writable(c)) break;
            if (c->nonblocking) {
                errno = EAGAIN;
                return -1;
            }
            if (!have_deadline) {
                if (rdma_deadline(c->timeout_ms, &deadline) < 0) return -1;
                have_deadline = 1;
            }
            if (rdma_wait_until(c, deadline) < 0) {
                int error = errno;
                rdma_kick(c);
                errno = error;
                return -1;
            }
        }
    }
    n = c->peer.size - c->tx_offset;
    if (c->max_msg_sz && n > c->max_msg_sz) n = c->max_msg_sz;
    if (size < n) n = (uint32_t)size;
    memset(&sge, 0, sizeof(sge));
    if (n <= c->max_inline_data) {
        sge.addr = (uint64_t)(uintptr_t)buf;
        sge.length = n;
        sge.lkey = 0;
        wr.send_flags = IBV_SEND_INLINE;
    } else {
        /* Reuse TX only after all WRITE completions, even if peer credit arrives first. */
        memcpy(c->tx + c->tx_offset, buf, n);
        sge.addr = (uint64_t)(uintptr_t)(c->tx + c->tx_offset);
        sge.length = n;
        sge.lkey = c->tx_mr->lkey;
        wr.send_flags = 0;
    }
    signal = (c->unsignaled_data + 1u >= c->signal_batch) || (c->tx_offset + n == c->peer.size) ||
             (c->sq_used + 1u >= c->wr_limit - RDMA_CONTROL_RESERVE - 1u);
    if (signal) {
        wr.send_flags |= IBV_SEND_SIGNALED;
        wr.wr_id = RDMA_DATA_WR_BASE + (uint64_t)(c->unsignaled_data + 1u);
    } else {
        wr.wr_id = RDMA_DATA_WR_BASE;
    }
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
    wr.imm_data = htonl(n);
    wr.wr.rdma.remote_addr = c->peer.addr + c->tx_offset;
    wr.wr.rdma.rkey = c->peer.key;
    if (rdma_verbs(c, ibv_post_send(c->id->qp, &wr, &bad)) < 0) {
        rdma_kick(c);
        errno = c->failed;
        return -1;
    }
    if (signal)
        c->unsignaled_data = 0;
    else
        c->unsignaled_data++;
    c->tx_offset += n;
    c->sq_used++;
    c->data_outstanding++;
    return (ssize_t)n;
}

int rdma_flush_fd(int fd) {
    RdmaFd *c = rdma_require(fd);
    int first_flush;
    if (!c) return -1;
    if (c->listener) {
        errno = EINVAL;
        return -1;
    }
    first_flush = !c->flushing;
    c->flushing = 1;
    /* Once flushing is set, rdma_writable() is false so at most one fence is needed. */
    if (first_flush && c->unsignaled_data > 0 && !c->failed && !c->eof && c->phase == RP_ESTABLISHED) {
        unsigned char wire[RDMA_CMD_SIZE] = {0};
        rdma_put16(wire, RC_KEEPALIVE);
        if (c->sq_used < c->wr_limit && c->send_free_top > 0)
            rdma_post_control_wire(c, wire);
        else
            rdma_queue_control(c, wire);
    }
    rdma_process(c, 0);
    if (c->failed || c->eof) {
        errno = c->eof ? EPIPE : c->failed;
        return -1;
    }
    if (!c->data_outstanding) rdma_kick(c);
    return c->data_outstanding ? 0 : 1;
}

void rdma_close_fd(int fd) {
    RdmaRegistry *r = atomic_load_explicit(&rdma_registry, memory_order_acquire);
    RdmaFd *c;
    if (!r || fd < 0 || fd >= r->limit) return;
    c = atomic_exchange_explicit(&r->slots[fd], NULL, memory_order_acq_rel);
    rdma_destroy(c);
}

void rdma_nonblocking(int fd) {
    RdmaFd *c = rdma_require(fd);
    if (c) c->nonblocking = 1;
}

void rdma_timeout(int fd, int ms) {
    RdmaFd *c = rdma_require(fd);
    if (c) c->timeout_ms = ms;
}

int rdma_watch(int fd, int mask) {
    RdmaFd *c = rdma_require(fd);
    uint64_t one = 1;
    ssize_t n;
    if (!c) return -1;
    if (mask & ~(RDMA_READABLE | RDMA_WRITABLE)) {
        errno = EINVAL;
        return -1;
    }
    c->desired = mask;
    if (c->listener && (mask & RDMA_READABLE) && rdma_listener_readable(c)) {
        if (!c->kicked) {
            do n = write(c->kick_fd, &one, sizeof(one));
            while (n < 0 && errno == EINTR);
            if (n == (ssize_t)sizeof(one))
                c->kicked = 1;
            else if (!(n < 0 && errno == EAGAIN))
                rdma_fail(c, errno);
        }
    }
    /* Re-kick even if the bit was already set so resumed reads or yielded
     * obuf flushes get a wakeup when busy-poll is inactive. */
    if (mask) rdma_kick(c);
    /* Retain CM/CQ/timer monitoring at business mask zero so controls progress. */
    return RDMA_READABLE;
}

int rdma_watch_el(int fd, int mask, const void *el) {
    RdmaFd *c = rdma_require(fd);
    if (!c) return -1;
    if (rdma_watch(fd, mask) < 0) return -1;
    return c->registered_el == el ? 1 : 0;
}

void rdma_mark_el(int fd, const void *el) {
    RdmaFd *c = rdma_lookup(fd);
    if (c) c->registered_el = el;
}

int rdma_events_ex(int fd, int rearm) {
    RdmaFd *c = rdma_require(fd);
    if (!c) return -1;
    if (c->listener) {
        int pending = rdma_listener_idle(c);
        if (c->failed) return c->desired;
        if (pending > 0) return c->desired & RDMA_READABLE;
        return 0;
    }
    if (!c->ready) rearm = 1;
    rdma_process_ex(c, 0, rearm);
    if (!rearm) c->polled_fast = 1;
    int flags = rdma_business(c);
    c->rx_drained = (flags & RDMA_READABLE) && c->rx_received > c->rx_consumed;
    return flags;
}

int rdma_events(int fd) {
    return rdma_events_ex(fd, 1);
}

int rdma_poll_ready(int fd) {
    RdmaFd *c = rdma_lookup(fd);
    if (!c || c->listener || !c->ready) return 0;
    c->polled_fast = 1;
    if (rdma_poll_cq(c) > 0) {
        rdma_apply_peer(c);
        rdma_flush_controls(c);
    }
    int flags = rdma_business(c);
    c->rx_drained = (flags & RDMA_READABLE) && c->rx_received > c->rx_consumed;
    return flags;
}

int rdma_arm_before_sleep(int fd) {
    RdmaFd *c = rdma_lookup(fd);
    if (!c || c->listener || !c->polled_fast) return 0;
    c->polled_fast = 0;
    rdma_process_ex(c, 0, 1);
    int flags = rdma_business(c);
    c->rx_drained = (flags & RDMA_READABLE) && c->rx_received > c->rx_consumed;
    return flags;
}

int rdma_sockname(int fd, struct sockaddr *addr, socklen_t *len, int peer) {
    RdmaFd *c = rdma_require(fd);
    struct sockaddr *source;
    socklen_t size;
    if (!c) return -1;
    if (!addr || !len) {
        errno = EINVAL;
        return -1;
    }
    if (peer && c->listener) {
        errno = ENOTCONN;
        return -1;
    }
    source = peer ? rdma_get_peer_addr(c->id) : rdma_get_local_addr(c->id);
    if (!source) {
        errno = ENOTCONN;
        return -1;
    }
    if (source->sa_family == AF_INET)
        size = sizeof(struct sockaddr_in);
    else if (source->sa_family == AF_INET6)
        size = sizeof(struct sockaddr_in6);
    else {
        errno = EAFNOSUPPORT;
        return -1;
    }
    memcpy(addr, source, *len < size ? *len : size);
    *len = size;
    return 0;
}

#endif
