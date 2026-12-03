#include "test_common.h"
#include <pthread.h>
#include <sys/time.h>

/*
 * Pub/Sub integration tests.
 *
 * Because SUBSCRIBE blocks waiting for pushed messages, these tests use a
 * background pthread for the subscriber side while the main thread publishes.
 * A mutex + condvar pair synchronises the two phases:
 *   1. sub_done: subscriber confirmed the subscription is active
 *   2. msg_done: subscriber has received and stored the pushed message
 */

typedef struct {
    const char *host;
    int port;
    const char *channel;
    char received[256]; /* payload of the pushed message */
    int sub_done;       /* 1 once subscription is confirmed */
    int msg_done;       /* 1 once message payload is stored */
    pthread_mutex_t mu;
    pthread_cond_t cv;
} SubState;

typedef struct {
    const char *host;
    int port;
    const char *channel_a;
    const char *channel_b;
    char received_a[256];
    char received_b[256];
    int sub_count; /* incremented to 2 once both subs confirmed */
    int msg_count; /* incremented to 2 once both messages received */
    pthread_mutex_t mu;
    pthread_cond_t cv;
} SubStateMulti;

typedef struct {
    const char *host;
    int port;
    const char *pattern;
    char recv_type[64];     /* "pmessage" */
    char recv_pattern[128]; /* matched pattern */
    char recv_channel[128]; /* actual channel name */
    char recv_payload[256]; /* message payload */
    int sub_done;           /* 1 once psubscribe confirmed */
    int msg_done;           /* 1 once pmessage received */
    pthread_mutex_t mu;
    pthread_cond_t cv;
} PSubState;

typedef struct {
    const char *host;
    int port;
    const char *channel;
    char recv_type[64];     /* "smessage" */
    char recv_channel[128]; /* 频道名 */
    char recv_payload[256]; /* 消息内容 */
    int sub_done;
    int msg_done;
    pthread_mutex_t mu;
    pthread_cond_t cv;
} SSubState;

/* Read a full subscribe/unsubscribe *3 array from fd.
 * Populates type, channel, and count (as ":N" string). */
static void read_sub_reply(int fd, char *type, int typesz, char *chan, int chansz, char *count, int countsz) {
    char hdr[64];
    read_line(fd, hdr, sizeof(hdr)); /* *3 */
    resp_next_str(fd, type, typesz);
    resp_next_str(fd, chan, chansz);
    resp_next_str(fd, count, countsz);
}

/* Subscriber thread: subscribes to a channel, waits for the first pushed
 * message, stores the payload, then exits. */
static void *subscriber_fn(void *arg) {
    SubState *s = (SubState *)arg;

    int fd = proxy_connect(s->host, s->port);
    if (fd < 0) {
        snprintf(s->received, sizeof(s->received), "(connect-error)");
        pthread_mutex_lock(&s->mu);
        s->sub_done = s->msg_done = 1;
        pthread_cond_signal(&s->cv);
        pthread_mutex_unlock(&s->mu);
        return NULL;
    }

    /* Send SUBSCRIBE <channel> */
    {
        const char *args[] = {"SUBSCRIBE", s->channel};
        int arglens[] = {9, (int)strlen(s->channel)};
        resp_send_raw(fd, 2, args, arglens);
    }

    /* Read subscribe confirmation: *3  subscribe  <channel>  :1 */
    char type[64], chan[128], count[32];
    read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));

    /* Signal: subscription is active */
    pthread_mutex_lock(&s->mu);
    s->sub_done = 1;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);

    /* Read pushed message: *3  message  <channel>  <payload> */
    char hdr[64];
    read_line(fd, hdr, sizeof(hdr));                     /* *3 */
    resp_next_str(fd, type, sizeof(type));               /* "message" */
    resp_next_str(fd, chan, sizeof(chan));               /* channel name */
    resp_next_str(fd, s->received, sizeof(s->received)); /* payload */

    close(fd);

    pthread_mutex_lock(&s->mu);
    s->msg_done = 1;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);
    return NULL;
}

static void *subscriber_multi_fn(void *arg) {
    SubStateMulti *s = (SubStateMulti *)arg;
    int fd = proxy_connect(s->host, s->port);
    if (fd < 0) {
        pthread_mutex_lock(&s->mu);
        s->sub_count = 2;
        s->msg_count = 2;
        pthread_cond_broadcast(&s->cv);
        pthread_mutex_unlock(&s->mu);
        return NULL;
    }

    char type[64], chan[128], count[32];

    /* Subscribe to channel_a */
    {
        const char *a[] = {"SUBSCRIBE", s->channel_a};
        int al[] = {9, (int)strlen(s->channel_a)};
        resp_send_raw(fd, 2, a, al);
    }
    read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
    pthread_mutex_lock(&s->mu);
    s->sub_count++;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);

    /* Subscribe to channel_b */
    {
        const char *b[] = {"SUBSCRIBE", s->channel_b};
        int bl[] = {9, (int)strlen(s->channel_b)};
        resp_send_raw(fd, 2, b, bl);
    }
    read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
    pthread_mutex_lock(&s->mu);
    s->sub_count++;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);

    /* Receive 2 pushed messages; dispatch by channel name */
    for (int i = 0; i < 2; i++) {
        char hdr[64], mtype[64], mchan[128], payload[256];
        read_line(fd, hdr, sizeof(hdr));
        resp_next_str(fd, mtype, sizeof(mtype));
        resp_next_str(fd, mchan, sizeof(mchan));
        resp_next_str(fd, payload, sizeof(payload));
        pthread_mutex_lock(&s->mu);
        if (strcmp(mchan, s->channel_a) == 0)
            strncpy(s->received_a, payload, sizeof(s->received_a) - 1);
        else
            strncpy(s->received_b, payload, sizeof(s->received_b) - 1);
        s->msg_count++;
        pthread_cond_signal(&s->cv);
        pthread_mutex_unlock(&s->mu);
    }

    close(fd);
    return NULL;
}

/* Pattern subscriber thread: PSUBSCRIBEs a pattern, waits for the first pushed
 * pmessage (*4 array), stores type/pattern/channel/payload, then exits. */
static void *psubscriber_fn(void *arg) {
    PSubState *s = (PSubState *)arg;
    int fd = proxy_connect(s->host, s->port);
    if (fd < 0) {
        pthread_mutex_lock(&s->mu);
        s->sub_done = s->msg_done = 1;
        pthread_cond_signal(&s->cv);
        pthread_mutex_unlock(&s->mu);
        return NULL;
    }

    /* Send PSUBSCRIBE <pattern> */
    {
        const char *args[] = {"PSUBSCRIBE", s->pattern};
        int arglens[] = {10, (int)strlen(s->pattern)};
        resp_send_raw(fd, 2, args, arglens);
    }

    /* Read psubscribe confirmation: *3  psubscribe  <pattern>  :1 */
    char type[64], chan[128], count[32];
    read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));

    pthread_mutex_lock(&s->mu);
    s->sub_done = 1;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);

    /* Read pushed pmessage: *4  pmessage  <pattern>  <channel>  <payload> */
    char hdr[64];
    read_line(fd, hdr, sizeof(hdr));
    resp_next_str(fd, s->recv_type, sizeof(s->recv_type));
    resp_next_str(fd, s->recv_pattern, sizeof(s->recv_pattern));
    resp_next_str(fd, s->recv_channel, sizeof(s->recv_channel));
    resp_next_str(fd, s->recv_payload, sizeof(s->recv_payload));

    close(fd);

    pthread_mutex_lock(&s->mu);
    s->msg_done = 1;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);
    return NULL;
}

/* 分片订阅线程：SSUBSCRIBE 一个频道，等待 smessage (*3) 推送，存储各字段后退出。 */
static void *ssubscriber_fn(void *arg) {
    SSubState *s = (SSubState *)arg;
    int fd = proxy_connect(s->host, s->port);
    if (fd < 0) {
        pthread_mutex_lock(&s->mu);
        s->sub_done = s->msg_done = 1;
        pthread_cond_signal(&s->cv);
        pthread_mutex_unlock(&s->mu);
        return NULL;
    }

    /* 发送 SSUBSCRIBE <channel> */
    {
        const char *args[] = {"SSUBSCRIBE", s->channel};
        int arglens[] = {10, (int)strlen(s->channel)};
        resp_send_raw(fd, 2, args, arglens);
    }

    /* 读取 ssubscribe 确认帧：*3  ssubscribe  <channel>  :1 */
    char type[64], chan[128], count[32];
    read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));

    pthread_mutex_lock(&s->mu);
    s->sub_done = 1;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);

    /* 读取推送的 smessage：*3  smessage  <channel>  <payload> */
    char hdr[64];
    read_line(fd, hdr, sizeof(hdr));
    resp_next_str(fd, s->recv_type, sizeof(s->recv_type));
    resp_next_str(fd, s->recv_channel, sizeof(s->recv_channel));
    resp_next_str(fd, s->recv_payload, sizeof(s->recv_payload));

    close(fd);

    pthread_mutex_lock(&s->mu);
    s->msg_done = 1;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);
    return NULL;
}

static void run_pubsub_semantics_tests(const char *host, int port, int *pass, int *fail);

void run_pubsub_tests(const char *host, int port, int *pass, int *fail) {
    printf("\n=== Pub/Sub Commands ===\n");

    /* ══════════════════════════════════════════════════════════════════════
     * Test 1: basic SUBSCRIBE / PUBLISH — subscriber receives the message
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- SUBSCRIBE / PUBLISH ---\n");
    {
        SubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.channel = "ps:basic";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, subscriber_fn, &s);

        /* Wait until subscription is confirmed */
        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        /* Publish from a separate connection */
        int pub = proxy_connect(host, port);
        char r[64];
        if (pub >= 0) {
            proxy_cmd(pub, r, sizeof(r), 3, "PUBLISH", "ps:basic", "hello-world");
            close(pub);
        }

        /* Wait until message is received */
        pthread_mutex_lock(&s.mu);
        while (!s.msg_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);

        CHECK(strcmp(s.received, "hello-world") == 0, "SUBSCRIBE/PUBLISH: subscriber receives published message", pass,
              fail);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 2: PUBLISH with no subscribers returns integer 0
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBLISH (no subscribers) ---\n");
    {
        int fd = proxy_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        char r[64];
        proxy_cmd(fd, r, sizeof(r), 3, "PUBLISH", "ps:nobody", "msg");
        CHECK(r[0] == ':', "PUBLISH to empty channel: returns integer reply", pass, fail);
        close(fd);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 3: UNSUBSCRIBE releases connection; client returns to normal mode
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- UNSUBSCRIBE ---\n");
    {
        int fd = proxy_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }

        /* Subscribe */
        {
            const char *args[] = {"SUBSCRIBE", "ps:unsub-ch"};
            int arglens[] = {9, 11};
            resp_send_raw(fd, 2, args, arglens);
        }
        char type[64], chan[128], count[32];
        read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
        CHECK(strcmp(type, "subscribe") == 0, "SUBSCRIBE confirmation: type is 'subscribe'", pass, fail);
        CHECK(strcmp(count, ":1") == 0, "SUBSCRIBE confirmation: channel count is 1", pass, fail);

        /* Unsubscribe */
        {
            const char *args[] = {"UNSUBSCRIBE", "ps:unsub-ch"};
            int arglens[] = {11, 11};
            resp_send_raw(fd, 2, args, arglens);
        }
        char utype[64], uchan[128], ucount[32];
        read_sub_reply(fd, utype, sizeof(utype), uchan, sizeof(uchan), ucount, sizeof(ucount));
        CHECK(strcmp(utype, "unsubscribe") == 0, "UNSUBSCRIBE confirmation: type is 'unsubscribe'", pass, fail);
        CHECK(strcmp(ucount, ":0") == 0, "UNSUBSCRIBE confirmation: channel count reaches 0", pass, fail);

        /* After unsubscribe the proxy releases sub_conn; normal commands work */
        char r[64];
        proxy_cmd(fd, r, sizeof(r), 1, "PING");
        CHECK(strcmp(r, "+PONG") == 0, "After UNSUBSCRIBE: normal commands work (PING)", pass, fail);

        close(fd);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 4: multiple channels — SUBSCRIBE two, UNSUBSCRIBE one at a time
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- SUBSCRIBE multiple channels ---\n");
    {
        int fd = proxy_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }

        /* Subscribe to ch-a then ch-b */
        {
            const char *args[] = {"SUBSCRIBE", "ps:ch-a"};
            int arglens[] = {9, 7};
            resp_send_raw(fd, 2, args, arglens);
        }
        char type[64], chan[128], count[32];
        read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
        CHECK(strcmp(count, ":1") == 0, "SUBSCRIBE ch-a: count is 1", pass, fail);

        {
            const char *args[] = {"SUBSCRIBE", "ps:ch-b"};
            int arglens[] = {9, 7};
            resp_send_raw(fd, 2, args, arglens);
        }
        read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
        CHECK(strcmp(count, ":2") == 0, "SUBSCRIBE ch-b: count is 2", pass, fail);

        /* Unsubscribe ch-a (count drops to 1) */
        {
            const char *args[] = {"UNSUBSCRIBE", "ps:ch-a"};
            int arglens[] = {11, 7};
            resp_send_raw(fd, 2, args, arglens);
        }
        read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
        CHECK(strcmp(count, ":1") == 0, "UNSUBSCRIBE ch-a: count drops to 1", pass, fail);

        /* Unsubscribe ch-b (count drops to 0, sub_conn released) */
        {
            const char *args[] = {"UNSUBSCRIBE", "ps:ch-b"};
            int arglens[] = {11, 7};
            resp_send_raw(fd, 2, args, arglens);
        }
        read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
        CHECK(strcmp(count, ":0") == 0, "UNSUBSCRIBE ch-b: count drops to 0", pass, fail);

        close(fd);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 5: PUBLISH to each of two subscribed channels; verify delivery
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBLISH to multiple subscribed channels ---\n");
    {
        SubStateMulti s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.channel_a = "ps:multi-a";
        s.channel_b = "ps:multi-b";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, subscriber_multi_fn, &s);

        /* Wait until both subscriptions are active */
        pthread_mutex_lock(&s.mu);
        while (s.sub_count < 2) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        /* Publish one message to each channel from a separate connection */
        int pub = proxy_connect(host, port);
        char r[64];
        if (pub >= 0) {
            proxy_cmd(pub, r, sizeof(r), 3, "PUBLISH", "ps:multi-a", "msg-for-a");
            proxy_cmd(pub, r, sizeof(r), 3, "PUBLISH", "ps:multi-b", "msg-for-b");
            close(pub);
        }

        /* Wait until both messages are received */
        pthread_mutex_lock(&s.mu);
        while (s.msg_count < 2) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);

        CHECK(strcmp(s.received_a, "msg-for-a") == 0, "PUBLISH multi-ch: message delivered to channel A", pass, fail);
        CHECK(strcmp(s.received_b, "msg-for-b") == 0, "PUBLISH multi-ch: message delivered to channel B", pass, fail);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 6: PSUBSCRIBE / PUBLISH — pattern subscriber receives pmessage
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PSUBSCRIBE / PUBLISH ---\n");
    {
        PSubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.pattern = "ps:pat:*";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, psubscriber_fn, &s);

        /* Wait until pattern subscription is confirmed */
        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        /* Publish to a channel matching the pattern from a separate connection */
        int pub = proxy_connect(host, port);
        char r[64];
        if (pub >= 0) {
            proxy_cmd(pub, r, sizeof(r), 3, "PUBLISH", "ps:pat:hello", "hello-world");
            close(pub);
        }

        /* Wait until pmessage is received */
        pthread_mutex_lock(&s.mu);
        while (!s.msg_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);

        CHECK(strcmp(s.recv_type, "pmessage") == 0, "PSUBSCRIBE/PUBLISH: pushed type is pmessage", pass, fail);
        CHECK(strcmp(s.recv_pattern, "ps:pat:*") == 0, "PSUBSCRIBE/PUBLISH: pushed pattern matches subscription", pass,
              fail);
        CHECK(strcmp(s.recv_channel, "ps:pat:hello") == 0,
              "PSUBSCRIBE/PUBLISH: pushed channel is the actual publish target", pass, fail);
        CHECK(strcmp(s.recv_payload, "hello-world") == 0, "PSUBSCRIBE/PUBLISH: subscriber receives published message",
              pass, fail);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 7: PUNSUBSCRIBE releases connection; client returns to normal mode
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUNSUBSCRIBE ---\n");
    {
        int fd = proxy_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }

        /* Pattern subscribe */
        {
            const char *args[] = {"PSUBSCRIBE", "ps:pun:*"};
            int arglens[] = {10, 8};
            resp_send_raw(fd, 2, args, arglens);
        }
        char type[64], chan[128], count[32];
        read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
        CHECK(strcmp(type, "psubscribe") == 0, "PSUBSCRIBE confirmation: type is 'psubscribe'", pass, fail);
        CHECK(strcmp(count, ":1") == 0, "PSUBSCRIBE confirmation: pattern count is 1", pass, fail);

        /* Pattern unsubscribe */
        {
            const char *args[] = {"PUNSUBSCRIBE", "ps:pun:*"};
            int arglens[] = {12, 8};
            resp_send_raw(fd, 2, args, arglens);
        }
        char utype[64], uchan[128], ucount[32];
        read_sub_reply(fd, utype, sizeof(utype), uchan, sizeof(uchan), ucount, sizeof(ucount));
        CHECK(strcmp(utype, "punsubscribe") == 0, "PUNSUBSCRIBE confirmation: type is 'punsubscribe'", pass, fail);
        CHECK(strcmp(ucount, ":0") == 0, "PUNSUBSCRIBE confirmation: pattern count reaches 0", pass, fail);

        /* After PUNSUBSCRIBE the proxy releases sub_conn; normal commands work */
        char r[64];
        proxy_cmd(fd, r, sizeof(r), 1, "PING");
        CHECK(strcmp(r, "+PONG") == 0, "After PUNSUBSCRIBE: normal commands work (PING)", pass, fail);

        close(fd);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 8: SSUBSCRIBE / SPUBLISH — 分片订阅者收到 smessage
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- SSUBSCRIBE / SPUBLISH ---\n");
    {
        SSubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.channel = "ps:shard:ch";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, ssubscriber_fn, &s);

        /* 等待分片订阅确认 */
        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        /* 从独立连接向该分片频道发布消息 */
        int pub = proxy_connect(host, port);
        char r[64];
        if (pub >= 0) {
            proxy_cmd(pub, r, sizeof(r), 3, "SPUBLISH", "ps:shard:ch", "hello-shard");
            close(pub);
        }

        /* 等待 smessage 收到 */
        pthread_mutex_lock(&s.mu);
        while (!s.msg_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);

        CHECK(strcmp(s.recv_type, "smessage") == 0, "SSUBSCRIBE/SPUBLISH: pushed type is smessage", pass, fail);
        CHECK(strcmp(s.recv_channel, "ps:shard:ch") == 0, "SSUBSCRIBE/SPUBLISH: pushed channel matches subscription",
              pass, fail);
        CHECK(strcmp(s.recv_payload, "hello-shard") == 0, "SSUBSCRIBE/SPUBLISH: subscriber receives published message",
              pass, fail);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 9: SUNSUBSCRIBE 释放连接；客户端恢复普通模式
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- SUNSUBSCRIBE ---\n");
    {
        int fd = proxy_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }

        /* 分片订阅 */
        {
            const char *args[] = {"SSUBSCRIBE", "ps:sun:ch"};
            int arglens[] = {10, 9};
            resp_send_raw(fd, 2, args, arglens);
        }
        char type[64], chan[128], count[32];
        read_sub_reply(fd, type, sizeof(type), chan, sizeof(chan), count, sizeof(count));
        CHECK(strcmp(type, "ssubscribe") == 0, "SSUBSCRIBE confirmation: type is 'ssubscribe'", pass, fail);
        CHECK(strcmp(count, ":1") == 0, "SSUBSCRIBE confirmation: channel count is 1", pass, fail);

        /* 分片取消订阅 */
        {
            const char *args[] = {"SUNSUBSCRIBE", "ps:sun:ch"};
            int arglens[] = {12, 9};
            resp_send_raw(fd, 2, args, arglens);
        }
        char utype[64], uchan[128], ucount[32];
        read_sub_reply(fd, utype, sizeof(utype), uchan, sizeof(uchan), ucount, sizeof(ucount));
        CHECK(strcmp(utype, "sunsubscribe") == 0, "SUNSUBSCRIBE confirmation: type is 'sunsubscribe'", pass, fail);
        CHECK(strcmp(ucount, ":0") == 0, "SUNSUBSCRIBE confirmation: channel count reaches 0", pass, fail);

        /* SUNSUBSCRIBE 后代理释放 sub_conn；普通命令应恢复正常 */
        char r[64];
        proxy_cmd(fd, r, sizeof(r), 1, "PING");
        CHECK(strcmp(r, "+PONG") == 0, "After SUNSUBSCRIBE: normal commands work (PING)", pass, fail);

        close(fd);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Helper state for introspection tests: subscriber that stays connected
     * ══════════════════════════════════════════════════════════════════════ */

    /* ══════════════════════════════════════════════════════════════════════
     * Test 10: PUBSUB HELP — returns array response from one node
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBSUB HELP ---\n");
    {
        int fd = proxy_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        char hdr[64];
        proxy_cmd(fd, hdr, sizeof(hdr), 2, "PUBSUB", "HELP");
        CHECK(hdr[0] == '*', "PUBSUB HELP: returns array response", pass, fail);
        int cnt = atoi(hdr + 1);
        char tmp[256];
        for (int i = 0; i < cnt; i++) resp_next_str(fd, tmp, sizeof(tmp));
        close(fd);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 11: PUBSUB CHANNELS — fan-out to all nodes, deduplicated result
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBSUB CHANNELS ---\n");
    {
        /* Establish a subscription that stays alive while we query */
        SubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.channel = "ps:inspect:ch";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, subscriber_fn, &s);

        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        /* Query PUBSUB CHANNELS from a separate connection */
        int fd = proxy_connect(host, port);
        if (fd >= 0) {
            char hdr[64];
            proxy_cmd(fd, hdr, sizeof(hdr), 2, "PUBSUB", "CHANNELS");
            CHECK(hdr[0] == '*', "PUBSUB CHANNELS: returns array header", pass, fail);
            int cnt = atoi(hdr + 1);
            CHECK(cnt >= 1, "PUBSUB CHANNELS: at least one channel listed", pass, fail);
            int found = resp_array_contains(fd, cnt, "ps:inspect:ch");
            CHECK(found, "PUBSUB CHANNELS: subscribed channel is present in result", pass, fail);
            close(fd);
        }

        /* Release the subscriber by publishing so it exits cleanly */
        int pub = proxy_connect(host, port);
        char r2[64];
        if (pub >= 0) {
            proxy_cmd(pub, r2, sizeof(r2), 3, "PUBLISH", "ps:inspect:ch", "done");
            close(pub);
        }
        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 12: PUBSUB NUMPAT — fan-out to all nodes, sum pattern counts
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBSUB NUMPAT ---\n");
    {
        PSubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.pattern = "ps:numpat:*";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, psubscriber_fn, &s);

        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        int fd = proxy_connect(host, port);
        if (fd >= 0) {
            char r[64];
            proxy_cmd(fd, r, sizeof(r), 2, "PUBSUB", "NUMPAT");
            CHECK(r[0] == ':', "PUBSUB NUMPAT: returns integer reply", pass, fail);
            long long pat_count = atoll(r + 1);
            CHECK(pat_count >= 1, "PUBSUB NUMPAT: at least 1 pattern active", pass, fail);
            close(fd);
        }

        /* Publish to make psubscriber exit */
        int pub = proxy_connect(host, port);
        char r2[64];
        if (pub >= 0) {
            proxy_cmd(pub, r2, sizeof(r2), 3, "PUBLISH", "ps:numpat:x", "done");
            close(pub);
        }
        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 13: PUBSUB NUMSUB — no args returns empty; with args sums counts
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBSUB NUMSUB ---\n");
    {
        SubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.channel = "ps:numsub:ch";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, subscriber_fn, &s);

        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        int fd = proxy_connect(host, port);
        if (fd >= 0) {
            /* No args → empty array */
            char hdr[64];
            proxy_cmd(fd, hdr, sizeof(hdr), 2, "PUBSUB", "NUMSUB");
            CHECK(strcmp(hdr, "*0") == 0, "PUBSUB NUMSUB (no args): returns empty array", pass, fail);

            /* With channel arg → channel + count pairs */
            proxy_cmd(fd, hdr, sizeof(hdr), 3, "PUBSUB", "NUMSUB", "ps:numsub:ch");
            CHECK(hdr[0] == '*' && atoi(hdr + 1) == 2, "PUBSUB NUMSUB ch: response has 2 elements (channel + count)",
                  pass, fail);
            char ch_name[128], count_str[32];
            resp_next_str(fd, ch_name, sizeof(ch_name));
            resp_next_str(fd, count_str, sizeof(count_str));
            CHECK(strcmp(ch_name, "ps:numsub:ch") == 0, "PUBSUB NUMSUB ch: response includes channel name", pass, fail);
            CHECK(count_str[0] == ':' && atoll(count_str + 1) >= 1, "PUBSUB NUMSUB ch: subscriber count >= 1", pass,
                  fail);
            close(fd);
        }

        int pub = proxy_connect(host, port);
        char r2[64];
        if (pub >= 0) {
            proxy_cmd(pub, r2, sizeof(r2), 3, "PUBLISH", "ps:numsub:ch", "done");
            close(pub);
        }
        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 14: PUBSUB SHARDCHANNELS — fan-out result from SSUBSCRIBE nodes
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBSUB SHARDCHANNELS ---\n");
    {
        SSubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.channel = "ps:shard:inspect";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, ssubscriber_fn, &s);

        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        int fd = proxy_connect(host, port);
        if (fd >= 0) {
            char hdr[64];
            proxy_cmd(fd, hdr, sizeof(hdr), 2, "PUBSUB", "SHARDCHANNELS");
            CHECK(hdr[0] == '*', "PUBSUB SHARDCHANNELS: returns array header", pass, fail);
            int cnt = atoi(hdr + 1);
            CHECK(cnt >= 1, "PUBSUB SHARDCHANNELS: at least one shard channel listed", pass, fail);
            int found = resp_array_contains(fd, cnt, "ps:shard:inspect");
            CHECK(found, "PUBSUB SHARDCHANNELS: subscribed shard channel is present", pass, fail);
            close(fd);
        }

        int pub = proxy_connect(host, port);
        char r2[64];
        if (pub >= 0) {
            proxy_cmd(pub, r2, sizeof(r2), 3, "SPUBLISH", "ps:shard:inspect", "done");
            close(pub);
        }
        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);
    }

    /* ══════════════════════════════════════════════════════════════════════
     * Test 15: PUBSUB SHARDNUMSUB — no args returns empty; with args sums
     * ══════════════════════════════════════════════════════════════════════ */
    printf("\n--- PUBSUB SHARDNUMSUB ---\n");
    {
        SSubState s;
        memset(&s, 0, sizeof(s));
        s.host = host;
        s.port = port;
        s.channel = "ps:shard:numsub";
        pthread_mutex_init(&s.mu, NULL);
        pthread_cond_init(&s.cv, NULL);

        pthread_t tid;
        pthread_create(&tid, NULL, ssubscriber_fn, &s);

        pthread_mutex_lock(&s.mu);
        while (!s.sub_done) pthread_cond_wait(&s.cv, &s.mu);
        pthread_mutex_unlock(&s.mu);

        int fd = proxy_connect(host, port);
        if (fd >= 0) {
            /* No args → empty array */
            char hdr[64];
            proxy_cmd(fd, hdr, sizeof(hdr), 2, "PUBSUB", "SHARDNUMSUB");
            CHECK(strcmp(hdr, "*0") == 0, "PUBSUB SHARDNUMSUB (no args): returns empty array", pass, fail);

            /* With channel arg */
            proxy_cmd(fd, hdr, sizeof(hdr), 3, "PUBSUB", "SHARDNUMSUB", "ps:shard:numsub");
            CHECK(hdr[0] == '*' && atoi(hdr + 1) == 2, "PUBSUB SHARDNUMSUB ch: response has 2 elements", pass, fail);
            char ch_name[128], count_str[32];
            resp_next_str(fd, ch_name, sizeof(ch_name));
            resp_next_str(fd, count_str, sizeof(count_str));
            CHECK(strcmp(ch_name, "ps:shard:numsub") == 0, "PUBSUB SHARDNUMSUB ch: response includes channel name",
                  pass, fail);
            CHECK(count_str[0] == ':' && atoll(count_str + 1) >= 1, "PUBSUB SHARDNUMSUB ch: subscriber count >= 1",
                  pass, fail);
            close(fd);
        }

        int pub = proxy_connect(host, port);
        char r2[64];
        if (pub >= 0) {
            proxy_cmd(pub, r2, sizeof(r2), 3, "SPUBLISH", "ps:shard:numsub", "done");
            close(pub);
        }
        pthread_join(tid, NULL);
        pthread_mutex_destroy(&s.mu);
        pthread_cond_destroy(&s.cv);
    }

    run_pubsub_semantics_tests(host, port, pass, fail);
}

/* ══════════════════════════════════════════════════════════════════════════
 * Subscribe-mode semantics: mixed global/shard subscriptions, RESP2 refusals,
 * failed subscribes, and shard channels on several primaries at once.
 *
 * Shard channels use hash tags {a} / {b} / {c} (slots 15495 / 3300 / 7365),
 * which land on three different primaries in a 3-shard cluster with the
 * default slot layout; on any other layout these tests still hold, they just
 * exercise fewer backend connections.
 * ══════════════════════════════════════════════════════════════════════════ */

/* Connects with a 3s receive timeout, so a missing reply fails the check
 * instead of hanging the suite. */
static int ps_connect(const char *host, int port) {
    int fd = proxy_connect(host, port);
    if (fd < 0) return -1;
    struct timeval tv = {3, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    return fd;
}

static void ps_send(int fd, int argc, ...) {
    const char *args[16];
    int arglens[16];
    va_list ap;
    va_start(ap, argc);
    for (int i = 0; i < argc && i < 16; i++) {
        args[i] = va_arg(ap, const char *);
        arglens[i] = (int)strlen(args[i]);
    }
    va_end(ap);
    resp_send_raw(fd, argc, args, arglens);
}

/* Several commands in one write(), to exercise pipelining. Each command is
 * a NULL-terminated argument list; the whole list ends with a NULL list. */
static void ps_send_pipeline(int fd, const char *const *const *cmds) {
    char buf[4096];
    int off = 0;
    for (int c = 0; cmds[c]; c++) {
        int argc = 0;
        while (cmds[c][argc]) argc++;
        off += snprintf(buf + off, sizeof(buf) - (size_t)off, "*%d\r\n", argc);
        for (int i = 0; i < argc; i++)
            off += snprintf(buf + off, sizeof(buf) - (size_t)off, "$%d\r\n%s\r\n", (int)strlen(cmds[c][i]), cmds[c][i]);
    }
    if (write(fd, buf, (size_t)off) != off) perror("write");
}

/* The RESP2 confirmation frame [type, channel, :count]. */
static const char *ps_frame(char *buf, int cap, const char *type, const char *chan, int count) {
    snprintf(buf, (size_t)cap, "*3\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n:%d\r\n", (int)strlen(type), type, (int)strlen(chan),
             chan, count);
    return buf;
}

/* Reads one reply and compares it byte for byte. */
static void ps_expect(int fd, const char *want, const char *label, int *pass, int *fail) {
    char got[1024];
    int n = read_raw_reply(fd, got, sizeof(got));
    int ok = n >= 0 && !strcmp(got, want);
    CHECK(ok, label, pass, fail);
    if (!ok) printf("         got: %s\n", n < 0 ? "(no reply)" : got);
}

static void ps_expect_prefix(int fd, const char *prefix, const char *label, int *pass, int *fail) {
    char got[1024];
    int n = read_raw_reply(fd, got, sizeof(got));
    int ok = n >= 0 && !strncmp(got, prefix, strlen(prefix));
    CHECK(ok, label, pass, fail);
    if (!ok) printf("         got: %s\n", n < 0 ? "(no reply)" : got);
}

/* RESP2 PING replies: in subscribe mode ["pong", ""], otherwise +PONG. */
#define PS_PONG_SUBSCRIBED "*2\r\n$4\r\npong\r\n$0\r\n\r\n"
#define PS_PONG_NORMAL     "+PONG\r\n"

/* Reads `n` pushed messages and checks each expected one arrived (in any
 * order: they may come from different primaries). */
static void ps_expect_messages(int fd, const char *const *want, int n, const char *label, int *pass, int *fail) {
    int seen[8] = {0};
    int ok = 1;
    for (int i = 0; i < n; i++) {
        char got[1024];
        if (read_raw_reply(fd, got, sizeof(got)) < 0) {
            ok = 0;
            printf("         got: (no reply) after %d messages\n", i);
            break;
        }
        int hit = 0;
        for (int j = 0; j < n; j++)
            if (!seen[j] && !strcmp(got, want[j])) {
                seen[j] = hit = 1;
                break;
            }
        if (!hit) {
            ok = 0;
            printf("         unexpected: %s\n", got);
        }
    }
    CHECK(ok, label, pass, fail);
}

static void ps_publish(const char *host, int port, const char *cmd, const char *chan, const char *msg) {
    int pub = ps_connect(host, port);
    if (pub < 0) return;
    char r[64];
    proxy_cmd(pub, r, sizeof(r), 3, cmd, chan, msg);
    close(pub);
}

/* PUBSUB <sub> with n channels: "ps:big:<i>" for most, `hit` (which has one
 * subscriber) at positions 0, n/2 and n-1, so a channel given more than once
 * is answered each time. Checks the reply has n pairs, in order, with count
 * 1 exactly at those positions; then that a command pipelined right behind
 * it still works. With `split` the command is written in two pieces. */
static void ps_check_numsub(const char *host, int port, const char *sub, int n, int split, const char *hit,
                            const char *label, int *pass, int *fail) {
    int fd = ps_connect(host, port);
    if (fd < 0) {
        (*fail)++;
        return;
    }
    size_t cap = (size_t)n * 40 + 256;
    char *buf = malloc(cap);
    int off = snprintf(buf, cap, "*%d\r\n$6\r\nPUBSUB\r\n$%d\r\n%s\r\n", n + 2, (int)strlen(sub), sub);
    char name[64];
    for (int i = 0; i < n; i++) {
        int hi = i == 0 || i == n / 2 || i == n - 1;
        if (hi)
            snprintf(name, sizeof(name), "%s", hit);
        else
            snprintf(name, sizeof(name), "ps:big:%d", i);
        off += snprintf(buf + off, cap - (size_t)off, "$%d\r\n%s\r\n", (int)strlen(name), name);
    }
    off += snprintf(buf + off, cap - (size_t)off, "*2\r\n$3\r\nGET\r\n$10\r\nps:big:key\r\n");
    int first = split ? off / 2 : off;
    if (write(fd, buf, (size_t)first) != first) perror("write");
    if (split) {
        usleep(100000);
        if (write(fd, buf + first, (size_t)(off - first)) != off - first) perror("write");
    }
    free(buf);

    char line[64];
    int ok = read_line(fd, line, sizeof(line)) > 0 && atoi(line + 1) == 2 * n && line[0] == '*';
    if (!ok) printf("         header: %s\n", line);
    for (int i = 0; ok && i < n; i++) {
        int hi = i == 0 || i == n / 2 || i == n - 1;
        char got[128], cnt[32];
        if (hi)
            snprintf(name, sizeof(name), "%s", hit);
        else
            snprintf(name, sizeof(name), "ps:big:%d", i);
        if (!resp_next_str(fd, got, sizeof(got)) || !resp_next_str(fd, cnt, sizeof(cnt)) || strcmp(got, name) ||
            strcmp(cnt, hi ? ":1" : ":0")) {
            printf("         pair %d: %s %s (want %s %s)\n", i, got, cnt, name, hi ? ":1" : ":0");
            ok = 0;
        }
    }
    CHECK(ok, label, pass, fail);
    char r[64];
    int got_get = ok && resp_next_str(fd, r, sizeof(r)) != NULL;
    CHECK(got_get, "  ... and a command pipelined after it is answered", pass, fail);
    close(fd);
}

static void run_pubsub_semantics_tests(const char *host, int port, int *pass, int *fail) {
    char f[256];

    /* ── a shard subscription keeps the client subscribed after its last
     *    channel is gone (Valkey counts all three kinds before leaving) ── */
    printf("\n--- mixed SUBSCRIBE / SSUBSCRIBE: unsubscribe one kind ---\n");
    {
        int fd = ps_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        ps_send(fd, 2, "SSUBSCRIBE", "ps:mix:{b}:s");
        ps_expect(fd, ps_frame(f, sizeof(f), "ssubscribe", "ps:mix:{b}:s", 1), "mixed: SSUBSCRIBE count 1", pass, fail);
        ps_send(fd, 2, "SUBSCRIBE", "ps:mix:g");
        ps_expect(fd, ps_frame(f, sizeof(f), "subscribe", "ps:mix:g", 1), "mixed: SUBSCRIBE count 1", pass, fail);
        ps_send(fd, 2, "UNSUBSCRIBE", "ps:mix:g");
        ps_expect(fd, ps_frame(f, sizeof(f), "unsubscribe", "ps:mix:g", 0),
                  "mixed: UNSUBSCRIBE count 0 (channels+patterns only)", pass, fail);
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_SUBSCRIBED, "mixed: still subscribed after UNSUBSCRIBE (PING -> [pong, \"\"])", pass,
                  fail);
        ps_publish(host, port, "SPUBLISH", "ps:mix:{b}:s", "still-here");
        ps_expect(fd, "*3\r\n$8\r\nsmessage\r\n$12\r\nps:mix:{b}:s\r\n$10\r\nstill-here\r\n",
                  "mixed: shard subscription survives UNSUBSCRIBE", pass, fail);
        ps_send(fd, 1, "SUNSUBSCRIBE");
        ps_expect(fd, ps_frame(f, sizeof(f), "sunsubscribe", "ps:mix:{b}:s", 0), "mixed: SUNSUBSCRIBE count 0", pass,
                  fail);
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_NORMAL, "mixed: left subscribe mode once nothing is left (PING -> +PONG)", pass, fail);
        close(fd);
    }

    /* ── RESP2 subscriber: PUBLISH / SPUBLISH refused like on Valkey ── */
    printf("\n--- RESP2 subscriber: PUBLISH / SPUBLISH refused ---\n");
    {
        int fd = ps_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        ps_send(fd, 2, "SUBSCRIBE", "ps:rej:g");
        ps_expect(fd, ps_frame(f, sizeof(f), "subscribe", "ps:rej:g", 1), "refuse: SUBSCRIBE count 1", pass, fail);
        ps_send(fd, 3, "PUBLISH", "ps:rej:other", "x");
        ps_expect(fd,
                  "-ERR Can't execute 'publish': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are "
                  "allowed in this context\r\n",
                  "refuse: PUBLISH from a RESP2 subscriber", pass, fail);
        ps_send(fd, 3, "SPUBLISH", "ps:rej:other", "x");
        ps_expect(fd,
                  "-ERR Can't execute 'spublish': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are "
                  "allowed in this context\r\n",
                  "refuse: SPUBLISH from a RESP2 subscriber", pass, fail);
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_SUBSCRIBED, "refuse: still subscribed afterwards", pass, fail);
        close(fd);
    }

    /* ── a subscribe the backend refuses must not enter subscribe mode ── */
    printf("\n--- failed SSUBSCRIBE does not enter subscribe mode ---\n");
    {
        int fd = ps_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        ps_send(fd, 3, "SSUBSCRIBE", "ps:fail:{a}", "ps:fail:{b}");
        ps_expect_prefix(fd, "-CROSSSLOT", "failed: cross-slot SSUBSCRIBE -> CROSSSLOT", pass, fail);
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_NORMAL, "failed: not in subscribe mode afterwards (PING -> +PONG)", pass, fail);
        ps_send(fd, 2, "GET", "ps:fail:key");
        ps_expect(fd, "$-1\r\n", "failed: ordinary commands still work (GET)", pass, fail);

        /* the same, pipelined: the PING behind it must see normal mode */
        static const char *const c1[] = {"SSUBSCRIBE", "ps:fail:{a}", "ps:fail:{b}", NULL};
        static const char *const c2[] = {"GET", "ps:fail:key", NULL};
        static const char *const *const pl[] = {c1, c2, NULL};
        ps_send_pipeline(fd, pl);
        ps_expect_prefix(fd, "-CROSSSLOT", "failed (pipelined): CROSSSLOT", pass, fail);
        ps_expect(fd, "$-1\r\n", "failed (pipelined): next command runs in normal mode (GET)", pass, fail);

        ps_send(fd, 3, "SUNSUBSCRIBE", "ps:fail:{a}", "ps:fail:{b}");
        ps_expect_prefix(fd, "-CROSSSLOT", "failed: cross-slot SUNSUBSCRIBE -> CROSSSLOT", pass, fail);
        ps_send(fd, 2, "GET", "ps:fail:key");
        ps_expect(fd, "$-1\r\n", "failed: still normal mode after SUNSUBSCRIBE error (GET)", pass, fail);
        close(fd);
    }

    /* ── shard channels on several primaries from one client ── */
    printf("\n--- SSUBSCRIBE on several primaries ---\n");
    {
        int fd = ps_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        ps_send(fd, 2, "SUBSCRIBE", "ps:multi:g");
        ps_expect(fd, ps_frame(f, sizeof(f), "subscribe", "ps:multi:g", 1), "multi: SUBSCRIBE count 1", pass, fail);
        ps_send(fd, 2, "SSUBSCRIBE", "ps:multi:{a}");
        ps_expect(fd, ps_frame(f, sizeof(f), "ssubscribe", "ps:multi:{a}", 1), "multi: SSUBSCRIBE {a} count 1", pass,
                  fail);
        /* {b} and {c} pipelined: replies must keep command order and the
         * counts must be the client's total shard count */
        static const char *const c1[] = {"SSUBSCRIBE", "ps:multi:{b}", NULL};
        static const char *const c2[] = {"SSUBSCRIBE", "ps:multi:{c}", NULL};
        static const char *const c3[] = {"PING", NULL};
        static const char *const *const pl[] = {c1, c2, c3, NULL};
        ps_send_pipeline(fd, pl);
        ps_expect(fd, ps_frame(f, sizeof(f), "ssubscribe", "ps:multi:{b}", 2), "multi: SSUBSCRIBE {b} count 2", pass,
                  fail);
        ps_expect(fd, ps_frame(f, sizeof(f), "ssubscribe", "ps:multi:{c}", 3), "multi: SSUBSCRIBE {c} count 3", pass,
                  fail);
        ps_expect(fd, PS_PONG_SUBSCRIBED, "multi: pipelined PING answered after both", pass, fail);

        /* every subscription receives its messages */
        ps_publish(host, port, "SPUBLISH", "ps:multi:{a}", "ma");
        ps_publish(host, port, "SPUBLISH", "ps:multi:{b}", "mb");
        ps_publish(host, port, "SPUBLISH", "ps:multi:{c}", "mc");
        ps_publish(host, port, "PUBLISH", "ps:multi:g", "mg");
        const char *want[] = {
            "*3\r\n$8\r\nsmessage\r\n$12\r\nps:multi:{a}\r\n$2\r\nma\r\n",
            "*3\r\n$8\r\nsmessage\r\n$12\r\nps:multi:{b}\r\n$2\r\nmb\r\n",
            "*3\r\n$8\r\nsmessage\r\n$12\r\nps:multi:{c}\r\n$2\r\nmc\r\n",
            "*3\r\n$7\r\nmessage\r\n$10\r\nps:multi:g\r\n$2\r\nmg\r\n",
        };
        ps_expect_messages(fd, want, 4, "multi: smessage from every primary + message", pass, fail);

        {
            int q = ps_connect(host, port);
            char got[512];
            int n = q < 0 ? -1
                          : resp_send_raw_reply(q, got, sizeof(got), 5, "PUBSUB", "SHARDNUMSUB", "ps:multi:{a}",
                                                "ps:multi:{b}", "ps:multi:{c}");
            CHECK(n > 0 && !strcmp(got, "*6\r\n$12\r\nps:multi:{a}\r\n:1\r\n$12\r\nps:multi:{b}\r\n:1\r\n"
                                        "$12\r\nps:multi:{c}\r\n:1\r\n"),
                  "multi: PUBSUB SHARDNUMSUB sees all three", pass, fail);
            if (q >= 0) close(q);
        }

        ps_send(fd, 2, "SUNSUBSCRIBE", "ps:multi:{b}");
        ps_expect(fd, ps_frame(f, sizeof(f), "sunsubscribe", "ps:multi:{b}", 2), "multi: SUNSUBSCRIBE {b} count 2",
                  pass, fail);
        /* a shard channel the client never subscribed, on a primary it has
         * no subscription on: answered with the current total */
        ps_send(fd, 2, "SUNSUBSCRIBE", "ps:multi:{b}");
        ps_expect(fd, ps_frame(f, sizeof(f), "sunsubscribe", "ps:multi:{b}", 2),
                  "multi: SUNSUBSCRIBE of an absent channel count 2", pass, fail);

        /* bare SUNSUBSCRIBE: one frame per channel, counting down */
        ps_send(fd, 1, "SUNSUBSCRIBE");
        {
            char a[1024], b[1024];
            int na = read_raw_reply(fd, a, sizeof(a));
            int nb = na < 0 ? -1 : read_raw_reply(fd, b, sizeof(b));
            char fa1[256], fc0[256], fc1[256], fa0[256];
            ps_frame(fa1, sizeof(fa1), "sunsubscribe", "ps:multi:{a}", 1);
            ps_frame(fa0, sizeof(fa0), "sunsubscribe", "ps:multi:{a}", 0);
            ps_frame(fc1, sizeof(fc1), "sunsubscribe", "ps:multi:{c}", 1);
            ps_frame(fc0, sizeof(fc0), "sunsubscribe", "ps:multi:{c}", 0);
            int ok = na > 0 && nb > 0 && ((!strcmp(a, fa1) && !strcmp(b, fc0)) || (!strcmp(a, fc1) && !strcmp(b, fa0)));
            CHECK(ok, "multi: bare SUNSUBSCRIBE counts 1 then 0", pass, fail);
            if (!ok) printf("         got: %s | %s\n", na < 0 ? "(none)" : a, nb < 0 ? "(none)" : b);
        }
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_SUBSCRIBED, "multi: SUBSCRIBE still active after bare SUNSUBSCRIBE", pass, fail);
        ps_publish(host, port, "PUBLISH", "ps:multi:g", "mg2");
        ps_expect(fd, "*3\r\n$7\r\nmessage\r\n$10\r\nps:multi:g\r\n$3\r\nmg2\r\n",
                  "multi: global channel still receives", pass, fail);
        ps_send(fd, 1, "UNSUBSCRIBE");
        ps_expect(fd, ps_frame(f, sizeof(f), "unsubscribe", "ps:multi:g", 0), "multi: UNSUBSCRIBE count 0", pass, fail);
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_NORMAL, "multi: left subscribe mode", pass, fail);
        close(fd);
    }

    /* ── SSUBSCRIBE first on a non-first primary, then SUBSCRIBE ── */
    printf("\n--- SSUBSCRIBE then SUBSCRIBE / PSUBSCRIBE, then leave ---\n");
    {
        int fd = ps_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        ps_send(fd, 2, "SSUBSCRIBE", "ps:order:{c}");
        ps_expect(fd, ps_frame(f, sizeof(f), "ssubscribe", "ps:order:{c}", 1), "order: SSUBSCRIBE count 1", pass, fail);
        ps_send(fd, 2, "PSUBSCRIBE", "ps:order:p*");
        ps_expect(fd, ps_frame(f, sizeof(f), "psubscribe", "ps:order:p*", 1), "order: PSUBSCRIBE count 1", pass, fail);
        ps_send(fd, 2, "SSUBSCRIBE", "ps:order:{a}");
        ps_expect(fd, ps_frame(f, sizeof(f), "ssubscribe", "ps:order:{a}", 2), "order: SSUBSCRIBE {a} count 2", pass,
                  fail);
        ps_send(fd, 1, "PUNSUBSCRIBE");
        ps_expect(fd, ps_frame(f, sizeof(f), "punsubscribe", "ps:order:p*", 0), "order: PUNSUBSCRIBE count 0", pass,
                  fail);
        ps_send(fd, 2, "SUNSUBSCRIBE", "ps:order:{c}");
        ps_expect(fd, ps_frame(f, sizeof(f), "sunsubscribe", "ps:order:{c}", 1), "order: SUNSUBSCRIBE {c} count 1",
                  pass, fail);
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_SUBSCRIBED, "order: still subscribed ({a} left)", pass, fail);
        ps_send(fd, 2, "SUNSUBSCRIBE", "ps:order:{a}");
        ps_expect(fd, ps_frame(f, sizeof(f), "sunsubscribe", "ps:order:{a}", 0), "order: SUNSUBSCRIBE {a} count 0",
                  pass, fail);
        ps_send(fd, 1, "PING");
        ps_expect(fd, PS_PONG_NORMAL, "order: left subscribe mode", pass, fail);
        close(fd);
    }

    /* ── RESP3 subscriber: push frames, shard counts summed across primaries ── */
    printf("\n--- RESP3 SSUBSCRIBE on several primaries ---\n");
    {
        int fd = ps_connect(host, port);
        if (fd < 0) {
            (*fail)++;
            return;
        }
        char hello[2048];
        resp_send_raw_reply(fd, hello, sizeof(hello), 2, "HELLO", "3");
        ps_send(fd, 2, "SSUBSCRIBE", "ps:r3:{a}");
        ps_expect(fd, ">3\r\n$10\r\nssubscribe\r\n$9\r\nps:r3:{a}\r\n:1\r\n", "resp3: SSUBSCRIBE {a} count 1", pass,
                  fail);
        ps_send(fd, 2, "SSUBSCRIBE", "ps:r3:{b}");
        ps_expect(fd, ">3\r\n$10\r\nssubscribe\r\n$9\r\nps:r3:{b}\r\n:2\r\n", "resp3: SSUBSCRIBE {b} count 2", pass,
                  fail);
        ps_publish(host, port, "SPUBLISH", "ps:r3:{b}", "r3");
        ps_expect(fd, ">3\r\n$8\r\nsmessage\r\n$9\r\nps:r3:{b}\r\n$2\r\nr3\r\n", "resp3: smessage pushed", pass, fail);
        ps_send(fd, 1, "SUNSUBSCRIBE");
        {
            char a[512], b[512];
            int na = read_raw_reply(fd, a, sizeof(a));
            int nb = na < 0 ? -1 : read_raw_reply(fd, b, sizeof(b));
            int ok = na > 0 && nb > 0 && strstr(a, ":1\r\n") && strstr(b, ":0\r\n") && a[0] == '>' && b[0] == '>';
            CHECK(ok, "resp3: bare SUNSUBSCRIBE counts 1 then 0", pass, fail);
        }
        ps_send(fd, 1, "PING");
        ps_expect(fd, "+PONG\r\n", "resp3: left subscribe mode", pass, fail);
        close(fd);
    }

    /* ── PUBSUB NUMSUB / SHARDNUMSUB: any number of channels ── */
    printf("\n--- PUBSUB NUMSUB / SHARDNUMSUB with many channels ---\n");
    {
        int sub = ps_connect(host, port);
        if (sub < 0) {
            (*fail)++;
            return;
        }
        ps_send(sub, 2, "SUBSCRIBE", "ps:big:g");
        ps_expect(sub, ps_frame(f, sizeof(f), "subscribe", "ps:big:g", 1), "numsub: SUBSCRIBE", pass, fail);
        ps_send(sub, 2, "SSUBSCRIBE", "ps:big:{c}");
        ps_expect(sub, ps_frame(f, sizeof(f), "ssubscribe", "ps:big:{c}", 1), "numsub: SSUBSCRIBE", pass, fail);
        ps_check_numsub(host, port, "NUMSUB", 300, 0, "ps:big:g", "numsub: 300 channels", pass, fail);
        ps_check_numsub(host, port, "NUMSUB", 800, 1, "ps:big:g", "numsub: 800 channels, sent in two pieces", pass,
                        fail);
        ps_check_numsub(host, port, "SHARDNUMSUB", 300, 0, "ps:big:{c}", "shardnumsub: 300 channels", pass, fail);
        ps_check_numsub(host, port, "SHARDNUMSUB", 800, 1, "ps:big:{c}",
                        "shardnumsub: 800 channels, sent in two pieces", pass, fail);
        close(sub);
    }
}
