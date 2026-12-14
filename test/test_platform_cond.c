#include "platform_cond.h"

#include <errno.h>
#include <stdio.h>
#include <time.h>

static uint64_t monotonic_ms(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000 + (uint64_t)now.tv_nsec / 1000000;
}

typedef struct {
    pthread_mutex_t *mutex;
    pthread_cond_t *cond;
    int signaled;
} SignalArgs;

static void *signal_after_delay(void *arg) {
    SignalArgs *args = arg;
    struct timespec delay = {.tv_sec = 0, .tv_nsec = 20000000L};
    nanosleep(&delay, NULL);
    pthread_mutex_lock(args->mutex);
    args->signaled = 1;
    pthread_cond_signal(args->cond);
    pthread_mutex_unlock(args->mutex);
    return NULL;
}

int main(void) {
    pthread_cond_t cond;
    pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
    int rc = platform_cond_init_monotonic(&cond);
    if (rc != 0) {
        fprintf(stderr, "condition initialization failed: %d\n", rc);
        return 1;
    }

    pthread_mutex_lock(&mutex);
    uint64_t now = monotonic_ms();
    rc = platform_cond_wait_until(&cond, &mutex, now > 0 ? now - 1 : 0);
    uint64_t expired_elapsed = monotonic_ms() - now;
    pthread_mutex_unlock(&mutex);
    if (rc != ETIMEDOUT || expired_elapsed > 500) {
        fprintf(stderr, "expired deadline wait failed: rc=%d elapsed=%llu ms\n", rc,
                (unsigned long long)expired_elapsed);
        return 1;
    }

    pthread_mutex_lock(&mutex);
    uint64_t start = monotonic_ms();
    uint64_t deadline = start + 30;
    do {
        rc = platform_cond_wait_until(&cond, &mutex, deadline);
    } while (rc == 0);
    uint64_t elapsed = monotonic_ms() - start;
    pthread_mutex_unlock(&mutex);
    if (rc != ETIMEDOUT || elapsed < 20 || elapsed > 2000) {
        fprintf(stderr, "deadline wait failed: rc=%d elapsed=%llu ms\n", rc, (unsigned long long)elapsed);
        return 1;
    }

    SignalArgs args = {.mutex = &mutex, .cond = &cond, .signaled = 0};
    pthread_t thread;
    pthread_mutex_lock(&mutex);
    rc = pthread_create(&thread, NULL, signal_after_delay, &args);
    if (rc != 0) {
        pthread_mutex_unlock(&mutex);
        return 1;
    }
    uint64_t signal_deadline = monotonic_ms() + 1000;
    while (!args.signaled) {
        rc = platform_cond_wait_until(&cond, &mutex, signal_deadline);
        if (rc != 0) break;
    }
    int signaled = args.signaled;
    pthread_mutex_unlock(&mutex);
    pthread_join(thread, NULL);
    pthread_cond_destroy(&cond);
    pthread_mutex_destroy(&mutex);
    if (rc != 0 || !signaled) {
        fprintf(stderr, "signal wait failed: rc=%d signaled=%d\n", rc, signaled);
        return 1;
    }
    puts("Platform condition tests passed");
    return 0;
}
