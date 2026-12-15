#ifndef PLATFORM_COND_H
#define PLATFORM_COND_H

#include <pthread.h>
#include <stdint.h>

/* Initialize a condition variable and wait until an absolute CLOCK_MONOTONIC
 * deadline in milliseconds. pthread_condattr_setclock() is unavailable on
 * macOS, so its implementation uses a relative wait instead. */
int platform_cond_init_monotonic(pthread_cond_t *cond);
int platform_cond_wait_until(pthread_cond_t *cond, pthread_mutex_t *mutex, uint64_t deadline_ms);

#endif /* PLATFORM_COND_H */
