// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "future_notifier.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/eventfd.h>
#endif

// Exported from future_notifier.go. Wakes one waiter directly from the calling
// thread; used only when the queue cannot grow.
extern void
milvusFutureNotifierWakeDirect(uintptr_t token);

#define NOTIFIER_INITIAL_CAP 1024

typedef struct {
    uintptr_t token;
    int64_t enqueue_ns;
} notifier_entry;

// The queue is a ring buffer with a power-of-two capacity, so draining never
// moves the remaining entries.
static pthread_mutex_t notifier_mu = PTHREAD_MUTEX_INITIALIZER;
static notifier_entry* notifier_queue = NULL;
static int notifier_head = 0;
static int notifier_len = 0;
static int notifier_cap = 0;
// signaled is set once the fd has been signaled for the current non-empty
// queue, so producers write the fd at most once until the consumer drains the
// queue empty again.
static int notifier_signaled = 0;
static int notifier_read_fd = -1;
static int notifier_write_fd = -1;
static int notifier_fail_alloc_for_test = 0;

#ifndef __linux__
static int
set_nonblock_cloexec(int fd) {
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        return -1;
    }
    return fcntl(fd, F_SETFD, FD_CLOEXEC);
}
#endif

static int
open_fds(void) {
#ifdef __linux__
    int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
        return -1;
    }
    notifier_read_fd = fd;
    notifier_write_fd = fd;
#else
    int fds[2];
    if (pipe(fds) < 0) {
        return -1;
    }
    if (set_nonblock_cloexec(fds[0]) < 0 || set_nonblock_cloexec(fds[1]) < 0) {
        int saved = errno;
        close(fds[0]);
        close(fds[1]);
        errno = saved;
        return -1;
    }
    notifier_read_fd = fds[0];
    notifier_write_fd = fds[1];
#endif
    return 0;
}

int
milvus_future_notifier_init(void) {
    // Allocate up front so steady-state completions never allocate.
    notifier_entry* q = malloc(sizeof(notifier_entry) * NOTIFIER_INITIAL_CAP);
    if (q == NULL) {
        errno = ENOMEM;
        return -1;
    }
    if (open_fds() < 0) {
        int saved = errno;
        free(q);
        errno = saved;
        return -1;
    }
    pthread_mutex_lock(&notifier_mu);
    notifier_queue = q;
    notifier_cap = NOTIFIER_INITIAL_CAP;
    notifier_head = 0;
    notifier_len = 0;
    notifier_signaled = 0;
    pthread_mutex_unlock(&notifier_mu);
    return notifier_read_fd;
}

void
milvus_future_notifier_close_write_end(void) {
    // The read end is owned and closed by the Go os.File. On Linux both ends
    // are the same eventfd, so there is nothing more to close.
    pthread_mutex_lock(&notifier_mu);
    if (notifier_write_fd >= 0 && notifier_write_fd != notifier_read_fd) {
        close(notifier_write_fd);
    }
    notifier_read_fd = -1;
    notifier_write_fd = -1;
    free(notifier_queue);
    notifier_queue = NULL;
    notifier_cap = 0;
    notifier_head = 0;
    notifier_len = 0;
    pthread_mutex_unlock(&notifier_mu);
}

static void
notifier_signal(void) {
#ifdef __linux__
    uint64_t one = 1;
    while (write(notifier_write_fd, &one, sizeof(one)) < 0 && errno == EINTR) {
    }
#else
    char one = 1;
    // EAGAIN means the pipe already holds unread bytes, so the reader will
    // wake up anyway.
    while (write(notifier_write_fd, &one, 1) < 0 && errno == EINTR) {
    }
#endif
}

static int64_t
monotonic_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

// grow_locked doubles the ring buffer. It returns 0 if the memory cannot be
// allocated, leaving the queue unchanged.
static int
grow_locked(void) {
    if (notifier_fail_alloc_for_test || notifier_cap == 0 ||
        notifier_cap > INT_MAX / 2) {
        return 0;
    }
    int new_cap = notifier_cap * 2;
    notifier_entry* q = malloc(sizeof(notifier_entry) * new_cap);
    if (q == NULL) {
        return 0;
    }
    // The queue is full, so it occupies [head, cap) followed by [0, head).
    int first = notifier_cap - notifier_head;
    memcpy(q, notifier_queue + notifier_head, sizeof(notifier_entry) * first);
    memcpy(q + first, notifier_queue, sizeof(notifier_entry) * notifier_head);
    free(notifier_queue);
    notifier_queue = q;
    notifier_head = 0;
    notifier_cap = new_cap;
    return 1;
}

// enqueue_locked appends one entry. It returns 0 if the queue is full and
// cannot grow.
static int
enqueue_locked(uintptr_t token, int64_t now) {
    if (notifier_len == notifier_cap && !grow_locked()) {
        return 0;
    }
    int idx = (notifier_head + notifier_len) & (notifier_cap - 1);
    notifier_queue[idx].token = token;
    notifier_queue[idx].enqueue_ns = now;
    notifier_len++;
    return 1;
}

// notifier_push runs on the C++ thread that completes the future. It never
// enters the Go runtime unless the queue cannot grow.
static void
notifier_push(CLockedGoMutex* token) {
    int64_t now = monotonic_ns();
    pthread_mutex_lock(&notifier_mu);
    int queued = enqueue_locked((uintptr_t)token, now);
    int need_signal = queued && !notifier_signaled;
    if (need_signal) {
        notifier_signaled = 1;
    }
    pthread_mutex_unlock(&notifier_mu);

    if (!queued) {
        // Out of memory: fall back to waking the waiter through a cgo
        // callback rather than losing it or crashing the process.
        milvusFutureNotifierWakeDirect((uintptr_t)token);
        return;
    }
    if (need_signal) {
        notifier_signal();
    }
}

int
milvus_future_notifier_drain(uintptr_t* tokens,
                             int64_t* enqueue_ns,
                             int cap,
                             int64_t* now_ns) {
    pthread_mutex_lock(&notifier_mu);
    int n = notifier_len < cap ? notifier_len : cap;
    int mask = notifier_cap - 1;
    for (int i = 0; i < n; i++) {
        notifier_entry* e = &notifier_queue[(notifier_head + i) & mask];
        tokens[i] = e->token;
        enqueue_ns[i] = e->enqueue_ns;
    }
    notifier_head = (notifier_head + n) & mask;
    notifier_len -= n;
    if (notifier_len == 0) {
        notifier_signaled = 0;
    }
    pthread_mutex_unlock(&notifier_mu);
    *now_ns = monotonic_ns();
    return n;
}

int
milvus_future_register_ready_notify(CFuture* future, uintptr_t token) {
    if (future_is_ready(future)) {
        return 1;
    }
    // If the future turns ready between the check above and the registration,
    // the callback runs inline and the token goes through the queue as usual.
    future_register_ready_callback(
        future, notifier_push, (CLockedGoMutex*)token);
    return 0;
}

void
milvus_future_notifier_push_batch_for_test(const uintptr_t* tokens, int n) {
    int64_t now = monotonic_ns();
    int failed_from = n;
    pthread_mutex_lock(&notifier_mu);
    for (int i = 0; i < n; i++) {
        if (!enqueue_locked(tokens[i], now)) {
            failed_from = i;
            break;
        }
    }
    int need_signal = failed_from > 0 && !notifier_signaled;
    if (need_signal) {
        notifier_signaled = 1;
    }
    pthread_mutex_unlock(&notifier_mu);

    if (need_signal) {
        notifier_signal();
    }
    for (int i = failed_from; i < n; i++) {
        milvusFutureNotifierWakeDirect(tokens[i]);
    }
}

void
milvus_future_notifier_set_fail_alloc_for_test(int fail) {
    pthread_mutex_lock(&notifier_mu);
    notifier_fail_alloc_for_test = fail;
    pthread_mutex_unlock(&notifier_mu);
}

int
milvus_future_notifier_cap_for_test(void) {
    pthread_mutex_lock(&notifier_mu);
    int cap = notifier_cap;
    pthread_mutex_unlock(&notifier_mu);
    return cap;
}
