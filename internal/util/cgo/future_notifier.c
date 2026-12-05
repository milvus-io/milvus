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
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/eventfd.h>
#endif

typedef struct {
    uintptr_t token;
    int64_t enqueue_ns;
} notifier_entry;

static pthread_mutex_t notifier_mu = PTHREAD_MUTEX_INITIALIZER;
static notifier_entry* notifier_queue = NULL;
static int notifier_len = 0;
static int notifier_cap = 0;
// signaled is set once the fd has been signaled for the current non-empty
// queue, so producers write the fd at most once until the consumer drains the
// queue empty again.
static int notifier_signaled = 0;
static int notifier_write_fd = -1;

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

int
milvus_future_notifier_init(void) {
#ifdef __linux__
    int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
        return -1;
    }
    notifier_write_fd = fd;
    return fd;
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
    notifier_write_fd = fds[1];
    return fds[0];
#endif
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

// notifier_push runs on the C++ thread that completes the future. It never
// enters the Go runtime.
static void
notifier_push(CLockedGoMutex* token) {
    int64_t now = monotonic_ns();
    pthread_mutex_lock(&notifier_mu);
    if (notifier_len == notifier_cap) {
        int new_cap = notifier_cap == 0 ? 1024 : notifier_cap * 2;
        notifier_entry* q =
            realloc(notifier_queue, sizeof(notifier_entry) * new_cap);
        if (q == NULL) {
            // Dropping a token would leave a Go goroutine blocked forever.
            abort();
        }
        notifier_queue = q;
        notifier_cap = new_cap;
    }
    notifier_queue[notifier_len].token = (uintptr_t)token;
    notifier_queue[notifier_len].enqueue_ns = now;
    notifier_len++;
    int need_signal = !notifier_signaled;
    notifier_signaled = 1;
    pthread_mutex_unlock(&notifier_mu);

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
    for (int i = 0; i < n; i++) {
        tokens[i] = notifier_queue[i].token;
        enqueue_ns[i] = notifier_queue[i].enqueue_ns;
    }
    if (n > 0) {
        memmove(notifier_queue,
                notifier_queue + n,
                sizeof(notifier_entry) * (notifier_len - n));
        notifier_len -= n;
    }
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
