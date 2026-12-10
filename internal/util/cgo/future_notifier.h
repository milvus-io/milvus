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

#pragma once

#include <stdint.h>

#include "futures/future_c.h"

// The future ready notifier delivers cgo future completions to Go without
// calling back into the Go runtime from a C++ thread.
//
// A C++ thread that completes a future pushes the waiter's token into a
// process-wide queue and signals an eventfd (a non-blocking pipe on non-Linux
// platforms). A single Go goroutine waits on that fd through the Go netpoller,
// drains the queue and wakes the waiters from ordinary Go context.

// milvus_future_notifier_init allocates the queue, creates the notifier fd and
// returns its read end, or -1 with errno set on failure. It must be called
// once.
int
milvus_future_notifier_init(void);

// milvus_future_notifier_close_write_end releases the write end and the queue
// after the caller has closed the read end returned by
// milvus_future_notifier_init. Only used when the notifier is abandoned at
// startup.
void
milvus_future_notifier_close_write_end(void);

// milvus_future_notifier_drain moves up to cap queued tokens into tokens, with
// the CLOCK_MONOTONIC time each was queued into enqueue_ns, and returns how
// many were moved. now_ns receives the CLOCK_MONOTONIC time of the drain.
int
milvus_future_notifier_drain(uintptr_t* tokens,
                             int64_t* enqueue_ns,
                             int cap,
                             int64_t* now_ns);

// milvus_future_register_ready_notify registers token to be pushed into the
// notifier queue once the future is ready. It returns 1 without registering if
// the future is already ready, 0 otherwise.
int
milvus_future_register_ready_notify(CFuture* future, uintptr_t token);

// Test hooks.
void
milvus_future_notifier_push_batch_for_test(const uintptr_t* tokens, int n);

void
milvus_future_notifier_set_fail_alloc_for_test(int fail);

int
milvus_future_notifier_cap_for_test(void);
