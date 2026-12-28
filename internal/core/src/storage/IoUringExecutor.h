// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#ifdef __linux__
#include <cstdint>
#include <memory>
#include "storage/LoadScheduling.h"
#include <liburing.h>
#include "folly/CancellationToken.h"
#include "folly/coro/Task.h"

namespace milvus::storage {

/** @brief Owns a native ring driven by a dedicated EventBase thread.
 * Callers must finish all Submit tasks before destroying the executor
 * outside the event thread.
 */
class IoUringExecutor {
 public:
    explicit IoUringExecutor(int (*submit)(io_uring*) = nullptr);
    ~IoUringExecutor();

    // The next batch uses the new process-wide limit. Existing requests drain
    // normally. Values outside [1, 128] restore the default of 64.
    static void
    SetMaxInflight(uint64_t limit) noexcept;

    // Call once and require success before Submit. Ring setup, opcode probe
    // and eventfd registration return negative errno on failure. Local resource
    // failures throw. Destroy the executor if initialization fails. The supplied
    // registration function also runs when the ring is rebuilt.
    int
    Init(int (*register_eventfd)(io_uring*, int) = nullptr);

    struct Result {
        int value;
        // True for a kernel completion, including errors. This alone cannot
        // establish whether a close removed the descriptor.
        bool received_cqe;
    };

    /** @brief Submit one operation and return its result, including negative errno.
     * Use a non-inline executor that runs continuations off the ring thread.
     * An inline continuation that waits synchronously for another request
     * on this ring can deadlock.
     *
     * SetMaxInflight() limits admitted operations. The wait queue is unbounded.
     * Limit outstanding requests or bytes before allocating buffers and
     * submitting work.
     *
     * Start with a zero-initialized SQE. Leave flags clear and user_data to
     * the executor. Unsupported entries return {-EINVAL, false} before
     * enqueueing. Referenced buffers and fds remain caller-owned
     * and must survive until completion. Cancellation observed through batch
     * admission returns {-ECANCELED, false}. After admission the request drains
     * even if the kernel has not yet accepted it. A submission timeout returns
     * {-EAGAIN, false}. New requests can rebuild the ring after it drains.
     */
    folly::coro::Task<Result>
    Submit(io_uring_sqe sqe,
           folly::CancellationToken token,
           LoadOrder order = {});

 private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}  // namespace milvus::storage
#endif
