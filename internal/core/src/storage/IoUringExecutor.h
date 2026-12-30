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
#include <functional>
#include <memory>
#include "storage/LoadScheduling.h"
#include <liburing.h>
#include "folly/coro/Task.h"

namespace milvus::storage {

/** @brief Schedules file I/O on a dedicated Folly IoUringBackend thread.
 * Callers must finish all Submit tasks before destroying the executor
 * outside the event thread.
 */
class IoUringExecutor {
 public:
    // Returns nullptr if the kernel, Folly backend or startup polls are
    // unavailable. Other failures throw a SegcoreError.
    [[nodiscard]] static std::unique_ptr<IoUringExecutor>
    TryCreate();

    ~IoUringExecutor();

    IoUringExecutor(const IoUringExecutor&) = delete;
    IoUringExecutor&
    operator=(const IoUringExecutor&) = delete;
    IoUringExecutor(IoUringExecutor&&) = delete;
    IoUringExecutor&
    operator=(IoUringExecutor&&) = delete;

    // Linux encodes IOPRIO_CLASS_IDLE (3) in bits 15:13. Older userspace
    // headers do not provide linux/ioprio.h.
    static constexpr uint16_t kIdleIoPriority = 3U << 13;

    // Each ring applies the shared limit independently on its next batch.
    // Existing requests drain normally. Values outside [1, 128] restore 64.
    static void
    SetMaxInflight(uint64_t limit) noexcept;

    struct Result {
        // Same convention as io_uring_cqe::res, including negative errno.
        int res;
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
     * and must survive until completion. The task inherits the caller's
     * cancellation token. Cancellation through admission returns
     * {-ECANCELED, false}. After admission the task waits for its CQE
     * even if cancelled. There is no executor-level submission timeout.
     */
    folly::coro::Task<Result>
    Submit(io_uring_sqe sqe, LoadOrder order = {});

 private:
    friend class IoUringExecutorTest;
    void
    SetPrepareHookForTest(std::function<void(io_uring_sqe&)> hook);

    IoUringExecutor();

    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}  // namespace milvus::storage
#endif
