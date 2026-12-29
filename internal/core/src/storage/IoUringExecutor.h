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
#include "storage/LoadPriority.h"
#include <liburing.h>
#include "folly/CancellationToken.h"
#include "folly/coro/Task.h"

namespace milvus::storage {

/** @brief Owns a native ring driven by a ScopedEventBaseThread.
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

    // Initialize once before Submit; returns negative errno from ring setup, opcode probe or eventfd registration.
    // Other initialization failures throw typed errors and are cleaned up by RAII.
    int
    Init(int (*register_eventfd)(io_uring*, int) = nullptr);

    /** @brief Submit one operation and return its CQE result, including negative errno.
     * The SQE is copied; user_data is reserved for completion tracking. Only
     * independent, single-completion operations are supported (no linking,
     * multishot or CQE suppression). Referenced buffers/fds remain caller-owned
     * and must survive until completion. Cancellation cannot release submitted I/O.
     * received_cqe distinguishes a completed close (even on error) from rejection.
     */
    folly::coro::Task<int>
    Submit(io_uring_sqe sqe,
           folly::CancellationToken token,
           LoadOrder order = {},
           bool* received_cqe = nullptr);

 private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}  // namespace milvus::storage
#endif
