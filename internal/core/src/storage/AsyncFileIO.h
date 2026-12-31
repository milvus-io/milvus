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

#include <cstddef>
#include <span>

#include "folly/coro/Task.h"
#include "storage/LoadScheduling.h"

namespace milvus::storage {

class IoUringExecutor;

/** @brief Local file operations bound to one backend and load order.
 * Instances share the process ring or existing file workers. Keep this object,
 * paths, buffers and descriptors alive until the corresponding tasks finish.
 * Operations return the syscall result or negative errno. Open and WriteAt
 * honor cancellation until admission. SyncData and Close ignore cancellation.
 * Limit outstanding requests or bytes before allocating buffers. The ring's
 * admission limit does not bound its queue. Resume on a non-inline executor.
 * Never block a file worker waiting for another operation on the same pool.
 */
class AsyncFileIO {
 public:
    enum class Backend { Pool, IoUring };

    // An unavailable ring selects the pool before any file operation.
    AsyncFileIO(Backend backend, LoadOrder order);

    [[nodiscard]] bool
    UsingIoUring() const noexcept;

    // Newly created files have owner-only read/write permissions.
    [[nodiscard]] folly::coro::Task<int>
    Open(const char* path, int flags) const;

    // One positioned write on a non-append fd. Split buffers larger than
    // INT_MAX bytes and handle short writes. An oversized request or an
    // offset outside the off_t range returns -EOVERFLOW before submission.
    [[nodiscard]] folly::coro::Task<int>
    WriteAt(int fd, size_t offset, std::span<const std::byte> data) const;

    // Await all writes and short-write retries first. SyncData does not order them.
    [[nodiscard]] folly::coro::Task<int>
    SyncData(int fd) const;

    // Await all operations first. Close borrows the fd variable by reference.
    // Keep it alive and do not access or reuse it from task creation until
    // completion. Both backends set fd to -1 on the worker before close(2),
    // even if the syscall fails.
    [[nodiscard]] folly::coro::Task<int>
    Close(int& fd) const;

 private:
    LoadOrder order_;
#ifdef __linux__
    IoUringExecutor* ring_{nullptr};
#endif
};

}  // namespace milvus::storage
