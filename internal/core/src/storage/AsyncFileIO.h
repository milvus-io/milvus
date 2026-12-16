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
#include <memory>

#include "folly/CancellationToken.h"
#include "folly/coro/Task.h"
#include "folly/fibers/Semaphore.h"

struct io_uring;

namespace milvus::storage::io {
enum class Priority;
}

namespace milvus::storage {

class IoUringExecutor;

/** @brief Owns the process-wide io_uring completion thread and request window.
 * Callers must drain their tasks before destroying file descriptors or buffers.
 * Unsupported platforms or unavailable kernels use the blocking local executor.
 */
class AsyncFileIO {
 public:
    enum class Backend { Pool, IoUring };

    // Configuration affects new writers; existing writers retain their backend.
    static void
    SetBackend(Backend backend) noexcept;
    static Backend
    GetBackend() noexcept;

    // Applies to LOW SQEs prepared after the setting changes.
    static void
    SetLowPriorityIdle(bool enabled) noexcept;

    static AsyncFileIO&
    GetInstance(Backend backend);

    // Reports the backend selected once at initialization, for diagnostics.
    bool
    UsingIoUring() const noexcept;

    // Performs one write, returning bytes written or negative errno. Waits for
    // submitted I/O even after cancellation. Borrows fd/data until completion.
    // Pre-submission cancellation throws FollyCancel or OperationCancelled;
    // submitted requests always report their actual CQE result.
    // Linux SQEs use BE 2/4 for HIGH/MIDDLE and IDLE (or zero when disabled) for LOW.
    folly::coro::Task<int>
    Write(int fd,
          const void* data,
          size_t bytes,
          size_t offset,
          io::Priority priority,
          folly::CancellationToken token);

    ~AsyncFileIO();

 private:
    friend class AsyncFileIOTestAccessor;
    explicit AsyncFileIO(bool enable_io_uring,
                         int (*submit)(io_uring*) = nullptr,
                         int (*register_eventfd)(io_uring*, int) = nullptr);

    static constexpr size_t kMaxRequests = 64;
    // Includes queued, submitted and not-yet-resumed requests.
    folly::fibers::Semaphore requests_{kMaxRequests};
#ifdef __linux__
    std::unique_ptr<IoUringExecutor> ring_;
#endif
};

}  // namespace milvus::storage
