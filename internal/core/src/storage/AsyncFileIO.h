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
#include <optional>
#include "storage/LoadPriority.h"

#include "folly/CancellationToken.h"
#include "folly/coro/Task.h"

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
    using Backend = LocalFileBackend;

    // A load snapshots the backend once for all files, including failure cleanup.
    static void
    SetBackend(Backend backend) noexcept;
    static Backend
    GetBackend() noexcept;
    static LocalFileWriteContext
    CaptureWriteContext(const folly::Executor* executor,
                        const OpContext* context,
                        proto::common::LoadPriority priority) noexcept;

    // Applies to LOW SQEs prepared after the setting changes.
    static void
    SetLowPriorityIdle(bool enabled) noexcept;

    static AsyncFileIO&
    GetInstance(Backend backend);

    // Reports the backend selected once at initialization, for diagnostics.
    bool
    UsingIoUring() const noexcept;

    // Pool lifecycle calls run inline on the selected worker.
    // Results are syscall values or -errno.
    folly::coro::Task<int>
    Open(const char* path, int flags, LoadOrder order);

    // Native writeback ignores cancellation. Keep fd open through completion.
    // FileHandle guards the calling thread's priority for pool syncs.
    folly::coro::Task<int>
    SyncData(int fd, LoadOrder order);

    // Never cancellable. Invalidates fd once close has run, even on error.
    folly::coro::Task<int>
    Close(int& fd, LoadOrder order);

    // Performs one write, returning bytes written or negative errno. Waits for
    // submitted I/O even after cancellation. Borrows fd/data until completion.
    // Pre-submission cancellation throws FollyCancel or OperationCancelled;
    // submitted requests always report their actual CQE result.
    // Only LOW writes can override the default SQE priority with IDLE.
    folly::coro::Task<int>
    Write(int fd,
          const void* data,
          size_t bytes,
          size_t offset,
          io::Priority priority,
          folly::CancellationToken token,
          std::optional<LoadOrder> order = std::nullopt);

    ~AsyncFileIO();

 private:
    friend class AsyncFileIOTestAccessor;
    explicit AsyncFileIO(bool enable_io_uring,
                         int (*submit)(io_uring*) = nullptr,
                         int (*register_eventfd)(io_uring*, int) = nullptr);

#ifdef __linux__
    std::unique_ptr<IoUringExecutor> ring_;
#endif
};

}  // namespace milvus::storage
