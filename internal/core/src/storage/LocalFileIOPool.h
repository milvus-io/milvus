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

#include <array>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>

#include "folly/Executor.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/coro/Task.h"
#include "pb/common.pb.h"
#include "storage/AsyncFileIO.h"

namespace milvus::storage {

// Runs one blocking local-file phase and drains it even if the caller cancels.
// Acquires an executor only for this phase; callers check cancellation before
// submitting new work. The disabled pool uses the selected async executor.
folly::coro::Task<void>
RunLocalFileIOAsync(folly::coro::Task<void> operation,
                    proto::common::LoadPriority priority);

folly::coro::Task<void>
RunLocalFileIOAsync(std::function<void()> operation,
                    proto::common::LoadPriority priority);

// Empty keeps native finalization on the current loading executor.
[[nodiscard]] folly::Executor::KeepAlive<>
GetLocalFileWriteExecutor(AsyncFileIO::Backend backend);

// Reuse the backend selected before staging, including on failure cleanup.
folly::coro::Task<void>
RunLocalFileWriteAsync(folly::coro::Task<void> operation,
                       proto::common::LoadPriority priority,
                       AsyncFileIO::Backend backend);

folly::coro::Task<void>
RunLocalFileWriteAsync(std::function<void()> operation,
                       proto::common::LoadPriority priority,
                       AsyncFileIO::Backend backend);

// Owns the dedicated executor used for blocking local-file finalization.
// A CPUThreadPoolExecutor is used intentionally because these tasks perform
// blocking syscalls. Native io_uring writes bypass this executor.
class LocalFileIOPool {
 public:
    // Returns the process-wide local-file executor.
    [[nodiscard]] static LocalFileIOPool&
    GetInstance();

    // Sets worker concurrency. Zero disables the dedicated executor.
    void
    Configure(int worker_count);

    // Updates scheduling weights only on an active executor, without creating it.
    void
    SetSchedulingWeights(std::array<size_t, 3> weights);

    // Returns an empty token when the dedicated executor is disabled.
    [[nodiscard]] folly::Executor::KeepAlive<>
    GetExecutor() const;

    // Snapshot of executor workers; zero when the dedicated pool is disabled.
    [[nodiscard]] size_t
    GetWorkerCount() const;

    LocalFileIOPool(const LocalFileIOPool&) = delete;
    LocalFileIOPool&
    operator=(const LocalFileIOPool&) = delete;

    ~LocalFileIOPool();

 private:
    LocalFileIOPool() = default;

    using Executor = folly::CPUThreadPoolExecutor;

    std::mutex configure_mutex_;
    mutable std::mutex executor_mutex_;
    std::shared_ptr<Executor> executor_;
};

}  // namespace milvus::storage
