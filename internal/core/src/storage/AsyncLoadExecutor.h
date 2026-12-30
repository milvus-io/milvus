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
#include "folly/Executor.h"
#include "folly/Function.h"
#include "common/LoadSchedulingPriority.h"

namespace milvus::storage {

// Process-wide pool for coroutine roots; window work uses bindings from LoadScheduling.
[[nodiscard]] folly::Executor::KeepAlive<>
GetDefaultAsyncLoadExecutor();

// Query loads include search and retrieve requests marked Urgent.
folly::Executor::KeepAlive<>
SelectAsyncLoadExecutor(folly::Executor::KeepAlive<> executor,
                        bool is_query_load);

// Startup only. Publish both foreground pools together after construction.
void
InitializeQueryLoadExecutors();

// Only publish new pools if the optional CPU policy commits before timeout.
bool
InitializeQueryLoadExecutors(folly::FunctionRef<bool()> commit);

bool
QueryLoadExecutorsEnabled() noexcept;

// Preserve the legacy High priority until both query pools are available.
LoadSchedulingPriority
RetrieveLoadPriority() noexcept;

// Blocking foreground reads run here. Vector engine callbacks stay on the caller.
// Do not synchronously wait for another task on the same pool.
folly::Executor::KeepAlive<>
GetQuerySyncExecutor();

// Count query reads with synchronous workers, even in async V2 loads.
size_t
GetQueryReadWorkerLimit();

// Only called for an active query pool under the storage resize lock.
void
ResizeQueryReadWorkers(size_t threads);

// Coroutine workers only. Query reads are counted separately.
[[nodiscard]] size_t
GetAsyncLoadWorkerLimit();

// Configures background workers without creating an unused executor. Positive values only.
// Resizes the existing pool in place; call from a configuration thread because
// shrinking may wait for running workers. Existing tasks and keep-alives survive.
void
SetAsyncLoadThreadPoolSize(int threads);

// Returns the configured background worker limit, including before first executor use.
[[nodiscard]] int
GetAsyncLoadThreadPoolSize();

// Updates existing async pools; used by the shared weight setter.
void
SetAsyncLoadExecutorWeights(std::array<size_t, 3> weights);

}  // namespace milvus::storage
