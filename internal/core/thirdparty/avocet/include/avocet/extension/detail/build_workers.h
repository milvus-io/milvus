// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
#include <folly/Executor.h>
#include <folly/Function.h>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Borrow executor, callback and context until all submitted work has finished.
// At most concurrency workers including the caller; submit at most concurrency-1.
// Null executor/0/1 runs serially. Tracked
// executor callers also run serially, including aliases of an underlying pool.
// Errors request stopping remaining work and are rethrown unchanged after draining.
// Executor must still accept work at entry; a supported KeepAlive protects the batch.
void
RunBuildTasks(folly::Executor* executor,
              size_t concurrency,
              size_t count,
              folly::FunctionRef<void(size_t)> action,
              milvus::OpContext* context = nullptr);
}  // namespace avocet::detail
