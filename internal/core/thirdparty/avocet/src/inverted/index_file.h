// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/index_file.h"
#include "avocet/config.h"
#include "avocet/inverted/backend.h"
#include "folly/Function.h"
#include "folly/coro/Task.h"

namespace milvus {
struct OpContext;
}

namespace avocet::inverted::internal {

LoadingResourceUsage
FileOverhead(std::string_view format);

uint64_t
WriteFile(milvus::OutputStream& output,
          milvus::OpContext* context,
          const FileKey* key,
          folly::FunctionRef<void(const ComponentWriter&)> write);

Components
ReadFile(IndexFile file, milvus::OpContext* context);
folly::coro::Task<Components>
ReadFileAsync(IndexFile file, milvus::OpContext* context);

// Check the bounded directory prefix and component extents before dispatch.
InvertedIndexInfo
ReadInfo(const Components& source, milvus::OpContext* context);

folly::coro::Task<InvertedIndexInfo>
ReadInfoAsync(Components source, milvus::OpContext* context);

}  // namespace avocet::inverted::internal
