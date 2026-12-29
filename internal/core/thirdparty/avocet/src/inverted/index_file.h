// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>

#include "avocet/config.h"
#include "avocet/index_file.h"
#include "avocet/inverted/component.h"
#include "folly/Function.h"
#include "folly/coro/Task.h"
#include "row_validity.h"

namespace milvus {
struct OpContext;
}

namespace avocet::inverted {

LoadingResourceUsage
FileOverhead(std::string_view format);

uint64_t
WriteFile(milvus::OutputStream& output,
          milvus::OpContext* context,
          const FileKey* key,
          folly::FunctionRef<void(const ComponentSink&)> write);

Components
ReadFile(IndexFile file, milvus::OpContext* context);
folly::coro::Task<Components>
ReadFileAsync(IndexFile file, milvus::OpContext* context);

// Check the bounded directory prefix and component extents before dispatch.
IndexInfo
ReadInfo(const Components& source, milvus::OpContext* context);

folly::coro::Task<IndexInfo>
ReadInfoAsync(const Components& source, milvus::OpContext* context);

// Read and verify the optional family-owned row validity component.
std::unique_ptr<internal::RowValidity>
ReadValidity(const internal::ComponentSource& source,
             uint64_t expected_rows,
             milvus::OpContext* context);

folly::coro::Task<std::unique_ptr<internal::RowValidity>>
ReadValidityAsync(const internal::ComponentSource& source,
                  uint64_t expected_rows,
                  milvus::OpContext* context);

}  // namespace avocet::inverted
