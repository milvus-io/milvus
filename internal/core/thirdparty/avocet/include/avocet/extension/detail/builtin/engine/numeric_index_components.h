// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/cached_storage.h"
#include "avocet/extension/detail/builtin/dictionary/numeric/directory_format.h"
#include "avocet/extension/detail/builtin/dictionary/inline/inline_numeric_directory.h"
#include "avocet/extension/detail/builtin/dictionary/blocktree/block_tree_directory.h"
#include <variant>

namespace avocet {
struct LoadConfig;
}

namespace avocet::detail {
using NumericDirectory = std::variant<IndexDirectoryView,
                                      BlockTreeDirectoryView,
                                      InlineNumericDirectoryView>;

// Parsing pins only metadata. The selected reader may replace it with a full lease.
struct PreparedNumericComponents {
    std::unique_ptr<CachedStorage> storage;
    ReadLease pinned;
    std::span<const uint8_t> metadata_bytes;
    NumericDirectory directory;
    uint32_t posting_crc;
};

// Validate metadata and component extents without reading payloads.
PreparedNumericComponents
PrepareNumericComponents(ComponentSource source,
                         const LoadConfig& config,
                         milvus::OpContext* context,
                         NumericKeyType expected_type);

// Borrows config/context until completion; owns source and the prepared backing.
folly::coro::Task<PreparedNumericComponents>
PrepareNumericComponentsAsync(ComponentSource source,
                              const LoadConfig& config,
                              milvus::OpContext* context,
                              NumericKeyType expected_type);

}  // namespace avocet::detail
