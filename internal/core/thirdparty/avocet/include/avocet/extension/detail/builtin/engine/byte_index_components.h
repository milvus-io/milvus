// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/dictionary/byte_directory_variant.h"
#include "avocet/extension/cached_storage.h"

namespace avocet {
struct LoadConfig;
}

namespace avocet::detail {
// Parsing pins only metadata. The selected reader may replace it with a full lease.
struct PreparedByteComponents {
    std::unique_ptr<CachedStorage> storage;
    ReadLease pinned;
    std::span<const uint8_t> metadata_bytes;
    ByteDirectory directory;
    uint32_t posting_crc;
};

// Validate metadata and component extents without reading payloads.
PreparedByteComponents
PrepareByteComponents(ComponentSource source,
                      const LoadConfig& config,
                      milvus::OpContext* context,
                      ByteKeyType expected_type);

// Borrows config/context until completion; owns source and the prepared backing.
folly::coro::Task<PreparedByteComponents>
PrepareByteComponentsAsync(ComponentSource source,
                           const LoadConfig& config,
                           milvus::OpContext* context,
                           ByteKeyType expected_type);

}  // namespace avocet::detail
