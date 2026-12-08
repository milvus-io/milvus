// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/resident_numeric_index.h"
#include "avocet/inverted_types.h"
#include "base/error.h"
#include "base/query_memory.h"
#include "base/loading_memory.h"

namespace avocet::detail {
namespace {
NumericBlockTreeView
OpenView(const PreparedNumericComponents& components,
         const ReadLease& lease,
         const LoadConfig& config,
         milvus::OpContext* context) {
    if (!std::holds_alternative<BlockTreeDirectoryView>(components.directory))
        ThrowError(milvus::Unsupported,
                   "Avocet Resident loading requires a BlockTree dictionary");

    const auto& directory =
        std::get<BlockTreeDirectoryView>(components.directory);
    LoadingMemoryResource loading;
    QueryMemoryResource scratch(config.max_open_scratch_bytes, &loading);
    const auto bytes = [&](size_t entry, uint64_t length) {
        return length ? lease.Bytes({entry, 0, length})
                      : std::span<const uint8_t>{};
    };
    return {bytes(0, components.metadata_bytes.size()),
            bytes(1, directory.DictionaryBytes()),
            bytes(2, directory.PostingBytes()),
            std::get<NumericKeyType>(directory.KeyType()),
            context,
            &scratch};
}
}  // namespace

ResidentNumericIndex::ResidentNumericIndex(PreparedNumericComponents components,
                                           const LoadConfig& config,
                                           milvus::OpContext* context)
    : components_(std::move(components.pinned)),
      dictionary_(OpenView(components, components_, config, context)) {
}
}  // namespace avocet::detail
