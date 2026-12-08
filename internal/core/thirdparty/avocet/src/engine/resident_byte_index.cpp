// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/resident_byte_index.h"
#include "avocet/inverted_types.h"
#include "base/error.h"
#include "base/query_memory.h"
#include "base/loading_memory.h"

#include "engine/byte_query.h"

namespace avocet::detail {
ByteQueryExecutor::ByteQueryExecutor(const ResidentByteIndex& index,
                                     milvus::OpContext* context,
                                     std::pmr::memory_resource* memory)
    : ByteQueryExecutor(index.View(), context, memory) {
}

namespace {
ByteDictionaryView
OpenResidentView(const PreparedByteComponents& components,
                 const ReadLease& lease,
                 const LoadConfig& config,
                 milvus::OpContext* context) {
    const auto* inlined =
        std::get_if<InlineByteDirectoryView>(&components.directory);
    const auto* sorted = std::get_if<ByteDirectoryView>(&components.directory);
    if (!std::holds_alternative<BlockTreeDirectoryView>(components.directory) &&
        !std::holds_alternative<FstDirectoryView>(components.directory) &&
        !(inlined && inlined->Kind() == DictionaryKind::InlineResident) &&
        !(sorted && sorted->Kind() == DictionaryKind::SortedResident))
        ThrowError(milvus::Unsupported,
                   "Avocet Resident loading requires a resident dictionary");

    LoadingMemoryResource loading;
    QueryMemoryResource scratch(config.max_open_scratch_bytes, &loading);
    const auto bytes = [&](size_t entry, uint64_t length) {
        // PrepareAll deliberately omits empty entries from the authorized ranges.
        return length ? lease.Bytes({entry, 0, length})
                      : std::span<const uint8_t>{};
    };
    return std::visit(
        [&](const auto& directory) -> ByteDictionaryView {
            return {bytes(0, components.metadata_bytes.size()),
                    bytes(1, directory.DictionaryBytes()),
                    bytes(2, directory.PostingBytes()),
                    directory.PositionBytes()
                        ? std::optional(bytes(3, *directory.PositionBytes()))
                        : std::nullopt,
                    static_cast<ByteKeyType>(components.metadata_bytes[13]),
                    context,
                    &scratch};
        },
        components.directory);
}
}  // namespace

ResidentByteIndex::ResidentByteIndex(PreparedByteComponents components,
                                     const LoadConfig& config,
                                     milvus::OpContext* context)
    : components_(std::move(components.pinned)),
      dictionary_(OpenResidentView(components, components_, config, context)) {
}
}  // namespace avocet::detail
