// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/byte_index_components.h"
#include "base/error.h"
#include "avocet/inverted_types.h"
#include "base/context.h"
#include "storage/query_batch.h"
#include <array>
#include "folly/coro/BlockingWait.h"

namespace avocet::detail {

namespace {
template <bool Async>
folly::coro::Task<PreparedByteComponents>
PrepareComponents(ComponentSource source,
                  const LoadConfig& config,
                  milvus::OpContext* context,
                  ByteKeyType expected_type) {
    CheckCancelled(context);
    if (config.max_batch_bytes < kSliceBytes)
        ThrowError(
            milvus::UnexpectedError,
            "Avocet query batch limit must hold at least one 1 MiB slice");
    if (!config.max_range_terms_per_batch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet range term batch limit must be nonzero");

    const ByteRange metadata{0, 0, source.index_directory.length};
    if (metadata.length < kDirectoryBaseHeaderBytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet index directory header is truncated");

    const auto dictionary_size = source.dictionary.length,
               posting_size = source.postings.length;
    const auto posting_crc = source.postings.crc32c;
    const auto position_size = source.positions
                                   ? std::optional(source.positions->length)
                                   : std::nullopt;

    std::vector<CachedEntry> entries;
    entries.reserve(source.positions ? 4 : 3);
    entries.push_back({std::move(source.index_directory), false});
    entries.push_back({std::move(source.dictionary), true});
    entries.push_back({std::move(source.postings), true});
    if (source.positions)
        entries.push_back({std::move(*source.positions), true});
    auto storage = std::make_unique<CachedStorage>(std::move(entries),
                                                   config.backing,
                                                   config.local_directory,
                                                   kSliceBytes,
                                                   config.read_executor,
                                                   config.local_file_io);

    const std::array ranges{metadata};
    const auto prepare_metadata = [&]() -> folly::coro::Task<ReadLease> {
        if constexpr (Async)
            co_return co_await storage->PrepareAsync(
                ranges, UINT64_MAX, context);
        else
            co_return storage->Prepare(ranges, UINT64_MAX, context);
    };

    // Reject incompatible metadata before any dictionary or posting payload is read.
    auto lease = co_await prepare_metadata();
    const auto bytes = lease.Bytes(metadata);
    auto directory = ReadByteDirectory(bytes, expected_type, context);
    std::visit(
        [&](const auto& d) {
            if (d.DictionaryBytes() != dictionary_size ||
                d.PostingBytes() != posting_size ||
                d.PositionBytes() != position_size)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet component lengths disagree with the index "
                           "directory");
        },
        directory);
    CheckCancelled(context);

    co_return PreparedByteComponents{std::move(storage),
                                     std::move(lease),
                                     bytes,
                                     std::move(directory),
                                     posting_crc};
}

}  // namespace

PreparedByteComponents
PrepareByteComponents(ComponentSource source,
                      const LoadConfig& config,
                      milvus::OpContext* context,
                      ByteKeyType expected_type) {
    return folly::coro::blockingWait(PrepareComponents<false>(
        std::move(source), config, context, expected_type));
}

folly::coro::Task<PreparedByteComponents>
PrepareByteComponentsAsync(ComponentSource source,
                           const LoadConfig& config,
                           milvus::OpContext* context,
                           ByteKeyType expected_type) {
    return PrepareComponents<true>(
        std::move(source), config, context, expected_type);
}

}  // namespace avocet::detail
