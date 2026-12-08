// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/numeric_index_components.h"
#include "base/error.h"
#include "avocet/inverted_types.h"
#include "base/context.h"
#include "storage/query_batch.h"
#include <array>
#include "folly/coro/BlockingWait.h"

namespace avocet::detail {

namespace {
template <bool Async>
folly::coro::Task<PreparedNumericComponents>
PrepareComponents(ComponentSource source,
                  const LoadConfig& config,
                  milvus::OpContext* context,
                  NumericKeyType expected_type) {
    CheckCancelled(context);
    if (source.positions)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet numeric index cannot contain a positions component");
    if (config.max_batch_bytes < kSliceBytes)
        ThrowError(
            milvus::UnexpectedError,
            "Avocet query batch limit must hold at least one 1 MiB slice");
    if (!config.max_range_terms_per_batch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet range term batch limit must be nonzero");

    const ByteRange metadata{0, 0, source.index_directory.length};
    if (metadata.length < kIndexDirectoryHeaderBytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet index directory header is truncated");

    const auto dictionary_size = source.dictionary.length,
               posting_size = source.postings.length;
    const auto posting_crc = source.postings.crc32c;

    std::vector<CachedEntry> entries;
    entries.reserve(3);
    entries.push_back({std::move(source.index_directory), false});
    entries.push_back({std::move(source.dictionary), true});
    entries.push_back({std::move(source.postings), true});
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

    // Validate type and component lengths before admitting resident payloads.
    auto lease = co_await prepare_metadata();
    const auto bytes = lease.Bytes(metadata);
    const auto kind = ValidateDirectoryHeader(bytes, 4, std::nullopt);
    NumericDirectory directory =
        kind == DictionaryKind::BlockTree
            ? NumericDirectory{BlockTreeDirectoryView(bytes, context)}
        : IsInlineDictionary(kind)
            ? NumericDirectory{InlineNumericDirectoryView(bytes, context)}
            : NumericDirectory{IndexDirectoryView(bytes, context)};
    std::visit(
        [&](const auto& d) {
            NumericKeyType type;
            if constexpr (std::same_as<std::decay_t<decltype(d)>,
                                       BlockTreeDirectoryView>) {
                const auto stored = d.KeyType();
                const auto* numeric = std::get_if<NumericKeyType>(&stored);
                if (!numeric)
                    ThrowError(
                        milvus::Unsupported,
                        "Avocet numeric directory key type is unsupported");
                type = *numeric;
            } else
                type = d.KeyType();
            if (type != expected_type)
                ThrowError(
                    milvus::UnexpectedError,
                    "Avocet stored key type differs from requested engine "
                    "type");
            if (d.DictionaryBytes() != dictionary_size ||
                d.PostingBytes() != posting_size)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet component lengths disagree with the index "
                           "directory");
        },
        directory);
    CheckCancelled(context);

    co_return PreparedNumericComponents{std::move(storage),
                                        std::move(lease),
                                        bytes,
                                        std::move(directory),
                                        posting_crc};
}

}  // namespace

PreparedNumericComponents
PrepareNumericComponents(ComponentSource source,
                         const LoadConfig& config,
                         milvus::OpContext* context,
                         NumericKeyType expected_type) {
    return folly::coro::blockingWait(PrepareComponents<false>(
        std::move(source), config, context, expected_type));
}

folly::coro::Task<PreparedNumericComponents>
PrepareNumericComponentsAsync(ComponentSource source,
                              const LoadConfig& config,
                              milvus::OpContext* context,
                              NumericKeyType expected_type) {
    return PrepareComponents<true>(
        std::move(source), config, context, expected_type);
}

}  // namespace avocet::detail
