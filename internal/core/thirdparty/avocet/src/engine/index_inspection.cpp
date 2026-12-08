// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/bytes/byte_directory.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "avocet/inverted_types.h"
#include "engine/legacy_index_format.h"
#include "avocet/extension/index_header.h"

#include <algorithm>
#include <array>
#include "dictionary/blocktree/block_tree_directory.h"
#include "dictionary/fst/fst_directory.h"
#include "base/context.h"
#include "storage/entry_reader.h"
#include "folly/coro/BlockingWait.h"
#include "dictionary/numeric/directory_format.h"
#include "dictionary/inline/inline_numeric_directory.h"
#include "dictionary/inline/inline_byte_directory.h"

namespace avocet {
namespace {
// Share bounds and format validation; only the prefix I/O method differs.
template <bool Async>
folly::coro::Task<InvertedIndexInfo>
InspectImpl(ComponentSource source, milvus::OpContext* context) {
    using namespace detail;

    using byte_codec::Read;

    CheckCancelled(context);
    const EntryReader directory(source.index_directory);
    const EntryReader dictionary(source.dictionary);
    const EntryReader postings(source.postings);
    const auto position_bytes =
        source.positions ? std::optional(EntryReader(*source.positions).Size())
                         : std::nullopt;

    std::array<uint8_t, kByteDirectoryHeaderBytes + 8> header{};
    const auto bytes = std::span(header).first(
        std::min<uint64_t>(directory.Size(), header.size()));

    // One bounded prefix avoids decrypting the same host slice twice.
    if constexpr (Async)
        co_await directory.ReadAtAsync(0, bytes, context);
    else
        directory.ReadAt(0, bytes, context);

    if (extension::IsIndexHeader(bytes)) {
        const auto size = extension::IndexHeaderSize(bytes);
        if (size > directory.Size())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet index envelope is truncated");
        std::vector<uint8_t> envelope(size);
        std::copy(bytes.begin(), bytes.end(), envelope.begin());
        const auto remaining = std::span(envelope).subspan(bytes.size());
        if constexpr (Async)
            co_await directory.ReadAtAsync(bytes.size(), remaining, context);
        else
            directory.ReadAt(bytes.size(), remaining, context);
        auto decoded = extension::DecodeIndexHeader(envelope);
        if (decoded.backend_metadata_bytes != directory.Size() - size ||
            decoded.dictionary_bytes != dictionary.Size() ||
            decoded.posting_bytes != postings.Size() ||
            decoded.position_bytes != position_bytes)
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet index envelope disagrees with component extents");
        CheckCancelled(context);
        co_return std::move(decoded.index);
    }

    const auto kind = ValidateDirectoryHeader(bytes, 8, std::nullopt);
    const auto key = Read(bytes, 13, 1);
    const bool numeric = KnownKeyType(static_cast<NumericKeyType>(key));
    if (!numeric && key != static_cast<uint8_t>(ByteKeyType::Bytes) &&
        key != static_cast<uint8_t>(ByteKeyType::Utf8))
        ThrowError(milvus::Unsupported,
                   "Avocet directory key type is unsupported");

    // Numeric sorted v2+ have an upper bound; even byte-key versions add positions.
    const auto version = Read(bytes, 8, 4);
    const bool positioned =
        (version == 2 || version == 4 || version == 6 || version == 8) &&
        !(numeric && IsSortedDictionary(kind));
    if (positioned && key != static_cast<uint8_t>(ByteKeyType::Utf8))
        ThrowError(milvus::Unsupported,
                   "Avocet positioned format requires Utf8 keys");

    const auto encoded_size =
        IsInlineDictionary(kind)
            ? (numeric ? InlineNumericDirectoryEncodedSize(bytes)
                       : InlineByteDirectoryEncodedSize(bytes))
        : kind == DictionaryKind::Fst ? FstDirectoryEncodedSize(bytes)
        : kind == DictionaryKind::BlockTree
            ? BlockTreeDirectoryEncodedSize(bytes)
        : numeric ? DirectoryEncodedSize(bytes)
                  : ByteDirectoryEncodedSize(bytes);
    const auto documents = Read(bytes, 16, 8);
    if (encoded_size != directory.Size() || documents > (uint64_t{1} << 32) ||
        Read(bytes, 32, 8) != dictionary.Size() ||
        Read(bytes, 40, 8) != postings.Size() ||
        positioned != position_bytes.has_value() ||
        (positioned &&
         Read(bytes,
              IsInlineDictionary(kind)      ? kDirectoryBaseHeaderBytes
              : kind == DictionaryKind::Fst ? kFstDirectoryHeaderBytes
              : kind == DictionaryKind::BlockTree
                  ? kBlockTreeDirectoryHeaderBytes
                  : kByteDirectoryHeaderBytes,
              8) != *position_bytes))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet header disagrees with component extents or document "
                   "domain");

    CheckCancelled(context);
    InvertedIndexInfo info{LegacyMode(kind), documents, {}, {}, {}};
    for (const auto& format : kLegacyDictionaryFormats) {
        if (format.kind == kind && format.numeric == numeric) {
            info.dictionary_format = {std::string(format.id),
                                      static_cast<uint32_t>(version)};
            break;
        }
    }
    info.posting_format = {
        std::string(positioned ? kLegacyPositionedPostingFormat
                               : kLegacyPostingFormat),
        1};
    if (positioned)
        info.position_format =
            ComponentFormat{std::string(kLegacyPositionFormat), 1};
    co_return info;
}
}  // namespace

InvertedIndexInfo
InspectInvertedIndex(const ComponentSource& source,
                     milvus::OpContext* context) {
    return folly::coro::blockingWait(InspectImpl<false>(source, context));
}

folly::coro::Task<InvertedIndexInfo>
InspectInvertedIndexAsync(ComponentSource source, milvus::OpContext* context) {
    return InspectImpl<true>(std::move(source), context);
}
}  // namespace avocet
