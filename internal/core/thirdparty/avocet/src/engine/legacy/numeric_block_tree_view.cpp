// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/legacy/numeric_block_tree_view.h"
#include "base/error.h"
#include "query/query_bitmap.h"
#include <algorithm>

#include "engine/int64_query.h"
#include "query/numeric_query_source_impl.h"

namespace avocet::detail {
Int64QueryExecutor::Int64QueryExecutor(const NumericBlockTreeView& index,
                                       milvus::OpContext* context,
                                       std::pmr::memory_resource* memory)
    : Int64QueryExecutor(NumericQuerySource::Bind(index), context, memory) {
}

namespace {

BlockTreeDirectoryView
ReadDirectory(std::span<const uint8_t> metadata,
              size_t dictionary_bytes,
              size_t posting_bytes,
              NumericKeyType expected_type,
              milvus::OpContext* context,
              std::pmr::memory_resource* scratch) {
    CheckCancelled(context);
    if (!scratch || !KnownKeyType(expected_type))
        ThrowError(milvus::UnexpectedError,
                   "Avocet numeric view type or scratch is invalid");

    ValidateDirectoryHeader(metadata, 3, DictionaryKind::BlockTree);
    if (metadata[13] != static_cast<uint8_t>(expected_type))
        ThrowError(milvus::Unsupported,
                   "Avocet stored key type differs from numeric query type");

    const BlockTreeDirectoryView directory(metadata, context);
    if (directory.DictionaryBytes() != dictionary_bytes ||
        directory.PostingBytes() != posting_bytes || directory.PositionBytes())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet numeric component extents or positions are invalid");
    return directory;
}

std::string_view
KeyBytes(const EncodedInt64& key, size_t width = 8) noexcept {
    return {reinterpret_cast<const char*>(key.data()), width};
}
}  // namespace

NumericBlockTreeView::NumericBlockTreeView(std::span<const uint8_t> metadata,
                                           std::span<const uint8_t> dictionary,
                                           std::span<const uint8_t> postings,
                                           NumericKeyType expected_type,
                                           milvus::OpContext* context,
                                           std::pmr::memory_resource* scratch)
    : directory_(ReadDirectory(metadata,
                               dictionary.size(),
                               postings.size(),
                               expected_type,
                               context,
                               scratch)),
      tree_(dictionary,
            directory_.RootOffset(),
            directory_.TermsIndex(),
            {directory_.DocumentCount(), postings.size(), {}},
            context,
            scratch,
            [expected_type, narrow = directory_.NarrowNumericKeys()](
                std::string_view prefix, std::string_view suffix) {
                EncodedInt64 key;
                const auto width =
                    narrow ? NumericKeyBytes(expected_type) : key.size();
                if (prefix.size() > width ||
                    suffix.size() != width - prefix.size())
                    ThrowError(milvus::DataFormatBroken,
                               "Avocet numeric tree key width differs from its "
                               "directory");

                const auto end =
                    std::copy(prefix.begin(), prefix.end(), key.begin());
                std::copy(suffix.begin(), suffix.end(), end);
                if (narrow)
                    (void)DecodeNumericKey(std::span(key).first(width),
                                           expected_type);
                else if (!KeyInDomain(DecodeInt64(key), expected_type))
                    ThrowError(
                        milvus::DataFormatBroken,
                        "Avocet numeric tree key is outside its logical type");
            }),
      postings_(postings) {
    if (tree_.TermCount() != TermCount())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet numeric tree term count differs from directory");
    CheckCancelled(context);
}

void
NumericBlockTreeView::ValidateBitmap(std::span<uint64_t> bitmap,
                                     milvus::OpContext* context) const {
    CheckCancelled(context);
    if (bitmap.size() != DocumentCount() / 64 + (DocumentCount() % 64 != 0))
        ThrowError(
            milvus::UnexpectedError,
            "Avocet numeric union bitmap size differs from document domain");
}

void
NumericBlockTreeView::AddTerm(const DictionaryTerm& term,
                              std::span<uint64_t> bitmap,
                              milvus::OpContext* context) const {
    const auto resolved = ResolveBlockTreeTerm(term.key,
                                               term.metadata,
                                               DocumentCount(),
                                               postings_,
                                               std::nullopt,
                                               context);
    if (resolved.document_frequency == 1)
        bitmap[resolved.max_docid / 64] |= uint64_t{1}
                                           << (resolved.max_docid % 64);
    else {
        PostingCursor cursor(
            postings_.subspan(resolved.posting.offset, resolved.posting.length),
            resolved.document_frequency,
            resolved.max_docid,
            std::nullopt,
            context);
        AddPosting(cursor, bitmap, context);
    }
}

template <NumericKey Key>
void
NumericBlockTreeView::Union(std::span<const Key> keys,
                            std::span<uint64_t> bitmap,
                            milvus::OpContext* context) const {
    ValidateBitmap(bitmap, context);
    const bool narrow = directory_.NarrowNumericKeys();
    const auto type = KeyType();
    const auto width = narrow ? NumericKeyBytes(type) : 8;
    for (const auto key : keys) {
        const auto ordered = ToOrderKey(key);
        if (narrow && type != KeyTypeFor<Key>() && !KeyInDomain(ordered, type))
            continue;
        const auto encoded =
            narrow ? EncodeNumericKey(ordered, type) : EncodeInt64(ordered);
        const auto bytes = KeyBytes(encoded, width);
        if (const auto term = tree_.Find(bytes, context))
            AddTerm({bytes, *term}, bitmap, context);
    }
    CheckCancelled(context);
}

void
NumericBlockTreeView::UnionRange(const avocet::Range<int64_t>& range,
                                 std::span<uint64_t> bitmap,
                                 milvus::OpContext* context,
                                 std::pmr::memory_resource* scratch) const {
    ValidateBitmap(bitmap, context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet numeric range scratch is null");

    EncodedInt64 lower{}, upper{};
    avocet::Range<std::string_view> encoded;
    const bool narrow = directory_.NarrowNumericKeys();
    const auto type = KeyType();
    const auto width = narrow ? NumericKeyBytes(type) : 8;
    if (range.lower) {
        const auto value = narrow ? RoundNumericKey(range.lower->value, type)
                                  : range.lower->value;
        lower = narrow ? EncodeNumericKey(value, type) : EncodeInt64(value);
        encoded.lower = avocet::RangeBound<std::string_view>{
            KeyBytes(lower, width),
            value > range.lower->value ||
                (value == range.lower->value && range.lower->inclusive)};
    }
    if (range.upper) {
        const auto value = narrow ? RoundNumericKey(range.upper->value, type)
                                  : range.upper->value;
        upper = narrow ? EncodeNumericKey(value, type) : EncodeInt64(value);
        encoded.upper = avocet::RangeBound<std::string_view>{
            KeyBytes(upper, width),
            value < range.upper->value ||
                (value == range.upper->value && range.upper->inclusive)};
    }

    auto cursor = tree_.Select(encoded, context, scratch);
    while (const auto term = cursor.Next()) AddTerm(*term, bitmap, context);
    CheckCancelled(context);
}

template void
NumericBlockTreeView::Union<bool>(std::span<const bool>,
                                  std::span<uint64_t>,
                                  milvus::OpContext*) const;
template void
NumericBlockTreeView::Union<int8_t>(std::span<const int8_t>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*) const;
template void
NumericBlockTreeView::Union<int16_t>(std::span<const int16_t>,
                                     std::span<uint64_t>,
                                     milvus::OpContext*) const;
template void
NumericBlockTreeView::Union<int32_t>(std::span<const int32_t>,
                                     std::span<uint64_t>,
                                     milvus::OpContext*) const;
template void
NumericBlockTreeView::Union<int64_t>(std::span<const int64_t>,
                                     std::span<uint64_t>,
                                     milvus::OpContext*) const;
template void
NumericBlockTreeView::Union<double>(std::span<const double>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*) const;
template void
NumericBlockTreeView::Union<float>(std::span<const float>,
                                   std::span<uint64_t>,
                                   milvus::OpContext*) const;
}  // namespace avocet::detail
