// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <vector>
#include <memory_resource>
#include <functional>
#include <string_view>
#include <type_traits>
#include "avocet/extension/bitmap_ops.h"
#include "avocet/extension/detail/context.h"
#include "avocet/extension/detail/builtin/posting/posting_list.h"
#include "avocet/extension/detail/builtin/base/term_descriptor.h"

namespace avocet::detail {
// Queries may borrow their input from output storage; preserve it until lookup ends.
template <class Key>
bool
CanUseQueryOutput(std::span<const Key> keys,
                  BitmapView output,
                  ResultMode mode,
                  milvus::OpContext* context) {
    if ((mode != ResultMode::Overwrite && mode != ResultMode::Union) ||
        output.bit_offset % 64 != 0)
        return false;

    const auto target = std::as_bytes(output.words);
    const auto overlaps = [&](std::span<const std::byte> input) {
        if (input.empty() || target.empty())
            return false;
        const std::less<const void*> less;
        return less(input.data(), target.data() + target.size()) &&
               less(target.data(), input.data() + input.size());
    };

    if (overlaps(std::as_bytes(keys)))
        return false;
    if constexpr (std::is_same_v<Key, std::string_view>) {
        size_t checked = 0;
        for (const auto key : keys) {
            if (++checked % 4096 == 0)
                CheckCancelled(context);
            if (overlaps(std::as_bytes(std::span(key.data(), key.size()))))
                return false;
        }
    }
    return true;
}

inline std::span<uint64_t>
PrepareQueryBitmap(std::pmr::vector<uint64_t>& scratch,
                   uint64_t documents,
                   BitmapView output,
                   ResultMode mode,
                   milvus::OpContext* context,
                   bool use_output = false) {
    ValidateBitmap(output, mode);
    if (output.bit_count != documents) {
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet output count differs from the document domain");
    }
    CheckCancelled(context);

    const auto words = output.bit_count / 64 + (output.bit_count % 64 != 0);
    std::span<uint64_t> bitmap;
    if (use_output)
        bitmap = output.words.subspan(output.bit_offset / 64, words);
    else {
        scratch.resize(words);
        bitmap = scratch;
    }

    // Union adds matches to the existing output; scratch still starts empty.
    if (use_output && mode == ResultMode::Union)
        return bitmap;
    const auto clear_words = use_output ? output.bit_count / 64 : words;
    for (size_t i = 0; i < clear_words;) {
        CheckCancelled(context);
        const auto count = std::min(size_t{4096}, clear_words - i);
        std::fill_n(bitmap.begin() + i, count, uint64_t{0});
        i += count;
    }
    if (const auto tail = output.bit_count % 64; use_output && tail != 0) {
        CheckCancelled(context);

        // Queries only set validated docIDs, so outside tail bits stay untouched even on error.
        bitmap.back() &= (~uint64_t{0} << tail);
    }
    return bitmap;
}

inline void
AddPosting(PostingCursor& posting,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context) {
    while (true) {
        CheckCancelled(context);
        const auto documents = posting.NextBatch();
        if (documents.empty())
            break;
        UnionDocuments(documents, bitmap);
    }
}
// Consume a non-singleton posting borrowed from an already pinned component.
inline void
AddPosting(std::span<const uint8_t> bytes,
           const TermDescriptor& term,
           std::span<uint64_t> bitmap,
           milvus::OpContext* context) {
    PostingCursor cursor(
        bytes, term.document_frequency, term.max_docid, std::nullopt, context);
    const auto first = cursor.Next();
    if (!first || *first != term.min_docid)
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet posting minimum docID is inconsistent");
    bitmap[*first / 64] |= uint64_t{1} << (*first % 64);
    AddPosting(cursor, bitmap, context);
}
}  // namespace avocet::detail
