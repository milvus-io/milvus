// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "base/bitmap.h"

#include <algorithm>
#include <limits>

#include "common/EasyAssert.h"
#include "base/context.h"

namespace avocet::detail {
void
UnionDocuments(std::span<const uint32_t> documents,
               std::span<uint64_t> bitmap) noexcept {
    if (documents.empty())
        return;

    auto word = documents.front() / 64;
    uint64_t mask = 0;
    for (const auto document : documents) {
        const auto next = document / 64;
        if (next != word) {
            bitmap[word] |= mask;
            word = next;
            mask = 0;
        }
        mask |= uint64_t{1} << (document % 64);
    }
    bitmap[word] |= mask;
}

void
ValidateBitmap(BitmapView output, ResultMode mode) {
    if (mode != ResultMode::Overwrite && mode != ResultMode::Intersect &&
        mode != ResultMode::Union) {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet result mode is invalid");
    }
    if (output.bit_count >
        std::numeric_limits<size_t>::max() - output.bit_offset) {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet output bitmap extent overflows");
    }

    const auto end = output.bit_offset + output.bit_count;
    const auto required = end / 64 + (end % 64 != 0);
    if (required > output.words.size()) {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet output bitmap storage is too small");
    }
}

void
WriteBitmap(std::span<const uint64_t> result,
            BitmapView output,
            ResultMode mode,
            milvus::OpContext* context) {
    ValidateBitmap(output, mode);
    if (result.size() != output.bit_count / 64 + (output.bit_count % 64 != 0)) {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet result bitmap length mismatch");
    }
    CheckCancelled(context);

    // The query may already have written the target bits, preserving its tail.
    if (mode != ResultMode::Intersect && output.bit_offset % 64 == 0 &&
        result.data() == output.words.subspan(output.bit_offset / 64).data())
        return;

    size_t copied = 0;

    // Host result bitmaps are word-aligned; keep cancellation bounded per batch.
    if (output.bit_offset % 64 == 0) {
        const auto destination = output.words.subspan(output.bit_offset / 64);
        const auto whole_words = output.bit_count / 64;
        for (size_t first = 0; first < whole_words;) {
            CheckCancelled(context);
            const auto count = std::min(size_t{4096}, whole_words - first);
            if (mode == ResultMode::Overwrite) {
                std::copy_n(
                    result.data() + first, count, destination.data() + first);
            } else if (mode == ResultMode::Intersect) {
                for (size_t i = first; i < first + count; ++i)
                    destination[i] &= result[i];
            } else {
                for (size_t i = first; i < first + count; ++i)
                    destination[i] |= result[i];
            }
            first += count;
        }
        copied = whole_words * 64;
    }

    size_t written_words = 0;
    while (copied < output.bit_count) {
        if (written_words++ % 4096 == 0) {
            CheckCancelled(context);
        }

        const auto destination_bit = output.bit_offset + copied;
        const auto shift = destination_bit % 64;
        const auto width = std::min(64 - shift, output.bit_count - copied);
        const auto source_shift = copied % 64;
        auto value = result[copied / 64] >> source_shift;
        if (source_shift != 0 && width > 64 - source_shift) {
            value |= result[copied / 64 + 1] << (64 - source_shift);
        }

        const uint64_t low_mask = ~uint64_t{0} >> (64 - width);
        const auto mask = low_mask << shift;
        value = (value & low_mask) << shift;
        auto& word = output.words[destination_bit / 64];
        if (mode == ResultMode::Overwrite) {
            word = (word & ~mask) | value;
        } else if (mode == ResultMode::Intersect) {
            word &= ~mask | value;
        } else {
            word |= value;
        }
        copied += width;
    }
}
}  // namespace avocet::detail
