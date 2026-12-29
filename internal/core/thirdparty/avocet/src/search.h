// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <utility>

#include "avocet/cancellation.h"
#include "avocet/collector.h"

namespace avocet::internal {

inline void
CheckBitmapOutput(const BitmapCollector& collector, int64_t rows) {
    switch (collector.mode) {
        case BitmapMode::Overwrite:
        case BitmapMode::Intersect:
        case BitmapMode::Union:
            break;
        default:
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Invalid Avocet bitmap collector mode");
    }
    const auto& output = collector.output;
    if (rows < 0)
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet index returned a negative row count");
    if (!std::cmp_equal(output.bit_count, rows) ||
        output.bit_count > SIZE_MAX - output.bit_offset)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Invalid Avocet output bitmap extent");
    const auto end = output.bit_offset + output.bit_count;
    if (end / 64 + (end % 64 != 0) > output.words.size())
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Avocet output bitmap is too short");
}

inline uint64_t
CheckedHitCount(uint64_t count, int64_t rows) {
    if (std::cmp_greater(count, rows))
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet backend returned more hits than rows");
    return count;
}

inline void
CheckSearchCancellation(const milvus::OpContext* context,
                        const folly::CancellationToken& token) {
    CheckCancelled(context);
    if (token.isCancellationRequested())
        ThrowCancelled();
}

}  // namespace avocet::internal
