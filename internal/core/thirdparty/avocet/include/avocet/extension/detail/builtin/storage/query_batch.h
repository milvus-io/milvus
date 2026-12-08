// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include "avocet/extension/cached_storage.h"
#include "avocet/extension/read_plan.h"
#include "common/EasyAssert.h"

namespace avocet::detail {
// Internal callers provide validated nonempty ranges within one entry.
inline constexpr uint64_t kSliceBytes = 1024 * 1024;

inline uint64_t
SliceEnd(ByteRange range) {
    return (range.offset + range.length - 1) / kSliceBytes + 1;
}

inline uint64_t
SliceCount(ByteRange range) {
    return SliceEnd(range) - range.offset / kSliceBytes;
}

// Ranges belong to one entry and are ordered by offset. Count overlapping slices
// once, conservatively charging a complete slice for the entry's final page.
inline size_t
BatchEnd(std::span<const ByteRange> ranges,
         size_t begin,
         uint64_t slice_limit) {
    uint64_t slices = 0, until = 0;
    size_t end = begin;
    for (; end < ranges.size(); ++end) {
        const auto range = ranges[end];
        const auto next = SliceEnd(range);
        const auto added =
            next - std::max(range.offset / kSliceBytes, std::min(until, next));
        if (added > slice_limit - slices)
            break;
        slices += added;
        until = std::max(until, next);
    }

    if (end == begin)
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet index block exceeds the query batch limit");
    return end;
}

// Clipped slice windows from one entry, ordered by offset. Charge their union
// in bytes, including backing-page rounding at the tail; no I/O or allocation.
inline size_t
BatchEnd(std::span<const ByteRange> windows,
         size_t begin,
         uint64_t byte_limit,
         const CachedStorage& storage) {
    uint64_t bytes = 0, until = 0;
    size_t end = begin;
    for (; end < windows.size(); ++end) {
        const auto window = windows[end];
        const auto next = window.offset + window.length;
        if (next <= until)
            continue;

        const auto first = std::max(window.offset, until);
        const auto length = next - first;
        const auto added =
            length % kSliceBytes
                ? storage.SlicePinBytes({window.entry, first, length})
                : length;
        if (added > byte_limit - bytes)
            break;
        bytes += added;
        until = next;
    }

    if (end == begin)
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet index block exceeds the query batch limit");
    return end;
}
}  // namespace avocet::detail
