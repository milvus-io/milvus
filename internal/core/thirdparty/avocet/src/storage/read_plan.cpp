// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "storage/read_plan.h"

#include <algorithm>
#include "common/EasyAssert.h"

namespace avocet::detail {
ReadPlan::ReadPlan(std::span<const uint64_t> entry_sizes,
                   std::span<const ByteRange> requests,
                   uint64_t slice_bytes) {
    if (slice_bytes == 0)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet slice size must be nonzero");

    bytes_.reserve(requests.size());
    for (const auto range : requests) {
        if (range.entry >= entry_sizes.size() ||
            range.offset > entry_sizes[range.entry] ||
            range.length > entry_sizes[range.entry] - range.offset)
            throw milvus::SegcoreError(
                milvus::DataFormatBroken,
                "Avocet requested range exceeds its entry");
        if (range.length != 0)
            bytes_.push_back(range);
    }

    std::sort(bytes_.begin(), bytes_.end(), [](const auto& a, const auto& b) {
        return a.entry < b.entry || (a.entry == b.entry && a.offset < b.offset);
    });

    size_t count = 0;
    for (const auto range : bytes_) {
        if (count != 0 && bytes_[count - 1].entry == range.entry &&
            range.offset <=
                bytes_[count - 1].offset + bytes_[count - 1].length) {
            auto& previous = bytes_[count - 1];
            previous.length = std::max(previous.offset + previous.length,
                                       range.offset + range.length) -
                              previous.offset;
        } else {
            bytes_[count++] = range;
        }
    }
    bytes_.resize(count);

    slices_.reserve(bytes_.size());
    for (const auto range : bytes_) {
        const uint64_t first = range.offset / slice_bytes;
        const uint64_t end =
            (range.offset + range.length - 1) / slice_bytes + 1;
        if (!slices_.empty() && slices_.back().entry == range.entry &&
            first <= slices_.back().first + slices_.back().count) {
            auto& previous = slices_.back();
            previous.count =
                std::max(previous.first + previous.count, end) - previous.first;
        } else {
            slices_.push_back({range.entry, first, end - first});
        }
    }
}

std::span<const ByteRange>
ReadPlan::Bytes() const noexcept {
    return bytes_;
}

std::span<const SliceRange>
ReadPlan::Slices() const noexcept {
    return slices_;
}

bool
ReadPlan::Covers(ByteRange range) const noexcept {
    if (range.length == 0)
        return false;

    const auto upper = std::upper_bound(
        bytes_.begin(), bytes_.end(), range, [](const auto& a, const auto& b) {
            return a.entry < b.entry ||
                   (a.entry == b.entry && a.offset < b.offset);
        });
    if (upper == bytes_.begin())
        return false;

    const auto& found = *(upper - 1);
    return found.entry == range.entry && range.offset >= found.offset &&
           range.offset - found.offset <= found.length &&
           range.length <= found.length - (range.offset - found.offset);
}
}  // namespace avocet::detail
