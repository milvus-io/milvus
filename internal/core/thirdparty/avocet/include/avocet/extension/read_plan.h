// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace avocet::detail {
struct ByteRange {
    size_t entry;
    uint64_t offset;
    uint64_t length;
    bool
    operator==(const ByteRange&) const = default;
};

struct SliceRange {
    size_t entry;
    uint64_t first;
    uint64_t count;
    bool
    operator==(const SliceRange&) const = default;
};

/** @brief Validated byte requests and their merged per-entry slice ranges.
 * Memory is O(request count), not O(entry bytes / slice size). Consumers must
 * expand slice IDs only for bounded pin batches. Empty requests are validated
 * then omitted; Covers authorizes only nonempty requested byte ranges.
 */
class ReadPlan {
 public:
    ReadPlan(std::span<const uint64_t> entry_sizes,
             std::span<const ByteRange> requests,
             uint64_t slice_bytes = 1024 * 1024);
    std::span<const ByteRange>
    Bytes() const noexcept;
    std::span<const SliceRange>
    Slices() const noexcept;
    bool
    Covers(ByteRange range) const noexcept;

 private:
    std::vector<ByteRange> bytes_;
    std::vector<SliceRange> slices_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using EntryRange = detail::ByteRange;
using EntrySliceRange = detail::SliceRange;
using detail::ReadPlan;
}  // namespace avocet::extension
