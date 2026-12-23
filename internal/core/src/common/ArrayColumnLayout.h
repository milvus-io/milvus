// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "common/EasyAssert.h"

namespace milvus {

using ArrayOffset = uint64_t;
using ArrayOffsets = std::vector<ArrayOffset>;

// The list layer is independent of its child representation. Offsets address
// logical child rows; nullable rows have an empty range and a separate bit.
// Both scalar and vector array chunks use this header directly in mmap bytes.
class ArrayColumnLayout {
 public:
    static size_t
    BitmapBytes(uint64_t rows) {
        return rows / 8 + (rows % 8 != 0);
    }

    static size_t
    NodeDataOffset(int64_t rows, bool nullable) {
        AssertInfo(rows >= 0, "negative array row count {}", rows);
        return nullable ? AlignUp(BitmapBytes(rows)) : 0;
    }

    static size_t
    AlignUp(size_t bytes) {
        return (bytes + alignof(ArrayOffset) - 1) & ~(alignof(ArrayOffset) - 1);
    }

    void
    Initialize(char* data, uint64_t size, int64_t rows, bool nullable) {
        const auto prefix = NodeDataOffset(rows, nullable);
        AssertInfo(data != nullptr, "array column data must not be null");
        AssertInfo(static_cast<uint64_t>(rows) <
                       std::numeric_limits<size_t>::max() / sizeof(ArrayOffset),
                   "array offset count overflows byte size");
        const auto count = static_cast<size_t>(rows) + 1;
        const auto offsets_bytes = count * sizeof(ArrayOffset);
        AssertInfo(size >= prefix && size - prefix >= offsets_bytes,
                   "array column size {} is smaller than header size {}",
                   size,
                   prefix + offsets_bytes);
        AssertInfo(
            reinterpret_cast<uintptr_t>(data + prefix) % alignof(ArrayOffset) ==
                0,
            "array offsets must be aligned");
        offsets_ = {reinterpret_cast<const ArrayOffset*>(data + prefix), count};
        validity_ = nullable ? reinterpret_cast<const uint8_t*>(data) : nullptr;
        AssertInfo(offsets_.front() == 0,
                   "array offsets must start at zero, got {}",
                   offsets_.front());
        AssertInfo(std::is_sorted(offsets_.begin(), offsets_.end()),
                   "array offsets must be monotonic");
        AssertInfo(offsets_.back() <= static_cast<ArrayOffset>(
                                          std::numeric_limits<int64_t>::max()),
                   "array child row count exceeds int64 range");
        for (size_t row = 0; row < static_cast<size_t>(rows); ++row) {
            AssertInfo(is_valid(row) || offsets_[row] == offsets_[row + 1],
                       "null array row {} must have an empty offset range",
                       row);
        }
    }

    std::span<const ArrayOffset>
    offsets() const {
        return offsets_;
    }

    bool
    is_valid(size_t row) const {
        return validity_ == nullptr ||
               ((validity_[row >> 3] >> (row & 7)) & 1) != 0;
    }

 private:
    std::span<const ArrayOffset> offsets_;
    const uint8_t* validity_{nullptr};
};

}  // namespace milvus
