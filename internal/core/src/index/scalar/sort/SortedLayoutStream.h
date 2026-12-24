// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "index/scalar/sort/IndexStructure.h"
#include "index/scalar/sort/SortedLayout.h"

namespace milvus::index {

// Decoders of the persisted sorted payload (index_data) into a
// SortedLayoutBuilder. Both take the payload in pieces of any size, in
// order, so a load converts it while it downloads and never stages it.

/**
 * @brief Decodes stored numeric (value, row) pairs, sorted by value.
 *
 * Consecutive pairs with the same value bits form one key. Floating-point
 * NaN pairs go to the NaN rows. The writer sorted with operator<, which NaN
 * breaks, so finite values may then be out of order: from the first
 * misordered key on, pairs are gathered and sorted in Finish(). With
 * BuildOptions::keep_order, pairs are taken in stored order instead.
 */
template <typename T>
class SortedPairStream {
 public:
    using Layout = SortedLayout<T>;

    SortedPairStream(size_t count,
                     typename Layout::BuildOptions options,
                     size_t payload_bytes);

    // Raw little-endian IndexStructure<T> records.
    void
    Consume(const uint8_t* data, size_t size);

    // Throws DataFormatBroken unless exactly the payload was consumed, or
    // when values are out of order without NaN to explain it.
    typename Layout::BuildResult
    Finish();

 private:
    void
    Add(const IndexStructure<T>& pair);
    void
    AddFinite(const IndexStructure<T>& pair);

    bool keep_order_;
    SortedLayoutBuilder<T> builder_;
    size_t payload_bytes_;
    size_t consumed_{0};
    T last_{};
    bool has_nan_{false};
    // Set once a key arrived out of order; pairs are then gathered here.
    bool sorting_{false};
    std::vector<IndexStructure<T>> pending_;
    std::array<uint8_t, sizeof(IndexStructure<T>)> partial_{};
    size_t partial_size_{0};
};

/**
 * @brief Decodes the packed string payload:
 *   u32 U | u32 string_offsets[U] | U x (u32 length, bytes) |
 *   u32 posting_offsets[U] | U x (u32 rows, u32 row[rows]) | u64 magic.
 * Offsets are section offsets modulo 2^32; they are checked against the
 * position each entry is read at. Keys must increase strictly.
 */
class SortedStringStream {
 public:
    using Layout = SortedLayout<std::string_view>;

    SortedStringStream(size_t count,
                       Layout::BuildOptions options,
                       size_t payload_bytes);

    void
    Consume(const uint8_t* data, size_t size);

    // Throws DataFormatBroken unless exactly the whole payload was consumed.
    Layout::BuildResult
    Finish();

 private:
    enum class Step {
        kCount,
        kStringOffsets,
        kStringLength,
        kStringBytes,
        kPostingOffsets,
        kPostingCount,
        kPostingRows,
        kMagic,
        kDone,
    };

    // Moves up to `bytes` into scratch_; true once it holds them all.
    bool
    Fill(const uint8_t*& data, size_t& size, size_t bytes);

    uint32_t
    TakeUint32();

    // Adds `key` and moves to the next string, or to the postings.
    void
    NextString(std::string_view key);
    void
    NextPosting();

    size_t
    Remaining() const {
        return payload_bytes_ - consumed_;
    }

    SortedLayoutBuilder<std::string_view> builder_;
    size_t payload_bytes_;
    size_t consumed_{0};
    Step step_{Step::kCount};
    size_t unique_{0};
    // Entry within the current section, and bytes read of that section.
    size_t index_{0};
    uint64_t section_offset_{0};
    std::vector<uint32_t> stored_offsets_;
    // Bytes of the current string, or rows left in the current posting.
    size_t left_{0};
    // A string split across pieces.
    std::string key_;
    std::array<uint8_t, sizeof(uint64_t)> scratch_{};
    size_t scratch_size_{0};
};

}  // namespace milvus::index
