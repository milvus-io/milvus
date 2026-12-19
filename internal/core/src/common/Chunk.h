// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <unistd.h>
#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "cachinglayer/Utils.h"
#include "common/Array.h"
#include "common/ArrayColumnLayout.h"
#include "common/EasyAssert.h"
#include "common/Span.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/VectorArray.h"
#include "folly/FBVector.h"
#include "knowhere/sparse_utils.h"
#include "sys/mman.h"

namespace milvus {
constexpr uint64_t MMAP_STRING_PADDING = 1;
constexpr uint64_t MMAP_GEOMETRY_PADDING = 1;
constexpr uint64_t MMAP_ARRAY_PADDING = 1;

// Shared mmap region manager for group chunks
class ChunkMmapGuard {
 public:
    ChunkMmapGuard(char* mmap_ptr, size_t mmap_size, std::string file_path)
        : mmap_ptr_(mmap_ptr), mmap_size_(mmap_size), file_path_(file_path) {
    }

    ~ChunkMmapGuard() {
        if (mmap_ptr_ != nullptr) {
            munmap(mmap_ptr_, mmap_size_);
        }
        if (!file_path_.empty()) {
            unlink(file_path_.c_str());
        }
    }

    char*
    get_ptr() const {
        return mmap_ptr_;
    }

    bool
    is_file_backed() const {
        return !file_path_.empty();
    }

 private:
    char* mmap_ptr_;
    size_t mmap_size_;
    const std::string file_path_;
};

class Chunk {
 public:
    Chunk() = default;
    Chunk(int64_t row_nums,
          char* data,
          uint64_t size,
          bool nullable,
          std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard)
        : data_(data),
          row_nums_(row_nums),
          size_(size),
          nullable_(nullable),
          chunk_mmap_guard_(chunk_mmap_guard) {
    }
    virtual ~Chunk() {
        // The ChunkMmapGuard will handle the unmapping and unlinking of the file if it is file backed
    }

    uint64_t
    Size() const {
        return size_;
    }

    cachinglayer::ResourceUsage
    CellByteSize() const {
        if (chunk_mmap_guard_ && chunk_mmap_guard_->is_file_backed()) {
            return cachinglayer::ResourceUsage(0, static_cast<int64_t>(size_));
        }
        return cachinglayer::ResourceUsage(static_cast<int64_t>(size_), 0);
    }

    int64_t
    RowNums() const {
        return row_nums_;
    }

    virtual const char*
    ValueAt(int64_t idx) const = 0;

    virtual const char*
    Data() const {
        return data_;
    }

    const char*
    RawData() const {
        return data_;
    }

    virtual bool
    isValid(int offset) const {
        if (nullable_) {
            return (static_cast<uint8_t>(data_[offset >> 3]) >>
                    (offset & 0x07)) &
                   1;
        }
        return true;
    };

    ValidityView
    Validity(int64_t offset = 0) const {
        if (!nullable_) {
            return {};
        }
        return ValidityView::FromPacked(reinterpret_cast<const uint8_t*>(data_))
            .Subview(offset);
    }

    void
    ApplyValidityMask(int64_t offset,
                      int64_t count,
                      TargetBitmapView target) const {
        if (!nullable_ || count == 0) {
            return;
        }
        AssertInfo(offset >= 0 && count >= 0 && offset + count <= row_nums_,
                   "Invalid validity range, offset: {}, count: {}, rows: {}",
                   offset,
                   count,
                   row_nums_);

        const auto validity = Validity(offset);
        AssertInfo(validity.packed_data() != nullptr,
                   "Packed validity data is missing");
        validity.ApplyMask(target, count);
    }

    // Map a logical row offset to its compact physical row slot. This does
    // not map logical ARRAY elements to compact vector payload positions.
    int64_t
    PhysicalOffsetOf(int64_t logical_offset) const {
        AssertInfo(logical_offset >= 0 && logical_offset < row_nums_,
                   "Logical offset {} out of range, row nums {}",
                   logical_offset,
                   row_nums_);
        if (!nullable_) {
            return logical_offset;
        }
        AssertInfo(isValid(logical_offset),
                   "Logical offset {} is null",
                   logical_offset);
        BuildValidRankBlocks();
        const auto block_id = logical_offset / kValidRankBlockSize;
        int64_t physical_offset = valid_rank_blocks_[block_id];
        const auto block_start = block_id * kValidRankBlockSize;
        return physical_offset + CountValidBits(block_start, logical_offset);
    }

 protected:
    int64_t
    CountValidBits(int64_t begin, int64_t end) const {
        int64_t count = 0;
        while (begin < end && (begin & 0x07) != 0) {
            count += isValid(begin) ? 1 : 0;
            ++begin;
        }
        while (begin + 8 <= end) {
            count += std::popcount(static_cast<unsigned int>(
                static_cast<uint8_t>(data_[begin >> 3])));
            begin += 8;
        }
        while (begin < end) {
            count += isValid(begin) ? 1 : 0;
            ++begin;
        }
        return count;
    }

    void
    BuildValidRankBlocks() const {
        std::call_once(valid_rank_blocks_once_, [&]() {
            const auto num_blocks =
                (row_nums_ + kValidRankBlockSize - 1) / kValidRankBlockSize;
            valid_rank_blocks_.resize(num_blocks + 1);
            int64_t valid_count = 0;
            for (int64_t block_id = 0; block_id < num_blocks; ++block_id) {
                valid_rank_blocks_[block_id] = valid_count;
                const auto block_start = block_id * kValidRankBlockSize;
                const auto block_end =
                    std::min(block_start + kValidRankBlockSize, row_nums_);
                valid_count += CountValidBits(block_start, block_end);
            }
            valid_rank_blocks_[num_blocks] = valid_count;
        });
    }

    static constexpr int64_t kValidRankBlockSize = 256;
    char* data_;
    int64_t row_nums_;
    uint64_t size_;
    bool nullable_;

    std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard_{nullptr};
    mutable std::once_flag valid_rank_blocks_once_;
    mutable std::vector<int64_t> valid_rank_blocks_;
};

// for fixed size data, includes fixed size array
class FixedWidthChunk : public Chunk {
 public:
    FixedWidthChunk(int32_t row_nums,
                    int32_t dim,
                    char* data,
                    uint64_t size,
                    uint64_t element_size,
                    bool nullable,
                    std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard,
                    size_t payload_offset = 0)
        : Chunk(row_nums, data, size, nullable, chunk_mmap_guard),
          dim_(dim),
          element_size_(element_size) {
        auto null_bitmap_bytes_num = nullable_ ? (row_nums_ + 7) / 8 : 0;
        data_start_ = data_ + null_bitmap_bytes_num + payload_offset;
    };

    milvus::SpanBase
    Span() const {
        return milvus::SpanBase(
            data_start_, Validity(), row_nums_, element_size_ * dim_);
    }

    const char*
    ValueAt(int64_t idx) const override {
        return data_start_ + idx * element_size_ * dim_;
    }

    const char*
    Data() const override {
        return data_start_;
    }

 private:
    int dim_;
    int element_size_;
    const char* data_start_;
};
// A StringChunk is a class that represents a collection of strings stored in a contiguous memory block.
// It is initialized with the number of rows, a pointer to the data, the size of the data, and a boolean
// indicating whether the data can contain null values. The data is accessed using offsets, which are
// stored after an optional null bitmap. Each string is represented by a range in the data block, defined
// by these offsets.
//
// Example of a valid StringChunk:
//
// Suppose we have a data block containing the strings "apple", "banana", and "cherry", and we want to
// create a StringChunk for these strings. The data block might look like this:
//
// [null_bitmap][offsets][string_data]
// [00000000] [17, 22, 28, 34]  ["apple", "banana", "cherry"]
//
// Here, the null_bitmap is empty (indicating no nulls), the offsets array indicates the start of each
// string in the data block, and the string_data contains the actual string content.
//
// StringChunk exampleChunk(3, dataPointer, dataSize, false);
//
// In this example, 'exampleChunk' is a StringChunk with 3 rows, a pointer to the data stored in 'dataPointer',
// a total data size of 'dataSize', and it does not support nullability.

class StringChunk : public Chunk {
 public:
    StringChunk() = default;
    StringChunk(int32_t row_nums,
                char* data,
                uint64_t size,
                bool nullable,
                std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard,
                size_t payload_offset = 0)
        : Chunk(row_nums, data, size, nullable, chunk_mmap_guard) {
        auto null_bitmap_bytes_num = nullable_ ? (row_nums_ + 7) / 8 : 0;
        offsets_ = reinterpret_cast<uint32_t*>(data + null_bitmap_bytes_num +
                                               payload_offset);
    }

    std::string_view
    operator[](const int i) const {
        if (i < 0 || i >= row_nums_) {
            ThrowInfo(ErrorCode::OutOfRange,
                      "index out of range {} at {}",
                      i,
                      row_nums_);
        }

        return {data_ + offsets_[i], offsets_[i + 1] - offsets_[i]};
    }

    std::pair<std::vector<std::string_view>, ValidityView>
    StringViews(std::optional<std::pair<int64_t, int64_t>> offset_len);

    int
    binary_search_string(std::string_view target) {
        // only supported sorted pk
        int left = 0;
        int right = row_nums_ - 1;  // `right` should be num_rows_ - 1
        int result =
            -1;  // Initialize result to store the first occurrence index

        while (left <= right) {
            int mid = left + (right - left) / 2;
            std::string_view midString = (*this)[mid];
            auto cmp = midString.compare(target);
            if (cmp == 0) {
                result = mid;     // Store the index of match
                right = mid - 1;  // Continue searching in the left half
            } else if (cmp < 0) {
                // midString < target
                left = mid + 1;
            } else {
                // midString > target
                right = mid - 1;
            }
        }
        return result;
    }

    int
    lower_bound_string(std::string_view target) {
        int left = 0;
        int right = row_nums_;
        while (left < right) {
            int mid = left + (right - left) / 2;
            std::string_view midString = (*this)[mid];

            if (midString < target) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        return left;
    }

    int
    upper_bound_string(std::string_view target) {
        int left = 0;
        int right = row_nums_;
        while (left < right) {
            int mid = left + (right - left) / 2;
            std::string_view midString = (*this)[mid];

            if (midString <= target) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        return left;
    }

    std::pair<std::vector<std::string_view>, FixedVector<bool>>
    ViewsByOffsets(const FixedVector<int32_t>& offsets);

    const char*
    ValueAt(int64_t idx) const override {
        return (*this)[idx].data();
    }

    uint32_t*
    Offsets() {
        return offsets_;
    }

 protected:
    uint32_t* offsets_;
};

using JSONChunk = StringChunk;
using GeometryChunk = StringChunk;

// The vector leaf interprets compact payloads and logical element validity.
// Physical prefixes are stored per list row, never per logical element. For
// non-nullable elements, the logical list offsets are also physical prefixes.
class VectorArrayLeafChunk final : public Chunk {
 public:
    VectorArrayLeafChunk(int64_t dim,
                         DataType element_type,
                         std::span<const ArrayOffset> logical_offsets,
                         char* data,
                         uint64_t size,
                         bool nullable,
                         std::shared_ptr<ChunkMmapGuard> guard)
        : Chunk(logical_offsets.back(), data, size, nullable, std::move(guard)),
          dim_(dim),
          element_type_(element_type),
          logical_offsets_(logical_offsets) {
        AssertInfo(dim > 0, "invalid vector dimension {}", dim);
        const auto width = vector_bytes_per_element(element_type, dim);
        size_t prefix = 0;
        if (nullable_) {
            prefix = ArrayColumnLayout::AlignUp(
                ArrayColumnLayout::BitmapBytes(row_nums_));
            const auto offsets_bytes = logical_offsets.size_bytes();
            if (size < prefix || size - prefix < offsets_bytes) {
                ThrowInfo(
                    DataFormatBroken,
                    "vector leaf size {} is smaller than metadata size {}",
                    size,
                    prefix + offsets_bytes);
            }
            AssertInfo(reinterpret_cast<uintptr_t>(data + prefix) %
                               alignof(ArrayOffset) ==
                           0,
                       "vector physical offsets must be aligned");
            physical_offsets_ = {
                reinterpret_cast<const ArrayOffset*>(data + prefix),
                logical_offsets.size()};
            prefix += offsets_bytes;
            AssertInfo(physical_offsets_.front() == 0 &&
                           std::is_sorted(physical_offsets_.begin(),
                                          physical_offsets_.end()),
                       "invalid vector physical offsets");
            for (size_t row = 0; row + 1 < logical_offsets.size(); ++row) {
                const auto count =
                    TargetBitmapView(
                        reinterpret_cast<uint8_t*>(data),
                        logical_offsets[row],
                        logical_offsets[row + 1] - logical_offsets[row])
                        .count();
                AssertInfo(
                    physical_offsets_[row + 1] - physical_offsets_[row] ==
                        count,
                    "vector row {} physical count disagrees with validity",
                    row);
            }
        } else {
            physical_offsets_ = logical_offsets;
        }
        if (prefix > size ||
            physical_offsets_.back() > (size - prefix) / width ||
            physical_offsets_.back() * width != size - prefix) {
            ThrowInfo(
                DataFormatBroken,
                "vector leaf payload size does not match physical count {}",
                physical_offsets_.back());
        }
        payload_ = data + prefix;
    }

    const char*
    Data() const override {
        return payload_;
    }

    const char*
    ValueAt(int64_t idx) const override {
        const auto physical = LogicalToPhysical(idx);
        return physical < 0 ? nullptr
                            : payload_ + physical * vector_bytes_per_element(
                                                        element_type_, dim_);
    }

    const size_t*
    PhysicalOffsets() const {
        static_assert(std::is_same_v<size_t, ArrayOffset>);
        return physical_offsets_.data();
    }

    int64_t
    PhysicalElementCount() const {
        return physical_offsets_.back();
    }

    const uint8_t*
    ElementValidity() const {
        return nullable_ ? reinterpret_cast<const uint8_t*>(data_) : nullptr;
    }

    // Null elements have no physical vector and map to -1.
    int64_t
    LogicalToPhysical(int64_t logical) const {
        AssertInfo(logical >= 0 && logical < row_nums_,
                   "vector logical offset {} out of range {}",
                   logical,
                   row_nums_);
        if (!nullable_) {
            return logical;
        }
        const auto* validity = reinterpret_cast<const uint8_t*>(data_);
        if (((validity[logical >> 3] >> (logical & 7)) & 1) == 0) {
            return -1;
        }
        const auto row =
            std::upper_bound(
                logical_offsets_.begin(), logical_offsets_.end(), logical) -
            logical_offsets_.begin() - 1;
        return physical_offsets_[row] +
               TargetBitmapView(reinterpret_cast<uint8_t*>(data_),
                                logical_offsets_[row],
                                logical - logical_offsets_[row])
                   .count();
    }

    int64_t
    PhysicalToLogical(int64_t physical) const {
        AssertInfo(physical >= 0 && physical < PhysicalElementCount(),
                   "vector physical offset {} out of range {}",
                   physical,
                   PhysicalElementCount());
        if (!nullable_) {
            return physical;
        }
        const auto row =
            std::upper_bound(
                physical_offsets_.begin(), physical_offsets_.end(), physical) -
            physical_offsets_.begin() - 1;
        auto remaining = physical - physical_offsets_[row];
        const auto bits =
            TargetBitmapView(reinterpret_cast<uint8_t*>(data_), 0, row_nums_);
        for (auto logical = logical_offsets_[row];
             logical < logical_offsets_[row + 1];
             ++logical) {
            if (bits[logical] && remaining-- == 0) {
                return logical;
            }
        }
        ThrowInfo(DataFormatBroken,
                  "vector physical offset has no logical slot");
    }

    VectorArrayView
    View(size_t row) const {
        const auto logical_begin = logical_offsets_[row];
        const auto length = logical_offsets_[row + 1] - logical_begin;
        AssertInfo(length <= std::numeric_limits<int>::max(),
                   "vector array row length {} exceeds int range",
                   length);
        const auto physical_begin = physical_offsets_[row];
        const auto width = vector_bytes_per_element(element_type_, dim_);
        return VectorArrayView(
            payload_ + physical_begin * width,
            dim_,
            length,
            (physical_offsets_[row + 1] - physical_begin) * width,
            element_type_,
            nullable_
                ? TargetBitmapView(
                      reinterpret_cast<uint8_t*>(data_), logical_begin, length)
                : TargetBitmapView(),
            nullable_);
    }

 private:
    int64_t dim_;
    DataType element_type_;
    std::span<const ArrayOffset> logical_offsets_;
    std::span<const ArrayOffset> physical_offsets_;
    char* payload_{nullptr};
};

// Typed vector access over the logical list layer shared with scalar arrays.
// These bytes are query-node-local and are rebuilt from the stored Arrow list.
class VectorArrayChunk : public Chunk {
 public:
    VectorArrayChunk(int64_t dim,
                     int32_t row_nums,
                     char* data,
                     uint64_t size,
                     DataType element_type,
                     std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard,
                     bool nullable,
                     bool element_nullable = false)
        : Chunk(row_nums, data, size, nullable, chunk_mmap_guard),
          element_nullable_(element_nullable) {
        if (row_nums < 0 || size < MMAP_ARRAY_PADDING ||
            size - MMAP_ARRAY_PADDING <
                ArrayColumnLayout::NodeDataOffset(row_nums, nullable) +
                    (static_cast<uint64_t>(row_nums) + 1) *
                        sizeof(ArrayOffset)) {
            ThrowInfo(DataFormatBroken,
                      "vector array chunk size {} is too small for {} rows",
                      size,
                      row_nums);
        }
        layout_.Initialize(data, size - MMAP_ARRAY_PADDING, row_nums, nullable);
        const auto header_size =
            ArrayColumnLayout::NodeDataOffset(row_nums, nullable) +
            layout_.offsets().size_bytes();
        leaf_ = std::make_unique<VectorArrayLeafChunk>(
            dim,
            element_type,
            layout_.offsets(),
            data + header_size,
            size - header_size - MMAP_ARRAY_PADDING,
            element_nullable,
            std::move(chunk_mmap_guard));
    }

    VectorArrayView
    View(int64_t idx) const {
        AssertInfo(idx >= 0 && idx < row_nums_,
                   "VectorArrayChunk::View offset {} out of range, "
                   "rows {}",
                   idx,
                   row_nums_);
        AssertInfo(!nullable_ || isValid(idx),
                   "VectorArrayChunk::View offset {} is null",
                   idx);
        return ViewUnchecked(idx);
    }

    std::pair<std::vector<VectorArrayView>, ValidityView>
    Views(std::optional<std::pair<int64_t, int64_t>> offset_len =
              std::nullopt) const {
        auto start_offset = 0;
        auto len = row_nums_;
        if (offset_len.has_value()) {
            start_offset = offset_len->first;
            len = offset_len->second;
            AssertInfo(
                start_offset >= 0 && start_offset < row_nums_,
                "Retrieve vector array views with out-of-bound offset:{}, "
                "len:{}, wrong",
                start_offset,
                len);
            AssertInfo(
                len > 0 && len <= row_nums_,
                "Retrieve vector array views with out-of-bound offset:{}, "
                "len:{}, wrong",
                start_offset,
                len);
            AssertInfo(
                start_offset + len <= row_nums_,
                "Retrieve vector array views with out-of-bound offset:{}, "
                "len:{}, wrong",
                start_offset,
                len);
        }

        std::vector<VectorArrayView> views;
        views.reserve(len);
        auto end_offset = start_offset + len;
        const auto validity = Validity(start_offset);
        for (int64_t i = start_offset; i < end_offset; i++) {
            if (nullable_ && !validity[i - start_offset]) {
                views.emplace_back();
            } else {
                views.emplace_back(ViewUnchecked(i));
            }
        }
        return {std::move(views), validity};
    }

    const char*
    ValueAt(int64_t idx) const override {
        ThrowInfo(ErrorCode::Unsupported,
                  "VectorArrayChunk::ValueAt is not supported");
    }

    const char*
    Data() const override {
        return leaf_->Data();
    }

    const size_t*
    Offsets() const {
        return leaf_->PhysicalOffsets();
    }

    std::span<const ArrayOffset>
    LogicalOffsets() const {
        return layout_.offsets();
    }

    const VectorArrayLeafChunk&
    child() const {
        return *leaf_;
    }

    bool
    IsElementNullable() const {
        return element_nullable_;
    }

    int64_t
    PhysicalElementCount() const {
        return leaf_->PhysicalElementCount();
    }

    int64_t
    LogicalElementCount() const {
        return layout_.offsets().back();
    }

    const uint8_t*
    ElementValidity() const {
        return leaf_->ElementValidity();
    }

    int64_t
    LogicalToPhysical(int64_t logical) const {
        return leaf_->LogicalToPhysical(logical);
    }

    int64_t
    PhysicalToLogical(int64_t physical) const {
        return leaf_->PhysicalToLogical(physical);
    }

 private:
    VectorArrayView
    ViewUnchecked(int64_t idx) const {
        return leaf_->View(idx);
    }

    bool element_nullable_;
    ArrayColumnLayout layout_;
    std::unique_ptr<VectorArrayLeafChunk> leaf_;
};

class SparseFloatVectorChunk : public Chunk {
 public:
    SparseFloatVectorChunk(int32_t row_nums,
                           char* data,
                           uint64_t size,
                           bool nullable,
                           std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard)
        : Chunk(row_nums, data, size, nullable, chunk_mmap_guard) {
        auto null_bitmap_bytes_num = nullable ? (row_nums + 7) / 8 : 0;
        auto offsets_ptr =
            reinterpret_cast<uint64_t*>(data + null_bitmap_bytes_num);

        if (nullable_) {
            for (int i = 0; i < row_nums; i++) {
                if (isValid(i)) {
                    vec_.emplace_back(
                        (offsets_ptr[i + 1] - offsets_ptr[i]) /
                            knowhere::sparse::SparseRow<
                                SparseValueType>::element_size(),
                        reinterpret_cast<uint8_t*>(data + offsets_ptr[i]),
                        false);
                    dim_ = std::max(dim_, vec_.back().dim());
                }
            }
        } else {
            vec_.resize(row_nums);
            for (int i = 0; i < row_nums; i++) {
                vec_[i] = {(offsets_ptr[i + 1] - offsets_ptr[i]) /
                               knowhere::sparse::SparseRow<
                                   SparseValueType>::element_size(),
                           reinterpret_cast<uint8_t*>(data + offsets_ptr[i]),
                           false};
                dim_ = std::max(dim_, vec_[i].dim());
            }
        }
    }

    const char*
    Data() const override {
        return static_cast<const char*>(static_cast<const void*>(vec_.data()));
    }

    const char*
    ValueAt(int64_t i) const override {
        return static_cast<const char*>(
            static_cast<const void*>(vec_.data() + i));
    }

    // only for test
    std::vector<knowhere::sparse::SparseRow<SparseValueType>>&
    Vec() {
        return vec_;
    }

    int64_t
    Dim() {
        return dim_;
    }

 private:
    int64_t dim_ = 0;
    std::vector<knowhere::sparse::SparseRow<SparseValueType>> vec_;
};
}  // namespace milvus
