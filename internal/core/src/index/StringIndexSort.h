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

#include <algorithm>
#include <memory>
#include <utility>
#include <vector>
#include <string>
#include <map>
#include <cstring>
#include <functional>
#include <sys/mman.h>
#include <unistd.h>
#include <boost/container/vector.hpp>
#include <folly/small_vector.h>

#include "index/StringIndex.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileWriter.h"
#include "common/File.h"

namespace milvus::index {

// Forward declaration
class StringIndexSortImpl;

// A string or posting offset table of the serialized index stores each entry's
// section offset modulo 2^32. Adjacent entries differ by 4 + payload bytes, and
// the writer keeps that difference in [4, 2^32), so a stored offset smaller
// than its predecessor marks exactly one wrap. The table keeps only the wrap
// positions, about one per 4 GiB of section bytes.
class StringIndexSortOffsetTable {
 public:
    // Validates a uint32 offset table and records its wraps. Throws
    // DataFormatBroken if the first offset is not 0 or if two adjacent offsets
    // differ by less than 4 bytes.
    static StringIndexSortOffsetTable
    Scan(const uint8_t* table, size_t count);

    // Returns the true section offset of entry `index` from its stored value.
    uint64_t
    Unwrap(size_t index, uint32_t stored) const {
        const auto wraps = static_cast<uint64_t>(
            std::upper_bound(wraps_.begin(), wraps_.end(), index) -
            wraps_.begin());
        return static_cast<uint64_t>(stored) + (wraps << 32);
    }

    size_t
    WrapCount() const {
        return wraps_.size();
    }

 private:
    // Sorted indexes i where stored[i] < stored[i - 1].
    std::vector<uint32_t> wraps_;
};

struct StringIndexSortPayloadPlan {
    size_t bytes{0};
    uint32_t version{0};
};

// Computes the serialized payload size and the format version to persist for
// `unique_count` entries whose value lengths and posting row counts are given
// by `value_length` and `posting_rows`. Throws Unsupported if an entry exceeds
// a format limit.
StringIndexSortPayloadPlan
PlanStringIndexSortPayload(size_t unique_count,
                           const std::function<size_t(size_t)>& value_length,
                           const std::function<size_t(size_t)>& posting_rows);

// Main StringIndexSort class using pImpl pattern
class StringIndexSort : public StringIndex {
 public:
    // Versions 1 and 2 share one byte layout. String and posting offsets are
    // stored modulo 2^32 (see StringIndexSortOffsetTable). Version 2 is written
    // only when at least one stored offset wrapped, so readers that predate
    // wrapped offsets reject the payload instead of misreading it. Old writers
    // produced wrapped offsets under version 1, so readers treat both versions
    // the same way.
    static constexpr uint32_t SERIALIZATION_VERSION = 1;
    static constexpr uint32_t WRAPPED_OFFSETS_VERSION = 2;

    // Throws Unsupported unless `version` is a readable serialization version.
    static void
    CheckSerializationVersion(uint32_t version);

    static constexpr uint64_t MAGIC_CODE =
        0x5354524E47534F52;  // "STRNGSOR" in hex

    explicit StringIndexSort(
        const storage::FileManagerContext& file_manager_context =
            storage::FileManagerContext(),
        bool is_nested_index = false);

    virtual ~StringIndexSort();

    int64_t
    Count() override;

    ScalarIndexType
    GetIndexType() const override {
        return ScalarIndexType::STLSORT;
    }

    const bool
    HasRawData() const override {
        return !is_nested_index_ && !is_array_field_;
    }

    void
    Build(size_t n,
          const std::string* values,
          const bool* valid_data = nullptr) override;

    void
    Build(const Config& config = {}) override;

    void
    BuildWithFieldData(const std::vector<FieldDataPtr>& datas) override;

    // See detailed format in StringIndexSortMemoryImpl::SerializeToBinary
    BinarySet
    Serialize(const Config& config) override;

    IndexStatsPtr
    Upload(const Config& config = {}) override;

    void
    Load(const BinarySet& index_binary, const Config& config = {}) override;

    void
    Load(milvus::tracer::TraceContext ctx, const Config& config = {}) override;

    void
    LoadWithoutAssemble(const BinarySet& binary_set,
                        const Config& config) override;

    bool
    IsNestedIndex() const override {
        return is_nested_index_;
    }

    // Query methods - delegated to impl
    const TargetBitmap
    In(size_t n, const std::string* values) override;

    const TargetBitmap
    NotIn(size_t n, const std::string* values) override;

    const TargetBitmap
    IsNull() override;

    // Declaring IsNotNull() here hides the base's row-count-aware
    // IsNotNull(int64_t) overload; keep it visible so a call through this
    // static type still finds it.
    using ScalarIndex<std::string>::IsNotNull;

    TargetBitmap
    IsNotNull() override;

    std::optional<BitmapValidity>
    SharedValidity() const override {
        AssertInfo(is_built_, "index has not been built");
        return BitmapValidity::Share(validity_kind_, valid_bitset_);
    }

    const TargetBitmap
    Range(const std::string& value, OpType op) override;

    const TargetBitmap
    Range(const std::string& lower_bound_value,
          bool lb_inclusive,
          const std::string& upper_bound_value,
          bool ub_inclusive) override;

    const TargetBitmap
    PrefixMatch(const std::string_view prefix) override;

    bool
    SupportPatternMatch() const override {
        return true;
    }

    const TargetBitmap
    PatternMatch(const std::string& pattern, proto::plan::OpType op) override;

    std::optional<std::string>
    Reverse_Lookup(size_t offset) const override;

    bool
    Reverse_Lookup(size_t offset, std::string& output) const override;

    int64_t
    Size() override;

    // Computes and caches the total memory usage in bytes.
    // For mmap mode, this includes both memory-resident structures and mmap size.
    void
    ComputeByteSize() override;

    void
    WriteEntries(storage::IndexEntryWriter* writer) override;

    void
    LoadEntries(storage::IndexEntryReader& reader,
                const Config& config) override;

 protected:
    int64_t
    CalculateTotalSize() const;

    // The row -> unique value ordinal map, or nullptr when it does not cover
    // every row.
    const int32_t*
    RowPositions() const;

    // Common fields
    int64_t field_id_ = 0;
    bool is_built_ = false;
    Config config_;
    size_t total_num_rows_{0};
    std::shared_ptr<TargetBitmap> valid_bitset_{
        std::make_shared<TargetBitmap>()};
    ValidityKind validity_kind_{ValidityKind::AllValid};
    // idx_to_offsets: maps row_id → unique value index.
    // Build/memory-load paths use the vector; mmap-load points into mmap_meta_data_.
    std::vector<int32_t> idx_to_offsets_;  // memory mode owner
    const int32_t* idx_to_offsets_ptr_ =
        nullptr;  // read accessor (vec or mmap)
    size_t idx_to_offsets_size_ = 0;
    std::chrono::time_point<std::chrono::system_clock> index_build_begin_;

    int64_t total_size_{0};
    std::unique_ptr<StringIndexSortImpl> impl_;

    bool is_nested_index_ = false;
    bool is_array_field_ = false;

    // for mmap: idx_to_offsets meta file
    char* mmap_meta_data_ = nullptr;
    int64_t mmap_meta_size_ = 0;
    std::string mmap_meta_filepath_;
};

// Abstract interface for implementations
class StringIndexSortImpl {
 public:
    virtual ~StringIndexSortImpl() = default;

    virtual void
    LoadFromBinary(const BinarySet& binary_set,
                   size_t total_num_rows,
                   TargetBitmap& valid_bitset,
                   std::vector<int32_t>& idx_to_offsets) = 0;

    // Load directly from raw data pointer (used by V3 streaming load)
    virtual void
    LoadFromData(const uint8_t* data,
                 size_t data_size,
                 size_t total_num_rows,
                 TargetBitmap& valid_bitset,
                 std::vector<int32_t>& idx_to_offsets) = 0;

    struct ParsedData {
        uint32_t unique_count;
        const uint32_t* string_offsets;
        const uint8_t* string_data_start;
        const uint32_t* post_list_offsets;
        const uint8_t* post_list_data_start;
        StringIndexSortOffsetTable string_table;
        StringIndexSortOffsetTable post_list_table;

        uint64_t
        StringOffset(size_t idx) const {
            return string_table.Unwrap(idx, string_offsets[idx]);
        }

        uint64_t
        PostListOffset(size_t idx) const {
            return post_list_table.Unwrap(idx, post_list_offsets[idx]);
        }
    };

    static ParsedData
    ParseBinaryData(const uint8_t* data, size_t data_size);

    virtual const TargetBitmap
    In(size_t n,
       const std::string* values,
       size_t total_num_rows,
       const TargetBitmap& valid_bitset,
       const int32_t* positions) = 0;

    virtual const TargetBitmap
    NotIn(size_t n,
          const std::string* values,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) = 0;

    virtual const TargetBitmap
    IsNull(size_t total_num_rows, const TargetBitmap& valid_bitset) = 0;

    virtual TargetBitmap
    IsNotNull(const TargetBitmap& valid_bitset) = 0;

    virtual const TargetBitmap
    Range(const std::string& value,
          OpType op,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) = 0;

    virtual const TargetBitmap
    Range(const std::string& lower_bound_value,
          bool lb_inclusive,
          const std::string& upper_bound_value,
          bool ub_inclusive,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) = 0;

    virtual const TargetBitmap
    PrefixMatch(const std::string_view prefix, size_t total_num_rows) = 0;

    virtual const TargetBitmap
    PatternMatch(const std::string& pattern,
                 proto::plan::OpType op,
                 size_t total_num_rows) = 0;

    virtual std::optional<std::string>
    Reverse_Lookup(size_t offset,
                   size_t total_num_rows,
                   const TargetBitmap& valid_bitset,
                   const int32_t* idx_to_offsets_ptr,
                   size_t idx_to_offsets_size) const = 0;

    virtual bool
    Reverse_Lookup(size_t offset,
                   size_t total_num_rows,
                   const TargetBitmap& valid_bitset,
                   const int32_t* idx_to_offsets_ptr,
                   size_t idx_to_offsets_size,
                   std::string& output) const = 0;

    virtual int64_t
    Size() = 0;

    // Returns the memory usage in bytes for this impl
    virtual int64_t
    ByteSize() const = 0;
};

class StringIndexSortMemoryImpl : public StringIndexSortImpl {
 public:
    using PostingList = folly::small_vector<uint32_t, 4>;

    void
    BuildFromRawData(size_t n,
                     const std::string* values,
                     const bool* valid_data,
                     TargetBitmap& valid_bitset,
                     std::vector<int32_t>& idx_to_offsets);

    void
    BuildFromFieldData(const std::vector<FieldDataPtr>& field_datas,
                       size_t total_num_rows,
                       TargetBitmap& valid_bitset,
                       std::vector<int32_t>& idx_to_offsets);

    void
    BuildFromArrayDataNested(const std::vector<FieldDataPtr>& field_datas,
                             size_t total_num_rows,
                             TargetBitmap& valid_bitset,
                             std::vector<int32_t>& idx_to_offsets);

    // Serialize to binary format
    // The binary format is : [unique_count][string_offsets][string_data][post_list_offsets][post_list_data][magic_code]
    // string_offsets: array of offsets into string_data section
    // string_data: str_len1, str1, str_len2, str2, ...
    // post_list_offsets: array of offsets into post_list_data section
    // post_list_data: post_list_len1, row_id1, row_id2, ..., post_list_len2, row_id1, row_id2, ...
    void
    SerializeToBinary(uint8_t* ptr, size_t& offset) const;

    // Size and format version of the SerializeToBinary output.
    StringIndexSortPayloadPlan
    PlanSerialization() const;

    void
    LoadFromBinary(const BinarySet& binary_set,
                   size_t total_num_rows,
                   TargetBitmap& valid_bitset,
                   std::vector<int32_t>& idx_to_offsets) override;

    void
    LoadFromData(const uint8_t* data,
                 size_t data_size,
                 size_t total_num_rows,
                 TargetBitmap& valid_bitset,
                 std::vector<int32_t>& idx_to_offsets) override;

    const TargetBitmap
    In(size_t n,
       const std::string* values,
       size_t total_num_rows,
       const TargetBitmap& valid_bitset,
       const int32_t* positions) override;

    const TargetBitmap
    NotIn(size_t n,
          const std::string* values,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) override;

    const TargetBitmap
    IsNull(size_t total_num_rows, const TargetBitmap& valid_bitset) override;

    TargetBitmap
    IsNotNull(const TargetBitmap& valid_bitset) override;

    const TargetBitmap
    Range(const std::string& value,
          OpType op,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) override;

    const TargetBitmap
    Range(const std::string& lower_bound_value,
          bool lb_inclusive,
          const std::string& upper_bound_value,
          bool ub_inclusive,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) override;

    const TargetBitmap
    PrefixMatch(const std::string_view prefix, size_t total_num_rows) override;

    const TargetBitmap
    PatternMatch(const std::string& pattern,
                 proto::plan::OpType op,
                 size_t total_num_rows) override;

    std::optional<std::string>
    Reverse_Lookup(size_t offset,
                   size_t total_num_rows,
                   const TargetBitmap& valid_bitset,
                   const int32_t* idx_to_offsets_ptr,
                   size_t idx_to_offsets_size) const override;

    bool
    Reverse_Lookup(size_t offset,
                   size_t total_num_rows,
                   const TargetBitmap& valid_bitset,
                   const int32_t* idx_to_offsets_ptr,
                   size_t idx_to_offsets_size,
                   std::string& output) const override;

    int64_t
    Size() override;

    int64_t
    ByteSize() const override;

 private:
    // Ordinals of the unique values equal to any of `values`, ascending.
    std::vector<size_t>
    MatchedOrdinals(size_t n, const std::string* values) const;

    // Helper to find the range of unique values that start with a prefix
    std::pair<size_t, size_t>
    FindPrefixRange(const std::string& prefix) const;

    // Check if value matches pattern based on op type
    bool
    MatchValue(std::string_view value,
               const std::string& pattern,
               proto::plan::OpType op) const;

    void
    BuildFromMap(std::map<std::string, PostingList>&& unique_map,
                 size_t total_num_rows,
                 std::vector<int32_t>& idx_to_offsets);

    // Keep unique_values_ and posting_lists_ separated for cache efficiency
    // Sorted unique values
    std::vector<std::string> unique_values_;
    // Corresponding posting lists
    std::vector<PostingList> posting_lists_;
};

class StringIndexSortMmapImpl : public StringIndexSortImpl {
 public:
    ~StringIndexSortMmapImpl();

    // Helper struct to access separated string and posting list data
    struct MmapEntry {
        const char* str_data_ptr;            // Pointer to string data
        const uint32_t* post_list_data_ptr;  // Pointer to posting list data
        uint32_t str_len;                    // String length
        uint32_t post_list_len;              // Posting list length

        MmapEntry() = default;

        MmapEntry(const uint8_t* str_ptr, const uint8_t* post_list_ptr) {
            // Read string length and data pointer
            str_len = *reinterpret_cast<const uint32_t*>(str_ptr);
            str_data_ptr =
                reinterpret_cast<const char*>(str_ptr + sizeof(uint32_t));

            // Read posting list length and data pointer
            post_list_len = *reinterpret_cast<const uint32_t*>(post_list_ptr);
            post_list_data_ptr = reinterpret_cast<const uint32_t*>(
                post_list_ptr + sizeof(uint32_t));
        }

        std::string_view
        get_string_view() const {
            return std::string_view(str_data_ptr, str_len);
        }

        size_t
        get_posting_list_len() const {
            return post_list_len;
        }

        uint32_t
        get_row_id(size_t idx) const {
            return post_list_data_ptr[idx];
        }

        template <typename Func>
        void
        for_each_row_id(Func func) const {
            for (uint32_t i = 0; i < post_list_len; ++i) {
                func(post_list_data_ptr[i]);
            }
        }
    };

    void
    LoadFromBinary(const BinarySet& binary_set,
                   size_t total_num_rows,
                   TargetBitmap& valid_bitset,
                   std::vector<int32_t>& idx_to_offsets) override;

    void
    LoadFromData(const uint8_t* data,
                 size_t data_size,
                 size_t total_num_rows,
                 TargetBitmap& valid_bitset,
                 std::vector<int32_t>& idx_to_offsets) override;

    /// Load from an already-written mmap file (file written externally).
    void
    LoadFromFile(size_t data_size,
                 size_t total_num_rows,
                 TargetBitmap& valid_bitset,
                 std::vector<int32_t>& idx_to_offsets,
                 bool skip_idx_to_offsets = false);

    /// Load from a heap buffer (takes ownership). Uses same zero-copy
    /// pointer access as mmap path — no data duplication.
    void
    LoadFromBuffer(std::vector<uint8_t>&& buffer,
                   size_t total_num_rows,
                   TargetBitmap& valid_bitset,
                   std::vector<int32_t>& idx_to_offsets);

    void
    SetMmapFilePath(const std::string& filepath) {
        mmap_filepath_ = filepath;
    }

    const TargetBitmap
    In(size_t n,
       const std::string* values,
       size_t total_num_rows,
       const TargetBitmap& valid_bitset,
       const int32_t* positions) override;

    const TargetBitmap
    NotIn(size_t n,
          const std::string* values,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) override;

    const TargetBitmap
    IsNull(size_t total_num_rows, const TargetBitmap& valid_bitset) override;

    TargetBitmap
    IsNotNull(const TargetBitmap& valid_bitset) override;

    const TargetBitmap
    Range(const std::string& value,
          OpType op,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) override;

    const TargetBitmap
    Range(const std::string& lower_bound_value,
          bool lb_inclusive,
          const std::string& upper_bound_value,
          bool ub_inclusive,
          size_t total_num_rows,
          const TargetBitmap& valid_bitset,
          const int32_t* positions) override;

    const TargetBitmap
    PrefixMatch(const std::string_view prefix, size_t total_num_rows) override;

    const TargetBitmap
    PatternMatch(const std::string& pattern,
                 proto::plan::OpType op,
                 size_t total_num_rows) override;

    std::optional<std::string>
    Reverse_Lookup(size_t offset,
                   size_t total_num_rows,
                   const TargetBitmap& valid_bitset,
                   const int32_t* idx_to_offsets_ptr,
                   size_t idx_to_offsets_size) const override;

    bool
    Reverse_Lookup(size_t offset,
                   size_t total_num_rows,
                   const TargetBitmap& valid_bitset,
                   const int32_t* idx_to_offsets_ptr,
                   size_t idx_to_offsets_size,
                   std::string& output) const override;

    int64_t
    Size() override;

    int64_t
    ByteSize() const override;

 private:
    // Ordinals of the unique values equal to any of `values`, ascending.
    std::vector<size_t>
    MatchedOrdinals(size_t n, const std::string* values) const;

    // Posting accessors for selecting the rows of unique value ordinals.
    auto
    PostingSize() const {
        return [this](size_t i) {
            return static_cast<size_t>(GetEntry(i).get_posting_list_len());
        };
    }

    auto
    SetRows() const {
        return [this](TargetBitmap& bitset, size_t i, bool value) {
            // Literal values keep the per-row write a plain set or reset.
            if (value) {
                GetEntry(i).for_each_row_id(
                    [&](uint32_t row) { bitset[row] = true; });
            } else {
                GetEntry(i).for_each_row_id(
                    [&](uint32_t row) { bitset[row] = false; });
            }
        };
    }

    // Check if value matches pattern based on op type
    bool
    MatchValue(std::string_view value,
               const std::string& pattern,
               proto::plan::OpType op) const;

    // Binary search helpers
    size_t
    LowerBound(const std::string_view& value) const;

    size_t
    UpperBound(const std::string_view& value) const;

    // Find the range [start, end) of unique values that start with a prefix
    std::pair<size_t, size_t>
    FindPrefixRange(const std::string& prefix) const;

    MmapEntry
    GetEntry(size_t idx) const {
        const uint8_t* str_ptr =
            string_data_start_ +
            string_table_.Unwrap(idx, string_offsets_[idx]);
        const uint8_t* post_list_ptr =
            post_list_data_start_ +
            post_list_table_.Unwrap(idx, post_list_offsets_[idx]);
        return MmapEntry(str_ptr, post_list_ptr);
    }

    void
    SetParsedData(ParsedData&& parsed);

 private:
    void
    MmapAndParse(size_t data_size,
                 size_t total_num_rows,
                 TargetBitmap& valid_bitset,
                 std::vector<int32_t>& idx_to_offsets,
                 bool skip_idx_to_offsets = false);

    char* mmap_data_ = nullptr;
    size_t mmap_size_ = 0;
    size_t data_size_ = 0;  // Actual data size without padding
    std::string mmap_filepath_;
    std::vector<uint8_t> owned_data_;  // heap buffer for non-mmap path
    size_t unique_count_ = 0;

    // Pointers to different sections in mmap'd data
    const uint32_t* string_offsets_ = nullptr;
    const uint8_t* string_data_start_ = nullptr;
    const uint32_t* post_list_offsets_ = nullptr;
    const uint8_t* post_list_data_start_ = nullptr;
    StringIndexSortOffsetTable string_table_;
    StringIndexSortOffsetTable post_list_table_;
};

using StringIndexSortPtr = std::unique_ptr<StringIndexSort>;

inline StringIndexSortPtr
CreateStringIndexSort(const storage::FileManagerContext& file_manager_context =
                          storage::FileManagerContext(),
                      bool is_nested_index = false) {
    return std::make_unique<StringIndexSort>(file_manager_context,
                                             is_nested_index);
}

}  // namespace milvus::index
