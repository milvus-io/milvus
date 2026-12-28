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

#include <assert.h>
#include <stdint.h>
#include <sys/mman.h>
#include <unistd.h>
#include <chrono>
#include <cstddef>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/FieldData.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "folly/CancellationToken.h"
#include "index/IndexStats.h"
#include "index/IndexStructure.h"
#include "index/ScalarIndex.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileManager.h"
#include "storage/MemFileManagerImpl.h"

#if defined(__clang__) || defined(__GNUC__)
#define ALWAYS_INLINE inline __attribute__((always_inline))
#elif defined(_MSC_VER)
#define ALWAYS_INLINE __forceinline
#else
#define ALWAYS_INLINE inline
#endif

namespace milvus::index {

template <typename T>
class ScalarIndexSort : public ScalarIndex<T> {
    static_assert(std::is_arithmetic_v<T>,
                  "ScalarIndexSort only supports arithmetic types");

 public:
    explicit ScalarIndexSort(
        const storage::FileManagerContext& file_manager_context =
            storage::FileManagerContext(),
        bool is_nested_index = false);

    ~ScalarIndexSort() {
        if (is_mmap_ && mmap_data_ != nullptr && mmap_data_ != MAP_FAILED) {
            munmap(mmap_data_, mmap_size_);
            unlink(mmap_filepath_.c_str());
        }
        if (mmap_meta_data_ != nullptr && mmap_meta_data_ != MAP_FAILED) {
            munmap(mmap_meta_data_, mmap_meta_size_);
            unlink(mmap_meta_filepath_.c_str());
        }
    }

    BinarySet
    Serialize(const Config& config) override;

    void
    Load(const BinarySet& index_binary, const Config& config = {}) override;

    void
    Load(milvus::tracer::TraceContext ctx, const Config& config = {}) override;

    int64_t
    Count() override {
        return total_num_rows_;
    }

    ScalarIndexType
    GetIndexType() const override {
        return ScalarIndexType::STLSORT;
    }

    bool
    IsNestedIndex() const override {
        return is_nested_index_;
    }

    void
    Build(size_t n, const T* values, const bool* valid_data = nullptr) override;

    void
    Build(const Config& config = {}) override;

    const TargetBitmap
    In(size_t n, const T* values) override;

    const TargetBitmap
    NotIn(size_t n, const T* values) override;

    const TargetBitmap
    IsNull() override;

    // Declaring IsNotNull() here hides the base's row-count-aware
    // IsNotNull(int64_t) overload; keep it visible so a call through this
    // static type still finds it.
    using ScalarIndex<T>::IsNotNull;

    TargetBitmap
    IsNotNull() override;

    std::optional<BitmapValidity>
    SharedValidity() const override {
        AssertInfo(is_built_, "index has not been built");
        return BitmapValidity::Share(validity_kind_, valid_bitset_);
    }

    const TargetBitmap
    Range(const T& value, OpType op) override;

    const TargetBitmap
    Range(const T& lower_bound_value,
          bool lb_inclusive,
          const T& upper_bound_value,
          bool ub_inclusive) override;

    std::optional<T>
    Reverse_Lookup(size_t offset) const override;

    bool
    Reverse_Lookup(size_t offset, T& output) const override;

    int64_t
    Size() override {
        return (int64_t)size_;
    }

    bool
    Empty() const {
        return size_ == 0;
    }

    void
    ComputeByteSize() override {
        ScalarIndex<T>::ComputeByteSize();
        int64_t total = this->cached_byte_size_;

        // idx_to_offsets
        if (mmap_meta_data_ != nullptr) {
            total += mmap_meta_size_;
        } else {
            total += idx_to_offsets_.capacity() * sizeof(int32_t);
        }

        // valid_bitset_: TargetBitmap
        total += valid_bitset_->size_in_bytes();

        if (is_mmap_) {
            // mmap mode: add mmap size and filepath
            total += mmap_size_;
        } else {
            // memory mode: add data vector
            total += data_.capacity() * sizeof(IndexStructure<T>);
        }

        this->cached_byte_size_ = total;
    }

    IndexStatsPtr
    Upload(const Config& config = {}) override;

    const bool
    HasRawData() const override {
        return !is_nested_index_ && !is_array_field_;
    }

    void
    BuildWithFieldData(const std::vector<FieldDataPtr>& datas) override;

 private:
    void
    BuildWithArrayDataNested(const std::vector<FieldDataPtr>& datas);

    bool
    ShouldSkip(const T lower_value, const T upper_value, const OpType op);

    // The row -> sorted position map, or nullptr when it does not cover
    // every row.
    const int32_t*
    RowPositions() const;

    // IN (match) or NOT IN (!match) over `values`.
    TargetBitmap
    Membership(size_t n, const T* values, bool match) const;

    // Rows holding the entries in [first, last).
    TargetBitmap
    SelectPositions(const IndexStructure<T>* first,
                    const IndexStructure<T>* last) const;

 public:
    void
    LoadWithoutAssemble(const BinarySet& binary_set,
                        const Config& config) override;

    void
    WriteEntries(storage::IndexEntryWriter* writer) override;

    void
    LoadEntries(storage::IndexEntryReader& reader,
                const Config& config) override;

 public:
    // zero-cost data acess api
    ALWAYS_INLINE const IndexStructure<T>&
    operator[](size_t idx) const {
        assert(idx < size_);
        return data_ptr_[idx];
    }

    ALWAYS_INLINE const IndexStructure<T>*
    begin() const {
        return data_ptr_;
    }

    using const_iterator = const IndexStructure<T>*;
    using const_reverse_iterator = std::reverse_iterator<const_iterator>;

    ALWAYS_INLINE const_reverse_iterator
    rbegin() const {
        return const_reverse_iterator(end());
    }

    ALWAYS_INLINE const IndexStructure<T>*
    end() const {
        return end_ptr_;
    }

 private:
    /**
     * Write data to mmap file and setup mmap pointers.
     * Sets mmap_data_, mmap_size_, data_size_.
     */
    void
    SetupMmapFromData(const uint8_t* data,
                      size_t size,
                      milvus::proto::common::LoadPriority priority);

    // Map mmap_meta_filepath_ read-only as the published row -> position map.
    // Removes the file if it cannot be mapped.
    void
    MapOffsetsFile();

    // Check a persisted row -> position map in one pass and rebuild it and
    // valid_bitset_ from the entries if a valid row is misplaced. `token` is
    // the load's; the check, the rebuild, and the step between them that
    // opens the map for writing check it.
    void
    RepairPersistedRowPositions(const folly::CancellationToken& token);

    // Rebuild the map in `offsets` and valid_bitset_ from the entries.
    void
    RebuildRowPositions(int32_t* offsets,
                        const folly::CancellationToken& token);

    // Rebuild the mapped map in its local file and map it read-only again.
    void
    RebuildOffsetsFile(const folly::CancellationToken& token);

    void
    setup_data_pointers() const {
        if (is_mmap_) {
            data_ptr_ = reinterpret_cast<IndexStructure<T>*>(mmap_data_);
            size_ = data_size_ / sizeof(IndexStructure<T>);
            end_ptr_ = data_ptr_ + size_;
        } else {
            data_ptr_ = data_.data();
            end_ptr_ = data_ptr_ + data_.size();
            size_ = data_.size();
        }
    }

    int64_t field_id_ = 0;

    bool is_nested_index_ = false;
    bool is_array_field_ = false;
    bool is_built_ = false;
    Config config_;
    // idx_to_offsets: maps row_id → sorted offset.
    // Build/memory-load paths use the vector; mmap-load points into mmap_meta_data_.
    std::vector<int32_t> idx_to_offsets_;  // memory mode owner
    const int32_t* idx_to_offsets_ptr_ =
        nullptr;  // read accessor (vec or mmap)
    size_t idx_to_offsets_size_ = 0;
    // Whether idx_to_offsets_ holds -1 for every null row and a position in
    // the entries for every valid row, as IDX_TO_OFFSETS_EXACT states: true
    // once this index filled it from its entries, by a build, a load that
    // computes it, or a rebuild on the heap; false for a map loaded as
    // persisted. WriteEntries writes the key only when this holds and the
    // entries it writes, data_, are those entries.
    bool offsets_exact_ = false;

    std::shared_ptr<storage::DiskFileManagerImpl> disk_file_manager_;
    size_t total_num_rows_{0};
    // generate valid_bitset_ to speed up NotIn and IsNull and IsNotNull operate
    std::shared_ptr<TargetBitmap> valid_bitset_{
        std::make_shared<TargetBitmap>()};
    ValidityKind validity_kind_{ValidityKind::AllValid};

    // for ram and also used for building index.
    // Note: it should not be used directly for accessing data. Use data_ptr_ instead.
    std::vector<IndexStructure<T>> data_;

    // for mmap: index_data
    bool is_mmap_{false};
    int64_t mmap_size_ = 0;
    int64_t data_size_ = 0;
    // Note: it should not be used directly for accessing data. Use data_ptr_ instead.
    char* mmap_data_ = nullptr;
    std::string mmap_filepath_;

    // for mmap: idx_to_offsets
    char* mmap_meta_data_ = nullptr;
    int64_t mmap_meta_size_ = 0;
    std::string mmap_meta_filepath_;

    mutable const IndexStructure<T>* data_ptr_ = nullptr;
    mutable const IndexStructure<T>* end_ptr_ = nullptr;
    mutable size_t size_ = 0;

    std::chrono::time_point<std::chrono::system_clock> index_build_begin_;
};

template <typename T>
using ScalarIndexSortPtr = std::unique_ptr<ScalarIndexSort<T>>;

}  // namespace milvus::index

namespace milvus::index {
template <typename T>
inline ScalarIndexSortPtr<T>
CreateScalarIndexSort(const storage::FileManagerContext& file_manager_context =
                          storage::FileManagerContext(),
                      bool is_nested_index = false) {
    return std::make_unique<ScalarIndexSort<T>>(file_manager_context,
                                                is_nested_index);
}
}  // namespace milvus::index
