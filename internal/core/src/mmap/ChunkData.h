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

#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "common/Array.h"
#include "common/ColumnarArrayChunkBuilder.h"
#include "common/ArrayValue.h"
#include "common/ChunkWriter.h"
#include "common/FastMem.h"
#include "common/Utils.h"
#include "common/VectorTrait.h"
#include "storage/MmapManager.h"
#include "common/EasyAssert.h"

namespace milvus {
/**
 * @brief FixedLengthChunk
 */
template <typename Type>
struct FixedLengthChunk {
 public:
    FixedLengthChunk() = delete;
    explicit FixedLengthChunk(const uint64_t size,
                              storage::MmapChunkDescriptorPtr descriptor)
        : mmap_descriptor_(descriptor), size_(size) {
        auto mcm = storage::MmapManager::GetInstance().GetMmapChunkManager();
        data_ = (Type*)(mcm->Allocate(mmap_descriptor_, sizeof(Type) * size));
        if (!(data_ != nullptr)) {
            ThrowInfo(ErrorCode::MmapError,
                      "failed to create a mmapchunk, map_size={}",
                      sizeof(Type) * size);
        }
    };
    void*
    data() {
        return data_;
    };
    size_t
    size() {
        return size_;
    };
    const Type&
    view(const int i) const {
        return data_[i];
    };

 private:
    int64_t size_ = 0;
    Type* data_ = nullptr;
    storage::MmapChunkDescriptorPtr mmap_descriptor_ = nullptr;
};
// Memory for the batches written into one VariableLengthChunk of Array,
// ArrayValue or VectorArray. Each batch gets one allocation: from the mmap
// chunk manager when the column is mmapped, from the heap otherwise. A heap
// allocation is owned here and freed with the chunk, so a chunk must declare
// this member before the views and Chunk objects that point into it.
class ChunkBatchMemory {
 public:
    explicit ChunkBatchMemory(storage::MmapChunkDescriptorPtr mmap_descriptor)
        : mmap_descriptor_(std::move(mmap_descriptor)) {
    }

    char*
    Allocate(size_t bytes) {
        if (mmap_descriptor_ == nullptr) {
            std::unique_ptr<char[]> block(new char[bytes]);
            heap_blocks_.push_back(std::move(block));
            return heap_blocks_.back().get();
        }
        auto mcm = storage::MmapManager::GetInstance().GetMmapChunkManager();
        auto* block =
            static_cast<char*>(mcm->Allocate(mmap_descriptor_, bytes));
        if (block == nullptr) {
            ThrowInfo(ErrorCode::MmapError,
                      "failed to allocate {} bytes from mmap_manager",
                      bytes);
        }
        return block;
    }

 private:
    // Null when the column is not mmapped.
    storage::MmapChunkDescriptorPtr mmap_descriptor_;
    std::vector<std::unique_ptr<char[]>> heap_blocks_;
};

class ChunkBatchTarget : public ChunkTarget {
 public:
    ChunkBatchTarget(char* data, size_t size) : data_(data), size_(size) {
    }

    void
    write(const void* data, size_t size) override {
        AssertInfo(position_ <= size_ && size <= size_ - position_,
                   "array batch write exceeds allocated size {}",
                   size_);
        if (size != 0) {
            milvus::fastmem::FastMemcpy(data_ + position_, data, size);
        }
        position_ += size;
    }

    char*
    release() override {
        return data_;
    }

    size_t
    tell() override {
        return position_;
    }

 private:
    char* data_;
    size_t size_;
    size_t position_{0};
};

/**
 * @brief VariableLengthChunk
 */
template <typename Type>
struct VariableLengthChunk {
    static_assert(IsVariableTypeSupportInChunk<Type>);

 public:
    VariableLengthChunk() = delete;
    explicit VariableLengthChunk(const uint64_t size,
                                 storage::MmapChunkDescriptorPtr descriptor)
        : mmap_descriptor_(descriptor), size_(size) {
        data_ = FixedVector<ChunkViewType<Type>>(size);
    };
    inline void
    set(const Type* src,
        uint32_t begin,
        uint32_t length,
        const std::optional<CheckDataValid>& check_data_valid = std::nullopt) {
        ThrowInfo(
            ErrorCode::UnexpectedError,
            "{}",
            std::string("set should be a template specialization function"));
    }
    const ChunkViewType<Type>&
    view(const int i) const {
        return data_[i];
    }
    void*
    data() {
        return data_.data();
    };
    size_t
    size() {
        return size_;
    };

 private:
    int64_t size_ = 0;
    FixedVector<ChunkViewType<Type>> data_;
    storage::MmapChunkDescriptorPtr mmap_descriptor_ = nullptr;
};

template <>
struct VariableLengthChunk<ArrayValue> {
 public:
    VariableLengthChunk() = delete;

    explicit VariableLengthChunk(
        const uint64_t size, storage::MmapChunkDescriptorPtr mmap_descriptor)
        : size_(size), memory_(std::move(mmap_descriptor)), data_(size) {
    }

    void
    set(const ArrayValue* src,
        uint32_t begin,
        uint32_t length,
        const std::optional<CheckDataValid>& check_data_valid = std::nullopt) {
        AssertInfo(begin <= size_ && length <= size_ - begin,
                   "failed to set nested ARRAY chunk with length {} from "
                   "begin {}, chunk size={}",
                   length,
                   begin,
                   size_);
        if (length == 0) {
            return;
        }

        std::vector<uint8_t> valid_data;
        if (check_data_valid.has_value()) {
            valid_data.resize(length);
            for (uint32_t i = 0; i < length; ++i) {
                valid_data[i] = check_data_valid.value()(begin + i);
            }
        }

        auto chunk = CreateColumnarArrayChunkFromValues(
            std::span<const ArrayValue>(src, length),
            std::span<const uint8_t>(valid_data.data(), valid_data.size()),
            [this](size_t bytes) { return memory_.Allocate(bytes); });
        blocks_.push_back(chunk);
        for (size_t i = 0; i < length; ++i) {
            data_[begin + i] = chunk->View(i);
        }
    }

    void
    set_rows(std::span<const ScalarFieldProto* const> rows,
             size_t begin,
             const std::shared_ptr<const proto::schema::TypeSchema>& type) {
        AssertInfo(begin <= size_ && rows.size() <= size_ - begin,
                   "failed to set nested ARRAY chunk with length {} from "
                   "begin {}, chunk size={}",
                   rows.size(),
                   begin,
                   size_);
        if (rows.empty()) {
            return;
        }

        auto chunk = CreateColumnarArrayChunkFromProtoRows(
            rows, type, [this](size_t bytes) {
                return memory_.Allocate(bytes);
            });
        blocks_.push_back(chunk);
        for (size_t i = 0; i < rows.size(); ++i) {
            data_[begin + i] = chunk->View(i);
        }
    }

    const ArrayValueView&
    view(const int i) const {
        return data_[i];
    }

    void*
    data() {
        return data_.data();
    }

    size_t
    size() {
        return size_;
    }

 private:
    int64_t size_{0};
    // Outlives data_ and blocks_, which point into it.
    ChunkBatchMemory memory_;
    FixedVector<ArrayValueView> data_;
    std::vector<ColumnarArrayChunk::Ptr> blocks_;
};

template <>
struct VariableLengthChunk<Array> {
 public:
    VariableLengthChunk() = delete;

    explicit VariableLengthChunk(const uint64_t size,
                                 storage::MmapChunkDescriptorPtr descriptor)
        : size_(size), memory_(std::move(descriptor)), data_(size) {
    }

    void
    set(const Array* src,
        uint32_t begin,
        uint32_t length,
        const std::optional<CheckDataValid>& check_data_valid = std::nullopt) {
        AssertInfo(
            begin + length <= size_,
            "failed to set a chunk with length: {} from begin {}, map_size={}",
            length,
            begin,
            size_);
        if (length == 0) {
            return;
        }
        auto type = std::make_shared<proto::schema::TypeSchema>();
        type->set_nullable(true);
        auto element_type = DataType::BOOL;
        for (uint32_t i = 0; i < length; ++i) {
            if ((!check_data_valid || (*check_data_valid)(begin + i)) &&
                src[i].get_element_type() != DataType::NONE) {
                element_type = src[i].get_element_type();
                type->mutable_array_element()->set_nullable(
                    src[i].is_element_nullable());
                break;
            }
        }
        type->mutable_array_element()->set_leaf_type(
            static_cast<proto::schema::DataType>(element_type));
        std::vector<ScalarFieldProto> protos(length);
        std::vector<const ScalarFieldProto*> rows(length);
        for (uint32_t i = 0; i < length; ++i) {
            if ((!check_data_valid || (*check_data_valid)(begin + i)) &&
                src[i].get_element_type() != DataType::NONE) {
                AssertInfo(src[i].is_element_nullable() ==
                               type->array_element().nullable(),
                           "array element nullability differs within a batch");
                protos[i] = src[i].output_data();
            }
            rows[i] = &protos[i];
        }
        set_rows(rows, begin, type);
    }

    void
    set_rows(std::span<const ScalarFieldProto* const> rows,
             size_t begin,
             const std::shared_ptr<const proto::schema::TypeSchema>& type) {
        AssertInfo(begin <= size_ && rows.size() <= size_ - begin,
                   "failed to set ARRAY chunk with length {} from begin {}, "
                   "chunk size={}",
                   rows.size(),
                   begin,
                   size_);
        if (rows.empty()) {
            return;
        }
        auto chunk = CreateColumnarArrayChunkFromProtoRows(
            rows, type, [this](size_t bytes) {
                return memory_.Allocate(bytes);
            });
        blocks_.push_back(chunk);
        for (size_t i = 0; i < rows.size(); ++i) {
            data_[begin + i] = chunk->LegacyView(i);
        }
    }

    const ArrayView&
    view(const int i) const {
        return data_[i];
    }

    void*
    data() {
        return data_.data();
    }

    size_t
    size() {
        return size_;
    }

 private:
    int64_t size_{0};
    // Outlives data_, which points into it.
    ChunkBatchMemory memory_;
    FixedVector<ArrayView> data_;
    std::vector<ColumnarArrayChunk::Ptr> blocks_;
};

template <>
struct VariableLengthChunk<VectorArray> {
 public:
    VariableLengthChunk() = delete;

    explicit VariableLengthChunk(const uint64_t size,
                                 storage::MmapChunkDescriptorPtr descriptor)
        : size_(size), memory_(std::move(descriptor)), data_(size) {
    }

    void
    set(const VectorArray* src,
        uint32_t begin,
        uint32_t length,
        const std::optional<CheckDataValid>& check_data_valid = std::nullopt) {
        AssertInfo(begin <= size_ && length <= size_ - begin,
                   "failed to set VECTOR_ARRAY chunk with length {} from "
                   "begin {}, chunk size={}",
                   length,
                   begin,
                   size_);
        if (length == 0) {
            return;
        }

        FixedVector<bool> valid_data(length, true);
        std::vector<VectorArrayView> rows(length);
        const VectorArray* first = nullptr;
        for (uint32_t i = 0; i < length; ++i) {
            valid_data[i] = !check_data_valid || (*check_data_valid)(begin + i);
            if (!valid_data[i]) {
                continue;
            }
            const auto& row = src[i];
            if (first == nullptr) {
                first = &row;
            }
            rows[i] = VectorArrayView(const_cast<char*>(row.data()),
                                      row.dim(),
                                      row.length(),
                                      row.byte_size(),
                                      row.get_element_type(),
                                      row.element_validity_view(),
                                      row.is_element_nullable());
        }
        if (first == nullptr) {
            for (uint32_t i = 0; i < length; ++i) {
                data_[begin + i] = VectorArrayView();
            }
            return;
        }
        const auto nullable = check_data_valid.has_value();
        const auto element_nullable = first->is_element_nullable();
        const auto validity =
            nullable ? ValidityView::FromExpanded(valid_data.data())
                     : ValidityView{};
        const auto bytes =
            VectorArrayChunkSize(rows, nullable, element_nullable, validity);
        auto* buffer = memory_.Allocate(bytes);
        auto target = std::make_shared<ChunkBatchTarget>(buffer, bytes);
        WriteVectorArrayChunk(
            rows, validity, target, nullable, element_nullable);
        auto chunk =
            std::make_shared<VectorArrayChunk>(first->dim(),
                                               length,
                                               buffer,
                                               bytes,
                                               first->get_element_type(),
                                               nullptr,
                                               nullable,
                                               element_nullable);
        blocks_.push_back(chunk);
        for (uint32_t i = 0; i < length; ++i) {
            data_[begin + i] =
                valid_data[i] ? chunk->View(i) : VectorArrayView();
        }
    }

    const VectorArrayView&
    view(const int i) const {
        return data_[i];
    }

    void*
    data() {
        return data_.data();
    }

    size_t
    size() {
        return size_;
    }

 private:
    int64_t size_{0};
    // Outlives data_, which points into it.
    ChunkBatchMemory memory_;
    FixedVector<VectorArrayView> data_;
    std::vector<std::shared_ptr<const VectorArrayChunk>> blocks_;
};

// Template specialization for string
template <>
inline void
VariableLengthChunk<std::string>::set(
    const std::string* src,
    uint32_t begin,
    uint32_t length,
    const std::optional<CheckDataValid>& check_data_valid) {
    auto mcm = storage::MmapManager::GetInstance().GetMmapChunkManager();
    AssertInfo(
        begin + length <= size_,
        "failed to set a chunk with length: {} from beign {}, map_size={}",
        length,
        begin,
        size_);
    size_t total_size = 0;
    size_t padding_size = 1;
    for (auto i = 0; i < length; i++) {
        total_size += src[i].size() + padding_size;
    }
    auto buf = (char*)mcm->Allocate(mmap_descriptor_, total_size);
    if (buf == nullptr) {
        ThrowInfo(ErrorCode::MmapError,
                  "failed to allocate memory from mmap_manager.");
    }
    for (auto i = 0, offset = 0; i < length; i++) {
        auto data_size = src[i].size() + padding_size;
        // string/varchar has default value, only take care of empty case
        if (src[i].empty()) {
            data_[i + begin] = std::string_view("");
        } else {
            char* data_ptr = buf + offset;
            milvus::fastmem::FastMemcpy(data_ptr, src[i].data(), src[i].size());
            data_[i + begin] = std::string_view(data_ptr, src[i].size());
        }
        offset += data_size;
    }
}

// Template specialization for sparse vector
template <>
inline void
VariableLengthChunk<knowhere::sparse::SparseRow<SparseValueType>>::set(
    const knowhere::sparse::SparseRow<SparseValueType>* src,
    uint32_t begin,
    uint32_t length,
    const std::optional<CheckDataValid>& check_data_valid) {
    auto mcm = storage::MmapManager::GetInstance().GetMmapChunkManager();
    AssertInfo(
        begin + length <= size_,
        "failed to set a chunk with length: {} from beign {}, map_size={}",
        length,
        begin,
        size_);

    size_t total_size = 0;
    for (auto i = 0; i < length; i++) {
        total_size += src[i].data_byte_size();
    }
    auto buf = (uint8_t*)mcm->Allocate(mmap_descriptor_, total_size);
    if (buf == nullptr) {
        ThrowInfo(ErrorCode::MmapError,
                  "failed to allocate memory from mmap_manager.");
    }
    for (auto i = 0, offset = 0; i < length; i++) {
        auto data_size = src[i].data_byte_size();
        uint8_t* data_ptr = buf + offset;
        milvus::fastmem::FastMemcpy(
            data_ptr, (uint8_t*)src[i].data(), data_size);
        data_[i + begin] = knowhere::sparse::SparseRow<SparseValueType>(
            src[i].size(), data_ptr, false);
        offset += data_size;
    }
}

// Template specialization for json
template <>
inline void
VariableLengthChunk<Json>::set(
    const Json* src,
    uint32_t begin,
    uint32_t length,
    const std::optional<CheckDataValid>& check_data_valid) {
    auto mcm = storage::MmapManager::GetInstance().GetMmapChunkManager();
    AssertInfo(
        begin + length <= size_,
        "failed to set a chunk with length: {} from beign {}, map_size={}",
        length,
        begin,
        size_);
    size_t total_size = 0;
    size_t padding_size = simdjson::SIMDJSON_PADDING + 1;
    for (auto i = 0; i < length; i++) {
        total_size += src[i].size() + padding_size;
    }
    auto buf = (char*)mcm->Allocate(mmap_descriptor_, total_size);
    if (buf == nullptr) {
        ThrowInfo(ErrorCode::MmapError,
                  "failed to allocate memory from mmap_manager.");
    }
    for (auto i = 0, offset = 0; i < length; i++) {
        auto data_size = src[i].size() + padding_size;
        if ((check_data_valid.has_value() &&
             !check_data_valid.value()(i + begin)) ||
            src[i].size() == 0) {
            data_[i + begin] = Json();
        } else {
            char* data_ptr = buf + offset;
            std::strcpy(data_ptr, src[i].c_str());
            data_[i + begin] = Json(data_ptr, src[i].size());
        }
        offset += data_size;
    }
}

}  // namespace milvus
