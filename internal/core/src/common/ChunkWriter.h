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
#include <simdjson.h>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/array/array_base.h"
#include "arrow/array/array_binary.h"
#include "arrow/array/array_primitive.h"
#include "arrow/buffer.h"
#include "arrow/record_batch.h"
#include "common/Chunk.h"
#include "common/ChunkTarget.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Json.h"
#include "common/Types.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"

namespace milvus {
// Borrow Arrow validity ranges and assemble only the requested output bytes.
class ChunkBitmap {
 public:
    void
    Append(const arrow::Array& array, size_t start, size_t count);

    void
    Write(ChunkTarget& target, uint8_t padding);

    void
    Copy(size_t offset, std::span<uint8_t> output) const;

 private:
    struct Range {
        const uint8_t* bits;
        size_t source_end;
        size_t end;
    };
    std::vector<Range> ranges_;
    uint8_t padding_ = 0;
};

class ChunkWriterBase {
 public:
    explicit ChunkWriterBase(bool nullable) : nullable_(nullable) {
    }

    virtual ~ChunkWriterBase() = default;

    virtual std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& data) = 0;

    virtual void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) = 0;

 protected:
    void
    WriteValidity(const arrow::ArrayVector& arrays, ChunkTarget& target);

    ChunkBitmap validity_;
    size_t row_nums_ = 0;
    bool nullable_ = false;
};

template <typename ArrowType, typename T>
class ChunkWriter final : public ChunkWriterBase {
 public:
    ChunkWriter(int dim, bool nullable) : ChunkWriterBase(nullable), dim_(dim) {
    }

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override {
        size_t size = 0;
        size_t row_nums = 0;
        for (const auto& data : array_vec) {
            row_nums += data->length();
            auto array = std::static_pointer_cast<ArrowType>(data);
            size += array->length() * dim_ * sizeof(T);
        }
        if (nullable_) {
            size += (row_nums + 7) / 8;
        }
        row_nums_ = row_nums;
        return {size, row_nums};
    }

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override {
        // Chunk layout:
        // 1. Null bitmap (if nullable_=true): Indicates which values are null
        // 2. Data values: Contiguous storage of data elements in the order:
        //    data1, data2, ..., dataN where each data element has size dim_*sizeof(T)
        WriteValidity(array_vec, *target);

        for (const auto& data : array_vec) {
            auto array = std::static_pointer_cast<ArrowType>(data);
            auto data_ptr = array->raw_values();
            target->WriteView(data_ptr, array->length() * dim_ * sizeof(T));
        }
    }

 private:
    const int64_t dim_;
};

template <typename T>
class NullableVectorChunkWriter final : public ChunkWriterBase {
 public:
    NullableVectorChunkWriter(int64_t dim, bool nullable)
        : ChunkWriterBase(nullable), dim_(dim) {
        Assert(nullable && "NullableVectorChunkWriter requires nullable=true");
    }

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override {
        size_t size = 0;
        size_t row_nums = 0;

        for (const auto& data : array_vec) {
            row_nums += data->length();
            auto binary_array =
                std::static_pointer_cast<arrow::BinaryArray>(data);
            int64_t valid_count = data->length() - binary_array->null_count();
            size += valid_count * dim_ * sizeof(T);
        }

        // null bitmap size
        size += (row_nums + 7) / 8;
        row_nums_ = row_nums;
        return {size, row_nums};
    }

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override {
        WriteValidity(array_vec, *target);

        for (const auto& data : array_vec) {
            auto binary_array =
                std::static_pointer_cast<arrow::BinaryArray>(data);
            auto data_offset = binary_array->value_offset(0);
            auto data_ptr = binary_array->value_data()->data() + data_offset;
            int64_t valid_count = data->length() - binary_array->null_count();
            target->WriteView(data_ptr, valid_count * dim_ * sizeof(T));
        }
    }

 private:
    const int64_t dim_;
};

template <>
inline void
ChunkWriter<arrow::BooleanArray, bool>::WriteToTarget(
    const arrow::ArrayVector& array_vec,
    const std::shared_ptr<ChunkTarget>& target) {
    WriteValidity(array_vec, *target);

    for (const auto& data : array_vec) {
        auto array = std::dynamic_pointer_cast<arrow::BooleanArray>(data);
        if (array->length() != 0) {
            target->WriteBooleans(
                array->values()->data(), array->offset(), array->length());
        }
    }
}

class StringChunkWriter : public ChunkWriterBase {
 public:
    using ChunkWriterBase::ChunkWriterBase;

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override;

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override;

 private:
    // Pre-computed absolute offsets (offsets_[i] = byte offset of row i from
    // chunk start, offsets_[row_nums_] = end offset). Populated in
    // CalculateSize, consumed in WriteToTarget together with borrowed Arrow
    // payload segments while the input array_vec is still alive.
    std::vector<uint32_t> offsets_;
    std::vector<std::pair<const uint8_t*, size_t>> payload_segments_;
};

class JSONChunkWriter : public ChunkWriterBase {
 public:
    using ChunkWriterBase::ChunkWriterBase;

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override;

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override;

 private:
    // Same shape as StringChunkWriter::offsets_. No per-row simdjson padding
    // buffer is kept — we write Arrow bytes directly and emit a single
    // SIMDJSON_PADDING region at the tail.
    std::vector<uint32_t> offsets_;
    std::vector<std::pair<const uint8_t*, size_t>> payload_segments_;
};

class GeometryChunkWriter : public ChunkWriterBase {
 public:
    using ChunkWriterBase::ChunkWriterBase;

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override;

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override;

 private:
    std::vector<uint32_t> offsets_;
    std::vector<std::pair<const uint8_t*, size_t>> payload_segments_;
};

class ArrayChunkWriter : public ChunkWriterBase {
 public:
    ArrayChunkWriter(const milvus::DataType element_type, bool nullable)
        : ChunkWriterBase(nullable), element_type_(element_type) {
    }

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override;

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override;

 private:
    friend class ChunkWritePlan;

    // Copies a range of the prepared payload, relative to its first row.
    void
    CopyPayload(size_t offset, std::span<uint8_t> output) const;

    const milvus::DataType element_type_;
    // Parsed protobufs cached by CalculateSize so WriteToTarget does not
    // pay a second ScalarFieldProto parse per row.
    std::vector<Array> cached_arrays_;
    // Interleaved [off0, len0, off1, len1, ..., offN-1, lenN-1, offN] header.
    // Populated by CalculateSize so WriteToTarget can emit the whole
    // header in a single target->write call.
    std::vector<uint32_t> header_;
};

class ColumnarArrayChunkWriter final : public ChunkWriterBase {
 public:
    explicit ColumnarArrayChunkWriter(proto::schema::TypeSchema type);

    ~ColumnarArrayChunkWriter() override;

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override;

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override;

 private:
    struct Impl;

    proto::schema::TypeSchema type_;
    std::unique_ptr<Impl> impl_;
};

class VectorArrayChunkWriter : public ChunkWriterBase {
 public:
    VectorArrayChunkWriter(int64_t dim,
                           const milvus::DataType element_type,
                           bool nullable,
                           bool element_nullable = false,
                           std::string field_name = "")
        : ChunkWriterBase(nullable),
          dim_(dim),
          element_type_(element_type),
          element_nullable_(element_nullable),
          field_name_(std::move(field_name)) {
    }

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override;

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override;

 private:
    const int64_t dim_;
    const milvus::DataType element_type_;
    const bool element_nullable_;
    const std::string field_name_;
    std::vector<uint32_t> offsets_lens_;
    std::vector<uint32_t> logical_lengths_;
    ChunkBitmap element_validity_;
};

class SparseFloatVectorChunkWriter : public ChunkWriterBase {
 public:
    using ChunkWriterBase::ChunkWriterBase;

    std::pair<size_t, size_t>
    CalculateSize(const arrow::ArrayVector& array_vec) override;

    void
    WriteToTarget(const arrow::ArrayVector& array_vec,
                  const std::shared_ptr<ChunkTarget>& target) override;

 private:
    std::vector<uint64_t> offsets_;
};

// Inspect the column group once, before any Arrow data is loaded.
class ChunkWriteMemoryEstimate {
 public:
    ChunkWriteMemoryEstimate(
        const std::unordered_map<FieldId, FieldMeta>& fields, bool use_mmap);

    // Sequentially serialized cells share one set of staging buffers.
    static int64_t
    MmapBufferBytes(size_t cell_count = 1) noexcept;

    bool
    HasArray() const noexcept {
        return has_array_;
    }

    // Write buffers and row tables retained until the mmap write completes.
    size_t
    MmapBytes(size_t rows) const noexcept {
        return fixed_bytes_ + rows * bytes_per_row_;
    }

 private:
    size_t fixed_bytes_{0};
    size_t bytes_per_row_{0};
    bool has_array_{false};
};

// A reusable buffer that holds the raw chunk memory and its mmap guard.
// This can be used to create multiple Chunk instances that share the same
// underlying memory.
struct ChunkBuffer {
    char* data{nullptr};
    size_t size{0};
    size_t row_nums{0};
    std::shared_ptr<ChunkMmapGuard> guard;
};

// Build a chunk buffer from Arrow arrays, but do not materialize the Chunk
// object yet. This is useful when multiple Chunk instances need to share
// the same underlying memory.
ChunkBuffer
CreateChunkBuffer(
    const FieldMeta& field_meta,
    const arrow::ArrayVector& array_vec,
    bool mmap_populate = true,
    const std::string& file_path = "",
    proto::common::LoadPriority load_priority =
        proto::common::LoadPriority::HIGH,
    MmapChunkWritebackMode writeback_mode = MmapChunkWritebackMode::Disabled,
    const ChunkWriteContext& context = {});

// Create a Chunk view from an existing ChunkBuffer. Multiple Chunk instances
// created from the same buffer will share the same underlying memory via
// the shared ChunkMmapGuard in the buffer.
std::unique_ptr<Chunk>
MakeChunkFromBuffer(const FieldMeta& field_meta,
                    const ChunkBuffer& buffer,
                    size_t row_nums_override = 0);

std::unique_ptr<Chunk>
CreateChunk(
    const FieldMeta& field_meta,
    const arrow::ArrayVector& array_vec,
    bool mmap_populate = true,
    const std::string& file_path = "",
    proto::common::LoadPriority load_priority =
        proto::common::LoadPriority::HIGH,
    MmapChunkWritebackMode writeback_mode = MmapChunkWritebackMode::Disabled,
    const ChunkWriteContext& context = {});

std::unordered_map<FieldId, std::shared_ptr<Chunk>>
CreateGroupChunk(
    const std::vector<FieldId>& field_ids,
    const std::vector<FieldMeta>& field_metas,
    const std::vector<arrow::ArrayVector>& array_vec,
    bool mmap_populate = true,
    const std::string& file_path = "",
    proto::common::LoadPriority load_priority =
        proto::common::LoadPriority::HIGH,
    MmapChunkWritebackMode writeback_mode = MmapChunkWritebackMode::Disabled,
    const ChunkWriteContext& context = {});

// Borrows field metadata and Arrow arrays until completion. Run mmap work
// on the file executor because Finish and mmap can still block.
[[nodiscard]] folly::coro::Task<
    std::unordered_map<FieldId, std::shared_ptr<Chunk>>>
CreateGroupChunkAsync(const std::vector<FieldId>& field_ids,
                      const std::vector<FieldMeta>& field_metas,
                      const std::vector<arrow::ArrayVector>& array_vec,
                      bool mmap_populate,
                      std::string file_path,
                      proto::common::LoadPriority load_priority,
                      MmapChunkWritebackMode writeback_mode,
                      ChunkWriteContext context);

arrow::ArrayVector
ReadSingleColumnBatches(std::shared_ptr<arrow::RecordBatchReader> reader);

}  // namespace milvus
