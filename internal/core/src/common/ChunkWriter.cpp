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

#include "common/ChunkWriter.h"

#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "NamedType/underlying_functionalities.hpp"
#include "arrow/array/array_binary.h"
#include "arrow/array/array_nested.h"
#include "arrow/record_batch.h"
#include "arrow/result.h"
#include "common/Array.h"
#include "common/ColumnarArrayChunk.h"
#include "common/Chunk.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "glog/logging.h"
#include "knowhere/operands.h"
#include "log/Log.h"
#include "simdjson/base.h"
#include "simdjson/padded_string.h"
#include "storage/FileWriter.h"
#include "storage/StatusToErrorCode.h"

namespace milvus {
namespace {

size_t
CalculateBinaryLikeChunkSize(
    const arrow::ArrayVector& array_vec,
    bool nullable,
    size_t& row_nums,
    std::vector<uint32_t>& offsets,
    std::vector<std::pair<const uint8_t*, size_t>>& payload_segments,
    size_t padding_size,
    const char* writer_name,
    const char* chunk_name) {
    row_nums = 0;
    for (const auto& data : array_vec) {
        row_nums += data->length();
    }

    const size_t offset_num = row_nums + 1;
    const size_t null_bitmap_bytes = nullable ? (row_nums + 7) / 8 : 0;
    size_t cursor = null_bitmap_bytes + sizeof(uint32_t) * offset_num;

    offsets.clear();
    offsets.reserve(offset_num);
    payload_segments.clear();
    payload_segments.reserve(array_vec.size());

    for (const auto& data : array_vec) {
        auto array = std::dynamic_pointer_cast<arrow::BinaryArray>(data);
        AssertInfo(array != nullptr,
                   "{} expects arrow::BinaryArray, got type id {}; upstream "
                   "normalizer must coerce to BINARY",
                   writer_name,
                   data ? static_cast<int>(data->type_id()) : -1);

        const auto length = array->length();
        const auto payload_begin = array->value_offset(0);
        const auto payload_end = array->value_offset(length);
        AssertInfo(payload_end >= payload_begin,
                   "{} got invalid Arrow binary offsets: begin {}, end {}",
                   writer_name,
                   payload_begin,
                   payload_end);

        for (int64_t i = 0; i < length; ++i) {
            const auto relative_offset =
                static_cast<size_t>(array->value_offset(i) - payload_begin);
            const auto absolute_offset = cursor + relative_offset;
            offsets.push_back(static_cast<uint32_t>(absolute_offset));
        }

        const auto payload_size =
            static_cast<size_t>(payload_end - payload_begin);
        if (payload_size > 0) {
            payload_segments.emplace_back(
                array->value_data()->data() + payload_begin, payload_size);
        }
        cursor += payload_size;
    }

    AssertInfo(cursor <= std::numeric_limits<uint32_t>::max(),
               "{} chunk size {} exceeds uint32 offset limit",
               chunk_name,
               cursor);
    offsets.push_back(static_cast<uint32_t>(cursor));

    return cursor + padding_size;
}

void
WriteBinaryLikePayload(
    const std::vector<uint32_t>& offsets,
    const std::vector<std::pair<const uint8_t*, size_t>>& payload_segments,
    const std::shared_ptr<ChunkTarget>& target,
    size_t padding_size) {
    target->write(offsets.data(), offsets.size() * sizeof(uint32_t));

    for (const auto& segment : payload_segments) {
        target->write(segment.first, segment.second);
    }

    char padding[simdjson::SIMDJSON_PADDING] = {};
    target->write(padding, padding_size);
}

}  // namespace

std::pair<size_t, size_t>
StringChunkWriter::calculate_size(const arrow::ArrayVector& array_vec) {
    // Single pass over Arrow: compute row count, absolute Milvus offsets, and
    // contiguous Arrow payload segments. write_to_target emits each payload
    // segment with one write instead of one write per row.
    auto size = CalculateBinaryLikeChunkSize(array_vec,
                                             nullable_,
                                             row_nums_,
                                             offsets_,
                                             payload_segments_,
                                             MMAP_STRING_PADDING,
                                             "StringChunkWriter",
                                             "string");
    return {size, row_nums_};
}

void
StringChunkWriter::write_to_target(const arrow::ArrayVector& array_vec,
                                   const std::shared_ptr<ChunkTarget>& target) {
    // chunk layout: null bitmap, offsets[row_nums_+1], str1..strN, padding
    if (nullable_) {
        std::vector<std::tuple<const uint8_t*, int64_t, int64_t>> null_bitmaps;
        null_bitmaps.reserve(array_vec.size());
        for (const auto& data : array_vec) {
            null_bitmaps.emplace_back(
                data->null_bitmap_data(), data->length(), data->offset());
        }
        write_null_bit_maps(null_bitmaps, target);
    }

    WriteBinaryLikePayload(
        offsets_, payload_segments_, target, MMAP_STRING_PADDING);
    offsets_.clear();
    payload_segments_.clear();
}

std::pair<size_t, size_t>
JSONChunkWriter::calculate_size(const arrow::ArrayVector& array_vec) {
    // Single pass over Arrow: compute row count, absolute Milvus offsets, and
    // contiguous Arrow payload segments. No per-row simdjson::padded_string
    // allocation — write_to_target emits a single SIMDJSON padding region.
    auto size = CalculateBinaryLikeChunkSize(array_vec,
                                             nullable_,
                                             row_nums_,
                                             offsets_,
                                             payload_segments_,
                                             simdjson::SIMDJSON_PADDING,
                                             "JSONChunkWriter",
                                             "json");
    return {size, row_nums_};
}

void
JSONChunkWriter::write_to_target(const arrow::ArrayVector& array_vec,
                                 const std::shared_ptr<ChunkTarget>& target) {
    // chunk layout: null bitmap, offsets[row_nums_+1], json1..jsonN, padding
    if (nullable_) {
        std::vector<std::tuple<const uint8_t*, int64_t, int64_t>> null_bitmaps;
        null_bitmaps.reserve(array_vec.size());
        for (const auto& data : array_vec) {
            null_bitmaps.emplace_back(
                data->null_bitmap_data(), data->length(), data->offset());
        }
        write_null_bit_maps(null_bitmaps, target);
    }

    WriteBinaryLikePayload(
        offsets_, payload_segments_, target, simdjson::SIMDJSON_PADDING);
    offsets_.clear();
    payload_segments_.clear();
}

std::pair<size_t, size_t>
GeometryChunkWriter::calculate_size(const arrow::ArrayVector& array_vec) {
    // Same layout as String/JSON; only the tail padding size differs.
    auto size = CalculateBinaryLikeChunkSize(array_vec,
                                             nullable_,
                                             row_nums_,
                                             offsets_,
                                             payload_segments_,
                                             MMAP_GEOMETRY_PADDING,
                                             "GeometryChunkWriter",
                                             "geometry");
    return {size, row_nums_};
}

void
GeometryChunkWriter::write_to_target(
    const arrow::ArrayVector& array_vec,
    const std::shared_ptr<ChunkTarget>& target) {
    // chunk layout: null bitmap, offsets, wkb strings, padding
    if (nullable_) {
        std::vector<std::tuple<const uint8_t*, int64_t, int64_t>> null_bitmaps;
        null_bitmaps.reserve(array_vec.size());
        for (const auto& data : array_vec) {
            null_bitmaps.emplace_back(
                data->null_bitmap_data(), data->length(), data->offset());
        }
        write_null_bit_maps(null_bitmaps, target);
    }

    WriteBinaryLikePayload(
        offsets_, payload_segments_, target, MMAP_GEOMETRY_PADDING);
    offsets_.clear();
    payload_segments_.clear();
}

namespace {

size_t
VectorArrayBufferSize(size_t rows,
                      size_t logical_count,
                      size_t payload_bytes,
                      bool nullable,
                      bool element_nullable) {
    AssertInfo(rows <= std::numeric_limits<int32_t>::max(),
               "vector array row count exceeds int32 range");
    AssertInfo(logical_count <= std::numeric_limits<int64_t>::max(),
               "vector array element count exceeds int64 range");
    const auto offsets_bytes = (rows + 1) * sizeof(ArrayOffset);
    auto metadata = ArrayColumnLayout::NodeDataOffset(rows, nullable) +
                    offsets_bytes + MMAP_ARRAY_PADDING;
    if (element_nullable) {
        metadata += ArrayColumnLayout::AlignUp(
                        ArrayColumnLayout::BitmapBytes(logical_count)) +
                    offsets_bytes;
    }
    AssertInfo(payload_bytes <= std::numeric_limits<size_t>::max() - metadata,
               "vector array chunk byte size overflows");
    return metadata + payload_bytes;
}

struct VectorArrayLayoutBuffer {
    VectorArrayLayoutBuffer(size_t rows, bool nullable, bool element_nullable)
        : row_validity(ArrayColumnLayout::NodeDataOffset(rows, nullable), 0),
          nullable(nullable),
          element_nullable(element_nullable) {
        logical_offsets.reserve(rows + 1);
        physical_offsets.reserve(element_nullable ? rows + 1 : 0);
        logical_offsets.push_back(0);
        if (element_nullable) {
            physical_offsets.push_back(0);
        }
    }

    template <typename IsElementValid>
    void
    AppendRow(bool valid,
              size_t logical_length,
              size_t physical_length,
              IsElementValid is_element_valid) {
        const auto row = logical_offsets.size() - 1;
        AssertInfo(nullable || valid,
                   "non-nullable vector array cannot have a null row");
        AssertInfo(logical_length <= std::numeric_limits<int>::max(),
                   "vector array row length exceeds int range");
        if (nullable && valid) {
            row_validity[row >> 3] |= uint8_t{1} << (row & 7);
        }
        const auto begin = logical_offsets.back();
        logical_offsets.push_back(begin + (valid ? logical_length : 0));
        if (element_nullable) {
            physical_offsets.push_back(physical_offsets.back() +
                                       (valid ? physical_length : 0));
            element_validity.resize(
                ArrayColumnLayout::AlignUp(
                    ArrayColumnLayout::BitmapBytes(logical_offsets.back())),
                0);
            if (valid) {
                for (size_t i = 0; i < logical_length; ++i) {
                    if (is_element_valid(i)) {
                        element_validity[(begin + i) >> 3] |=
                            uint8_t{1} << ((begin + i) & 7);
                    }
                }
            }
        }
    }

    void
    Write(const std::shared_ptr<ChunkTarget>& target) const {
        if (!row_validity.empty()) {
            target->write(row_validity.data(), row_validity.size());
        }
        target->write(logical_offsets.data(),
                      logical_offsets.size() * sizeof(ArrayOffset));
        if (element_nullable) {
            if (!element_validity.empty()) {
                target->write(element_validity.data(), element_validity.size());
            }
            target->write(physical_offsets.data(),
                          physical_offsets.size() * sizeof(ArrayOffset));
        }
    }

    std::vector<uint8_t> row_validity;
    ArrayOffsets logical_offsets;
    std::vector<uint8_t> element_validity;
    ArrayOffsets physical_offsets;
    bool nullable;
    bool element_nullable;
};

}  // namespace

size_t
VectorArrayChunkSize(std::span<const VectorArrayView> rows,
                     bool nullable,
                     bool element_nullable,
                     ValidityView row_validity) {
    size_t logical_count = 0;
    size_t payload_bytes = 0;
    for (size_t row = 0; row < rows.size(); ++row) {
        const bool valid = !row_validity || row_validity[row];
        AssertInfo(nullable || valid,
                   "non-nullable vector array cannot have a null row");
        if (!valid) {
            continue;
        }
        AssertInfo(rows[row].is_element_nullable() == element_nullable,
                   "vector array element nullability does not match chunk");
        logical_count += rows[row].length();
        payload_bytes += rows[row].byte_size();
    }
    return VectorArrayBufferSize(
        rows.size(), logical_count, payload_bytes, nullable, element_nullable);
}

void
WriteVectorArrayChunk(std::span<const VectorArrayView> rows,
                      ValidityView row_validity,
                      const std::shared_ptr<ChunkTarget>& target,
                      bool nullable,
                      bool element_nullable) {
    VectorArrayLayoutBuffer layout(rows.size(), nullable, element_nullable);
    for (size_t row = 0; row < rows.size(); ++row) {
        const auto& value = rows[row];
        layout.AppendRow(
            !row_validity || row_validity[row],
            value.length(),
            value.physical_length(),
            [&value](size_t i) { return value.element_validity_view()[i]; });
    }
    layout.Write(target);
    for (size_t row = 0; row < rows.size(); ++row) {
        if ((!row_validity || row_validity[row]) && rows[row].byte_size() > 0) {
            target->write(rows[row].data(), rows[row].byte_size());
        }
    }
    const char padding[MMAP_ARRAY_PADDING] = {};
    target->write(padding, sizeof(padding));
}

std::pair<size_t, size_t>
VectorArrayChunkWriter::calculate_size(const arrow::ArrayVector& array_vec) {
    size_t total_rows = 0;
    size_t physical_count = 0;
    size_t logical_count = 0;
    const auto width = vector_bytes_per_element(element_type_, dim_);
    for (const auto& array_data : array_vec) {
        auto list_array =
            std::dynamic_pointer_cast<arrow::ListArray>(array_data);
        AssertInfo(list_array != nullptr,
                   "VECTOR_ARRAY field {} expects ListArray, got {}",
                   field_name_,
                   array_data->type()->ToString());
        total_rows += list_array->length();
        AssertInfo(nullable_ || list_array->null_count() == 0,
                   "VECTOR_ARRAY field {} does not support null rows",
                   field_name_);
        const auto values = list_array->values();
        auto binary =
            element_nullable_
                ? std::dynamic_pointer_cast<arrow::BinaryArray>(values)
                : nullptr;
        auto fixed =
            !element_nullable_
                ? std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(values)
                : nullptr;
        AssertInfo(binary != nullptr || fixed != nullptr,
                   "VECTOR_ARRAY field {} expects list<{}>, got {}",
                   field_name_,
                   element_nullable_ ? "Binary" : "FixedSizeBinary",
                   array_data->type()->ToString());
        AssertInfo(binary != nullptr || fixed->byte_width() == width,
                   "VECTOR_ARRAY field {} expects vector width {}, got {}",
                   field_name_,
                   width,
                   fixed == nullptr ? 0 : fixed->byte_width());
        for (int64_t row = 0; row < list_array->length(); ++row) {
            if (list_array->IsNull(row)) {
                continue;
            }
            const auto start = list_array->value_offset(row);
            const auto end = list_array->value_offset(row + 1);
            logical_count += end - start;
            for (int64_t item = start; item < end; ++item) {
                if (values->IsNull(item)) {
                    AssertInfo(element_nullable_,
                               "VECTOR_ARRAY field {} has null vector in "
                               "non-element-nullable row {}",
                               field_name_,
                               row);
                    continue;
                }
                if (binary != nullptr) {
                    AssertInfo(binary->GetView(item).size() == width,
                               "VECTOR_ARRAY field {} vector in row {} has "
                               "width {}, expected {}",
                               field_name_,
                               row,
                               binary->GetView(item).size(),
                               width);
                }
                ++physical_count;
            }
        }
    }
    row_nums_ = total_rows;
    return {VectorArrayBufferSize(total_rows,
                                  logical_count,
                                  physical_count * width,
                                  nullable_,
                                  element_nullable_),
            total_rows};
}

void
VectorArrayChunkWriter::write_to_target(
    const arrow::ArrayVector& array_vec,
    const std::shared_ptr<ChunkTarget>& target) {
    VectorArrayLayoutBuffer layout(row_nums_, nullable_, element_nullable_);
    const auto width = vector_bytes_per_element(element_type_, dim_);
    for (const auto& array : array_vec) {
        const auto list = std::static_pointer_cast<arrow::ListArray>(array);
        const auto values = list->values();
        for (int64_t row = 0; row < list->length(); ++row) {
            const bool valid = list->IsValid(row);
            const auto begin = list->value_offset(row);
            const auto length = list->value_length(row);
            size_t physical_length = 0;
            if (valid) {
                for (int64_t i = begin; i < begin + length; ++i) {
                    physical_length += values->IsValid(i);
                }
            }
            layout.AppendRow(
                valid, length, physical_length, [&values, begin](size_t i) {
                    return values->IsValid(begin + i);
                });
        }
    }
    layout.Write(target);
    // Copy directly from Arrow, keeping temporary storage proportional to
    // row offsets plus packed validity rather than a pointer per vector.
    for (const auto& array : array_vec) {
        const auto list = std::static_pointer_cast<arrow::ListArray>(array);
        const auto values = list->values();
        const auto binary =
            element_nullable_
                ? std::static_pointer_cast<arrow::BinaryArray>(values)
                : nullptr;
        const auto fixed =
            !element_nullable_
                ? std::static_pointer_cast<arrow::FixedSizeBinaryArray>(values)
                : nullptr;
        for (int64_t row = 0; row < list->length(); ++row) {
            if (list->IsNull(row)) {
                continue;
            }
            const auto begin = list->value_offset(row);
            const auto end = list->value_offset(row + 1);
            for (int64_t i = begin; i < end; ++i) {
                if (values->IsValid(i)) {
                    target->write(binary ? binary->GetView(i).data()
                                         : reinterpret_cast<const char*>(
                                               fixed->GetValue(i)),
                                  width);
                }
            }
        }
    }
    const char padding[MMAP_ARRAY_PADDING] = {};
    target->write(padding, sizeof(padding));
}

std::pair<size_t, size_t>
SparseFloatVectorChunkWriter::calculate_size(
    const arrow::ArrayVector& array_vec) {
    row_nums_ = 0;
    size_t size = 0;

    for (const auto& data : array_vec) {
        auto array = std::dynamic_pointer_cast<arrow::BinaryArray>(data);
        for (int64_t i = 0; i < array->length(); ++i) {
            if (!nullable_ || !array->IsNull(i)) {
                auto str = array->GetView(i);
                size += str.size();
            }
        }
        row_nums_ += array->length();
    }

    if (nullable_) {
        size += (row_nums_ + 7) / 8;
    }
    size += sizeof(uint64_t) * (row_nums_ + 1);
    return {size, row_nums_};
}

void
SparseFloatVectorChunkWriter::write_to_target(
    const arrow::ArrayVector& array_vec,
    const std::shared_ptr<ChunkTarget>& target) {
    std::vector<std::string_view> strs;
    strs.reserve(row_nums_);
    std::vector<std::tuple<const uint8_t*, int64_t, int64_t>> null_bitmaps;

    for (const auto& data : array_vec) {
        auto array = std::dynamic_pointer_cast<arrow::BinaryArray>(data);
        for (int64_t i = 0; i < array->length(); ++i) {
            if (!nullable_ || !array->IsNull(i)) {
                auto str = array->GetView(i);
                strs.emplace_back(str);
            }
        }
        if (nullable_) {
            null_bitmaps.emplace_back(
                data->null_bitmap_data(), data->length(), data->offset());
        }
    }

    write_null_bit_maps(null_bitmaps, target);

    const int offset_num = row_nums_ + 1;
    const uint64_t null_bitmap_bytes =
        nullable_ ? static_cast<uint64_t>((row_nums_ + 7) / 8) : 0;
    uint64_t offset_start_pos =
        null_bitmap_bytes + sizeof(uint64_t) * offset_num;
    std::vector<uint64_t> offsets;
    offsets.reserve(offset_num);

    if (nullable_) {
        size_t str_idx = 0;
        for (const auto& data : array_vec) {
            auto array = std::dynamic_pointer_cast<arrow::BinaryArray>(data);
            for (int i = 0; i < array->length(); i++) {
                offsets.push_back(offset_start_pos);
                if (!array->IsNull(i)) {
                    offset_start_pos += strs[str_idx].size();
                    str_idx++;
                }
            }
        }
    } else {
        for (const auto& str : strs) {
            offsets.push_back(offset_start_pos);
            offset_start_pos += str.size();
        }
    }
    offsets.push_back(offset_start_pos);

    target->write(offsets.data(), offsets.size() * sizeof(uint64_t));

    for (const auto& str : strs) {
        target->write(str.data(), str.size());
    }
}

static inline std::shared_ptr<ChunkWriterBase>
create_chunk_writer(const FieldMeta& field_meta) {
    int dim = IsVectorDataType(field_meta.get_data_type()) &&
                      !IsSparseFloatVectorDataType(field_meta.get_data_type())
                  ? field_meta.get_dim()
                  : 1;
    bool nullable = field_meta.is_nullable();
    switch (field_meta.get_data_type()) {
        case milvus::DataType::BOOL:
            return std::make_shared<ChunkWriter<arrow::BooleanArray, bool>>(
                dim, nullable);
        case milvus::DataType::INT8:
            return std::make_shared<ChunkWriter<arrow::Int8Array, int8_t>>(
                dim, nullable);
        case milvus::DataType::INT16:
            return std::make_shared<ChunkWriter<arrow::Int16Array, int16_t>>(
                dim, nullable);
        case milvus::DataType::INT32:
            return std::make_shared<ChunkWriter<arrow::Int32Array, int32_t>>(
                dim, nullable);
        case milvus::DataType::INT64:
            return std::make_shared<ChunkWriter<arrow::Int64Array, int64_t>>(
                dim, nullable);
        case milvus::DataType::FLOAT:
            return std::make_shared<ChunkWriter<arrow::FloatArray, float>>(
                dim, nullable);
        case milvus::DataType::DOUBLE:
            return std::make_shared<ChunkWriter<arrow::DoubleArray, double>>(
                dim, nullable);
        case milvus::DataType::TIMESTAMPTZ:
            return std::make_shared<ChunkWriter<arrow::Int64Array, int64_t>>(
                dim, nullable);
        case milvus::DataType::VECTOR_FLOAT:
            if (nullable) {
                return std::make_shared<
                    NullableVectorChunkWriter<knowhere::fp32>>(dim, nullable);
            }
            return std::make_shared<
                ChunkWriter<arrow::FixedSizeBinaryArray, knowhere::fp32>>(
                dim, nullable);
        case milvus::DataType::VECTOR_BINARY:
            if (nullable) {
                return std::make_shared<
                    NullableVectorChunkWriter<knowhere::bin1>>(dim / 8,
                                                               nullable);
            }
            return std::make_shared<
                ChunkWriter<arrow::FixedSizeBinaryArray, knowhere::bin1>>(
                dim / 8, nullable);
        case milvus::DataType::VECTOR_FLOAT16:
            if (nullable) {
                return std::make_shared<
                    NullableVectorChunkWriter<knowhere::fp16>>(dim, nullable);
            }
            return std::make_shared<
                ChunkWriter<arrow::FixedSizeBinaryArray, knowhere::fp16>>(
                dim, nullable);
        case milvus::DataType::VECTOR_BFLOAT16:
            if (nullable) {
                return std::make_shared<
                    NullableVectorChunkWriter<knowhere::bf16>>(dim, nullable);
            }
            return std::make_shared<
                ChunkWriter<arrow::FixedSizeBinaryArray, knowhere::bf16>>(
                dim, nullable);
        case milvus::DataType::VECTOR_INT8:
            if (nullable) {
                return std::make_shared<
                    NullableVectorChunkWriter<knowhere::int8>>(dim, nullable);
            }
            return std::make_shared<
                ChunkWriter<arrow::FixedSizeBinaryArray, knowhere::int8>>(
                dim, nullable);
        case milvus::DataType::VARCHAR:
        case milvus::DataType::STRING:
        case milvus::DataType::TEXT:
            return std::make_shared<StringChunkWriter>(nullable);
        case milvus::DataType::JSON:
            return std::make_shared<JSONChunkWriter>(nullable);
        case milvus::DataType::GEOMETRY: {
            return std::make_shared<GeometryChunkWriter>(nullable);
        }
        case milvus::DataType::ARRAY:
            return std::make_shared<ColumnarArrayChunkWriter>(
                field_meta.get_array_type_schema(),
                !field_meta.is_native_list_array());
        case milvus::DataType::VECTOR_SPARSE_U32_F32:
            return std::make_shared<SparseFloatVectorChunkWriter>(nullable);
        case milvus::DataType::VECTOR_ARRAY:
            return std::make_shared<VectorArrayChunkWriter>(
                dim,
                field_meta.get_element_type(),
                nullable,
                field_meta.is_element_nullable(),
                field_meta.get_name().get());
        default:
            ThrowInfo(Unsupported, "Unsupported data type");
    }
}

static inline std::unique_ptr<Chunk>
make_chunk(const FieldMeta& field_meta,
           size_t row_nums,
           char* data,
           size_t size,
           std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard) {
    int dim = IsVectorDataType(field_meta.get_data_type()) &&
                      !IsSparseFloatVectorDataType(field_meta.get_data_type())
                  ? field_meta.get_dim()
                  : 1;
    bool nullable = field_meta.is_nullable();
    switch (field_meta.get_data_type()) {
        case milvus::DataType::BOOL:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(bool),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::INT8:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(int8_t),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::INT16:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(int16_t),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::INT32:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(int32_t),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::INT64:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(int64_t),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::FLOAT:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(float),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::DOUBLE:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(double),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::TIMESTAMPTZ:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(int64_t),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::VECTOR_FLOAT:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(knowhere::fp32),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::VECTOR_BINARY:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim / 8,
                                                     data,
                                                     size,
                                                     sizeof(knowhere::bin1),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::VECTOR_FLOAT16:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(knowhere::fp16),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::VECTOR_BFLOAT16:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(knowhere::bf16),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::VECTOR_INT8:
            return std::make_unique<FixedWidthChunk>(row_nums,
                                                     dim,
                                                     data,
                                                     size,
                                                     sizeof(knowhere::int8),
                                                     nullable,
                                                     chunk_mmap_guard);
        case milvus::DataType::VARCHAR:
        case milvus::DataType::STRING:
        case milvus::DataType::TEXT:
            return std::make_unique<StringChunk>(
                row_nums, data, size, nullable, chunk_mmap_guard);
        case milvus::DataType::JSON:
            return std::make_unique<JSONChunk>(
                row_nums, data, size, nullable, chunk_mmap_guard);
        case milvus::DataType::GEOMETRY: {
            return std::make_unique<GeometryChunk>(
                row_nums, data, size, nullable, chunk_mmap_guard);
        }
        case milvus::DataType::ARRAY:
            return std::make_unique<ColumnarArrayChunk>(
                row_nums,
                data,
                size,
                std::make_shared<const proto::schema::TypeSchema>(
                    field_meta.get_array_type_schema()),
                chunk_mmap_guard);
        case milvus::DataType::VECTOR_SPARSE_U32_F32:
            return std::make_unique<SparseFloatVectorChunk>(
                row_nums, data, size, nullable, chunk_mmap_guard);
        case milvus::DataType::VECTOR_ARRAY:
            return std::make_unique<VectorArrayChunk>(
                dim,
                row_nums,
                data,
                size,
                field_meta.get_element_type(),
                chunk_mmap_guard,
                nullable,
                field_meta.is_element_nullable());
        default:
            ThrowInfo(DataTypeInvalid, "Unsupported data type");
    }
}

ChunkBuffer
create_chunk_buffer(const FieldMeta& field_meta,
                    const arrow::ArrayVector& array_vec,
                    bool mmap_populate,
                    const std::string& file_path,
                    proto::common::LoadPriority load_priority,
                    MmapChunkWritebackMode writeback_mode) {
    auto cw = create_chunk_writer(field_meta);
    auto [size, row_nums] = cw->calculate_size(array_vec);
    size_t aligned_size = (size + ChunkTarget::ALIGNED_SIZE - 1) &
                          ~(ChunkTarget::ALIGNED_SIZE - 1);
    std::shared_ptr<ChunkTarget> target;
    std::shared_ptr<MemChunkTarget> mem_target;
    std::shared_ptr<MmapChunkTarget> mmap_target;
    if (file_path.empty()) {
        mem_target =
            std::make_shared<MemChunkTarget>(aligned_size, mmap_populate);
        target = mem_target;
    } else {
        auto io_prio = storage::io::GetPriorityFromLoadPriority(load_priority);
        mmap_target = std::make_shared<MmapChunkTarget>(
            file_path, mmap_populate, aligned_size, io_prio, writeback_mode);
        target = mmap_target;
    }
    cw->write_to_target(array_vec, target);
    // The writer is one-shot. Release its scratch buffers before a
    // file-backed target populates the resulting mmap in release().
    cw.reset();
    auto data = target->release();
    std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard = nullptr;
    if (!file_path.empty()) {
        chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(data, size, file_path);
        mmap_target->TransferOwnership();
    } else {
        chunk_mmap_guard = std::make_shared<ChunkMmapGuard>(data, size, "");
        mem_target->TransferOwnership();
    }
    ChunkBuffer buffer;
    buffer.data = data;
    buffer.size = size;
    buffer.row_nums = row_nums;
    buffer.guard = std::move(chunk_mmap_guard);
    return buffer;
}

std::unique_ptr<Chunk>
make_chunk_from_buffer(const FieldMeta& field_meta,
                       const ChunkBuffer& buffer,
                       size_t row_nums_override) {
    auto row_nums =
        row_nums_override == 0 ? buffer.row_nums : row_nums_override;
    return make_chunk(
        field_meta, row_nums, buffer.data, buffer.size, buffer.guard);
}

std::unique_ptr<Chunk>
create_chunk(const FieldMeta& field_meta,
             const arrow::ArrayVector& array_vec,
             bool mmap_populate,
             const std::string& file_path,
             proto::common::LoadPriority load_priority,
             MmapChunkWritebackMode writeback_mode) {
    auto buffer = create_chunk_buffer(field_meta,
                                      array_vec,
                                      mmap_populate,
                                      file_path,
                                      load_priority,
                                      writeback_mode);
    return make_chunk_from_buffer(field_meta, buffer, 0);
}

std::unordered_map<FieldId, std::shared_ptr<Chunk>>
create_group_chunk(const std::vector<FieldId>& field_ids,
                   const std::vector<FieldMeta>& field_metas,
                   const std::vector<arrow::ArrayVector>& array_vec,
                   bool mmap_populate,
                   const std::string& file_path,
                   proto::common::LoadPriority load_priority,
                   MmapChunkWritebackMode writeback_mode) {
    std::vector<std::shared_ptr<ChunkWriterBase>> cws;
    cws.reserve(field_ids.size());
    size_t total_aligned_size = 0, final_row_nums = 0;
    for (size_t i = 0; i < field_ids.size(); i++) {
        const auto& field_meta = field_metas[i];
        cws.push_back(create_chunk_writer(field_meta));
    }
    std::vector<size_t> chunk_sizes;
    chunk_sizes.reserve(field_ids.size());
    std::vector<size_t> chunk_offsets;
    chunk_offsets.reserve(field_ids.size());
    for (size_t i = 0; i < field_ids.size(); i++) {
        auto [size, row_nums] = cws[i]->calculate_size(array_vec[i]);
        // Allocate and place each sub-chunk at an aligned boundary,
        // but keep the raw (unaligned) size for chunk construction.
        auto aligned_size = (size + ChunkTarget::ALIGNED_SIZE - 1) &
                            ~(ChunkTarget::ALIGNED_SIZE - 1);
        // store raw size for make_chunk()
        chunk_sizes.push_back(size);
        chunk_offsets.push_back(total_aligned_size);
        total_aligned_size += aligned_size;
        // each column should have the same number of rows
        if (i == 0) {
            final_row_nums = row_nums;
        } else {
            if (row_nums != final_row_nums) {
                ThrowInfo(DataTypeInvalid,
                          "All columns should have the same number of rows");
            }
        }
    }
    std::shared_ptr<ChunkTarget> target;
    std::shared_ptr<MemChunkTarget> mem_target;
    std::shared_ptr<MmapChunkTarget> mmap_target;
    if (file_path.empty()) {
        mem_target =
            std::make_shared<MemChunkTarget>(total_aligned_size, mmap_populate);
        target = mem_target;
    } else {
        mmap_target = std::make_shared<MmapChunkTarget>(
            file_path,
            mmap_populate,
            total_aligned_size,
            storage::io::GetPriorityFromLoadPriority(load_priority),
            writeback_mode);
        target = mmap_target;
    }
    for (size_t i = 0; i < field_ids.size(); i++) {
        auto start_off = target->tell();
        cws[i]->write_to_target(array_vec[i], target);
        auto end_off = target->tell();
        auto written = static_cast<size_t>(end_off - start_off);
        if (written != chunk_sizes[i]) {
            ThrowInfo(DataTypeInvalid,
                      "The written size {} of field {} does not match the "
                      "expected size {}",
                      written,
                      field_ids[i].get(),
                      chunk_sizes[i]);
        }
        auto aligned_size = (written + ChunkTarget::ALIGNED_SIZE - 1) &
                            ~(ChunkTarget::ALIGNED_SIZE - 1);
        auto padding_size = aligned_size - written;
        if (padding_size > 0) {
            // Use a stack buffer to avoid heap allocation for padding zeros.
            // ChunkTarget::ALIGNED_SIZE is typically small (e.g. 64/512),
            // so padding_size is always < ALIGNED_SIZE.
            char padding[ChunkTarget::ALIGNED_SIZE] = {};
            target->write(padding, padding_size);
        }
        // Release each one-shot writer's scratch buffers before the combined
        // file-backed mapping is populated in target->release().
        cws[i].reset();
    }

    auto data = target->release();

    // For mmap mode, create a shared mmap region manager
    std::shared_ptr<ChunkMmapGuard> chunk_mmap_guard = nullptr;
    if (!file_path.empty()) {
        chunk_mmap_guard = std::make_shared<ChunkMmapGuard>(
            data, total_aligned_size, file_path);
        mmap_target->TransferOwnership();
    } else {
        chunk_mmap_guard =
            std::make_shared<ChunkMmapGuard>(data, total_aligned_size, "");
        mem_target->TransferOwnership();
    }

    std::unordered_map<FieldId, std::shared_ptr<Chunk>> chunks;
    for (size_t i = 0; i < field_ids.size(); i++) {
        chunks[field_ids[i]] = make_chunk(field_metas[i],
                                          final_row_nums,
                                          data + chunk_offsets[i],
                                          chunk_sizes[i],
                                          chunk_mmap_guard);
        LOG_DEBUG(
            "created chunk for field {} with chunk offset: {}, chunk "
            "size: {}, file path: {}",
            field_ids[i].get(),
            chunk_offsets[i],
            chunk_sizes[i],
            file_path);
    }
    LOG_INFO(
        "created group chunk with {} fields, row count: {}, total aligned "
        "size: {}, file path: {}",
        field_ids.size(),
        final_row_nums,
        total_aligned_size,
        file_path);

    return chunks;
}

arrow::ArrayVector
read_single_column_batches(std::shared_ptr<arrow::RecordBatchReader> reader) {
    arrow::ArrayVector array_vec;
    for (const auto& batch : *reader) {
        // A failed read (corrupt file, IO error) surfaces here as an error
        // Result; ValueOrDie would abort the process instead of throwing a
        // classified error.
        if (!batch.ok()) {
            ThrowInfo(storage::ArrowStatusToErrorCode(batch.status()),
                      "failed to read record batch: {}",
                      batch.status().ToString());
        }
        array_vec.push_back(batch.ValueUnsafe()->column(0));
    }
    return array_vec;
}

}  // namespace milvus
