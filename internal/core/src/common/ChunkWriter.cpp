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
#include "folly/coro/BlockingWait.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <ranges>
#include <span>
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
    target->write_view(offsets.data(), offsets.size() * sizeof(uint32_t));

    for (const auto& segment : payload_segments) {
        target->write_view(segment.first, segment.second);
    }

    target->write_zeros(padding_size);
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
}

std::pair<size_t, size_t>
ArrayChunkWriter::calculate_size(const arrow::ArrayVector& array_vec) {
    // Parse ScalarFieldProto once per row here and cache the resulting
    // Array objects so write_to_target does not re-parse. Also produce the
    // interleaved [off0, len0, off1, len1, ..., offN-1, lenN-1, offN] header
    // so write_to_target can emit it in a single target->write call.
    const bool is_string = IsStringDataType(element_type_);

    row_nums_ = 0;
    for (const auto& data : array_vec) {
        row_nums_ += data->length();
    }

    const size_t header_entries = row_nums_ * 2 + 1;
    cached_arrays_.clear();
    cached_arrays_.reserve(row_nums_);
    header_.clear();
    header_.reserve(header_entries);

    const size_t null_bitmap_bytes = nullable_ ? (row_nums_ + 7) / 8 : 0;
    size_t cursor = null_bitmap_bytes + sizeof(uint32_t) * header_entries;

    for (const auto& data : array_vec) {
        auto array = std::dynamic_pointer_cast<arrow::BinaryArray>(data);
        AssertInfo(array != nullptr,
                   "ArrayChunkWriter expects arrow::BinaryArray, got "
                   "type id {}; upstream normalizer must coerce to BINARY",
                   data ? static_cast<int>(data->type_id()) : -1);
        for (int64_t i = 0; i < array->length(); ++i) {
            auto str = array->GetView(i);
            ScalarFieldProto scalar_array;
            scalar_array.ParseFromArray(str.data(), str.size());
            cached_arrays_.emplace_back(scalar_array);
            const auto& arr = cached_arrays_.back();
            header_.push_back(static_cast<uint32_t>(cursor));        // off_i
            header_.push_back(static_cast<uint32_t>(arr.length()));  // len_i
            if (is_string) {
                cursor += sizeof(uint32_t) * arr.length();
            }
            cursor += arr.byte_size();
        }
    }
    AssertInfo(cursor <= std::numeric_limits<uint32_t>::max(),
               "Array chunk payload end exceeds 32-bit offsets: {}",
               cursor);
    header_.push_back(static_cast<uint32_t>(cursor));  // off_N (sentinel)

    size_t size = cursor + MMAP_ARRAY_PADDING;
    return {size, row_nums_};
}

void
ArrayChunkWriter::write_to_target(const arrow::ArrayVector& array_vec,
                                  const std::shared_ptr<ChunkTarget>& target) {
    const bool is_string = IsStringDataType(element_type_);

    if (nullable_) {
        std::vector<std::tuple<const uint8_t*, int64_t, int64_t>> null_bitmaps;
        null_bitmaps.reserve(array_vec.size());
        for (const auto& data : array_vec) {
            null_bitmaps.emplace_back(
                data->null_bitmap_data(), data->length(), data->offset());
        }
        write_null_bit_maps(null_bitmaps, target);
    }

    // Header: interleaved [off0, len0, off1, len1, ..., offN-1, lenN-1, offN]
    target->write_view(header_.data(), header_.size() * sizeof(uint32_t));

    if (auto* mmap_target = dynamic_cast<MmapChunkTarget*>(target.get())) {
        mmap_target->write_array_payload(*this,
                                         header_.back() - header_.front());
    } else {
        for (const auto& arr : cached_arrays_) {
            if (is_string) {
                target->write_view(arr.get_offsets_data(),
                                   arr.length() * sizeof(uint32_t));
            }
            target->write_view(arr.data(), arr.byte_size());
        }
    }

    target->write_zeros(MMAP_ARRAY_PADDING);
}

void
ArrayChunkWriter::CopyPayload(size_t offset, std::span<uint8_t> output) const {
    const auto position = header_.front() + offset;
    const auto rows = std::views::iota(size_t{0}, cached_arrays_.size());
    const auto next_row = std::ranges::upper_bound(
        rows, position, {}, [this](size_t row) { return header_[2 * row]; });
    // Several empty rows can share an offset. upper_bound skips all of them.
    auto row = *(next_row - 1);
    size_t within = position - header_[2 * row];

    const auto copy_part = [&](const void* data, size_t bytes) {
        if (within >= bytes) {
            within -= bytes;
            return;
        }
        const auto count = std::min(bytes - within, output.size());
        if (count != 0) {
            std::memcpy(output.data(),
                        static_cast<const uint8_t*>(data) + within,
                        count);
            output = output.subspan(count);
        }
        within = 0;
    };
    const bool is_string = IsStringDataType(element_type_);
    for (; !output.empty(); ++row) {
        const auto& array = cached_arrays_[row];
        if (is_string) {
            copy_part(array.get_offsets_data(),
                      array.length() * sizeof(uint32_t));
        }
        copy_part(array.data(), array.byte_size());
    }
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
    size_t total_size =
        physical_count * width + (nullable_ ? (total_rows + 7) / 8 : 0) +
        sizeof(uint32_t) * (row_nums_ * 2 + 1) + MMAP_ARRAY_PADDING;
    if (element_nullable_) {
        total_size += sizeof(uint32_t) * row_nums_ + (logical_count + 7) / 8;
    }
    AssertInfo(total_size <= std::numeric_limits<uint32_t>::max(),
               "VECTOR_ARRAY field {} chunk exceeds uint32 offsets",
               field_name_);
    return {total_size, total_rows};
}

// Only rows from the same Arrow values buffer may form one span.
static void
AppendRow(std::vector<std::span<const uint8_t>>& ranges,
          size_t first,
          const uint8_t* data,
          size_t bytes) {
    if (!bytes)
        return;
    if (ranges.size() > first &&
        ranges.back().data() + ranges.back().size() == data) {
        ranges.back() = {ranges.back().data(), ranges.back().size() + bytes};
    } else {
        ranges.emplace_back(data, bytes);
    }
}

void
VectorArrayChunkWriter::write_to_target(
    const arrow::ArrayVector& array_vec,
    const std::shared_ptr<ChunkTarget>& target) {
    // A single owned header keeps all three ranges stable until mmap release.
    struct Header {
        std::vector<uint32_t> offsets_lens;
        std::vector<uint32_t> logical_lengths;
        std::vector<uint8_t> bitmap;
    };
    auto header = std::make_shared<Header>();
    auto& [offsets_lens, logical_lengths, bitmap] = *header;
    offsets_lens.reserve(row_nums_ * 2 + 1);
    std::vector<std::span<const uint8_t>> ranges;
    ranges.reserve(array_vec.size());
    if (element_nullable_)
        logical_lengths.reserve(row_nums_);
    size_t logical_count = 0;
    const auto width = vector_bytes_per_element(element_type_, dim_);

    if (nullable_) {
        std::vector<std::tuple<const uint8_t*, int64_t, int64_t>> null_bitmaps;
        null_bitmaps.reserve(array_vec.size());
        for (const auto& data : array_vec) {
            null_bitmaps.emplace_back(
                data->null_bitmap_data(), data->length(), data->offset());
        }
        write_null_bit_maps(null_bitmaps, target);
    }

    for (const auto& array_data : array_vec) {
        auto list_array =
            std::dynamic_pointer_cast<arrow::ListArray>(array_data);
        AssertInfo(list_array != nullptr,
                   "VECTOR_ARRAY field {} expects ListArray, got {}",
                   field_name_,
                   array_data->type()->ToString());
        auto binary_values =
            element_nullable_ ? std::dynamic_pointer_cast<arrow::BinaryArray>(
                                    list_array->values())
                              : nullptr;
        auto fixed_values =
            !element_nullable_
                ? std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(
                      list_array->values())
                : nullptr;
        AssertInfo(binary_values != nullptr || fixed_values != nullptr,
                   "VECTOR_ARRAY field {} expects list<{}>, got {}",
                   field_name_,
                   element_nullable_ ? "Binary" : "FixedSizeBinary",
                   array_data->type()->ToString());
        const auto first = ranges.size();
        for (int64_t i = 0; i < list_array->length(); i++) {
            if (list_array->IsNull(i)) {
                offsets_lens.push_back(0);
                offsets_lens.push_back(0);
                if (element_nullable_)
                    logical_lengths.push_back(0);
                continue;
            }
            auto start_idx = list_array->value_offset(i);
            auto end_idx = list_array->value_offset(i + 1);
            uint32_t physical_count = 0;
            if (element_nullable_) {
                logical_lengths.push_back(end_idx - start_idx);
            }
            for (int32_t j = start_idx; j < end_idx; ++j) {
                const bool valid = list_array->values()->IsValid(j);
                if (element_nullable_) {
                    if ((logical_count & 7) == 0)
                        bitmap.push_back(0);
                    if (valid)
                        bitmap.back() |= uint8_t{1} << (logical_count & 7);
                    ++logical_count;
                }
                if (valid) {
                    AppendRow(ranges,
                              first,
                              binary_values != nullptr
                                  ? reinterpret_cast<const uint8_t*>(
                                        binary_values->GetView(j).data())
                                  : fixed_values->GetValue(j),
                              width);
                    ++physical_count;
                }
            }
            offsets_lens.push_back(0);
            offsets_lens.push_back(physical_count);
        }
    }
    const uint32_t prefix_size =
        (nullable_ ? static_cast<uint32_t>((row_nums_ + 7) / 8) : 0) +
        sizeof(uint32_t) * (row_nums_ * 2 + 1) +
        (element_nullable_
             ? sizeof(uint32_t) * row_nums_ + (logical_count + 7) / 8
             : 0);
    uint32_t current_offset = prefix_size;
    for (size_t row = 0; row < row_nums_; ++row) {
        offsets_lens[row * 2] = current_offset;
        current_offset += offsets_lens[row * 2 + 1] * width;
    }
    offsets_lens.push_back(current_offset);

    target->keep_alive(header);
    target->write_view(offsets_lens.data(),
                       offsets_lens.size() * sizeof(uint32_t));

    if (element_nullable_) {
        target->write_view(logical_lengths.data(),
                           logical_lengths.size() * sizeof(uint32_t));
        target->write_view(bitmap.data(), bitmap.size());
    }

    for (auto range : ranges) {
        target->write_view(range.data(), range.size());
    }

    target->write_zeros(MMAP_ARRAY_PADDING);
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
    std::vector<std::span<const uint8_t>> ranges;
    ranges.reserve(array_vec.size());
    std::vector<std::tuple<const uint8_t*, int64_t, int64_t>> null_bitmaps;
    if (nullable_)
        null_bitmaps.reserve(array_vec.size());
    auto owner = std::make_shared<std::vector<uint64_t>>();
    auto& offsets = *owner;
    offsets.reserve(row_nums_ + 1);
    uint64_t offset = (nullable_ ? (row_nums_ + 7) / 8 : 0) +
                      sizeof(uint64_t) * (row_nums_ + 1);
    for (const auto& data : array_vec) {
        const auto first = ranges.size();
        auto array = std::dynamic_pointer_cast<arrow::BinaryArray>(data);
        for (int64_t i = 0; i < array->length(); ++i) {
            offsets.push_back(offset);
            if (!nullable_ || !array->IsNull(i)) {
                const auto row = array->GetView(i);
                AppendRow(ranges,
                          first,
                          reinterpret_cast<const uint8_t*>(row.data()),
                          row.size());
                offset += row.size();
            }
        }
        if (nullable_) {
            null_bitmaps.emplace_back(
                data->null_bitmap_data(), data->length(), data->offset());
        }
    }
    offsets.push_back(offset);
    write_null_bit_maps(null_bitmaps, target);
    target->keep_alive(owner);
    target->write_view(offsets.data(), offsets.size() * sizeof(uint64_t));
    for (auto range : ranges) {
        target->write_view(range.data(), range.size());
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
            if (field_meta.is_native_list_array()) {
                return std::make_shared<ColumnarArrayChunkWriter>(
                    field_meta.get_array_type_schema());
            }
            return std::make_shared<ArrayChunkWriter>(
                field_meta.get_element_type(), nullable);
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
            if (field_meta.is_native_list_array()) {
                return std::make_unique<ColumnarArrayChunk>(
                    row_nums,
                    data,
                    size,
                    std::make_shared<const proto::schema::TypeSchema>(
                        field_meta.get_array_type_schema()),
                    chunk_mmap_guard);
            }
            return std::make_unique<ArrayChunk>(row_nums,
                                                data,
                                                size,
                                                field_meta.get_element_type(),
                                                nullable,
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
                    MmapChunkWritebackMode writeback_mode,
                    const ChunkWriteContext& context) {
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
        mmap_target = folly::coro::blockingWait(
            MmapChunkTarget::CreateAsync(file_path,
                                         mmap_populate,
                                         aligned_size,
                                         io_prio,
                                         writeback_mode,
                                         context));
        target = mmap_target;
    }
    target->keep_alive(cw);
    cw->write_to_target(array_vec, target);
    AssertInfo(target->tell() == size,
               "Chunk serialized size {} does not match planned size {}",
               target->tell(),
               size);
    // File plans retain the writer until all borrowed bytes have been written;
    // release() drops that scratch before populating the mmap.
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
             MmapChunkWritebackMode writeback_mode,
             const ChunkWriteContext& context) {
    auto buffer = create_chunk_buffer(field_meta,
                                      array_vec,
                                      mmap_populate,
                                      file_path,
                                      load_priority,
                                      writeback_mode,
                                      context);
    return make_chunk_from_buffer(field_meta, buffer, 0);
}

std::unordered_map<FieldId, std::shared_ptr<Chunk>>
create_group_chunk(const std::vector<FieldId>& field_ids,
                   const std::vector<FieldMeta>& field_metas,
                   const std::vector<arrow::ArrayVector>& array_vec,
                   bool mmap_populate,
                   const std::string& file_path,
                   proto::common::LoadPriority load_priority,
                   MmapChunkWritebackMode writeback_mode,
                   const ChunkWriteContext& context) {
    return folly::coro::blockingWait(create_group_chunk_async(field_ids,
                                                              field_metas,
                                                              array_vec,
                                                              mmap_populate,
                                                              file_path,
                                                              load_priority,
                                                              writeback_mode,
                                                              context));
}

folly::coro::Task<std::unordered_map<FieldId, std::shared_ptr<Chunk>>>
create_group_chunk_async(const std::vector<FieldId>& field_ids,
                         const std::vector<FieldMeta>& field_metas,
                         const std::vector<arrow::ArrayVector>& array_vec,
                         bool mmap_populate,
                         std::string file_path,
                         proto::common::LoadPriority load_priority,
                         MmapChunkWritebackMode writeback_mode,
                         ChunkWriteContext context) {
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
        mmap_target = co_await MmapChunkTarget::CreateAsync(
            file_path,
            mmap_populate,
            total_aligned_size,
            storage::io::GetPriorityFromLoadPriority(load_priority),
            writeback_mode,
            context);
        target = mmap_target;
    }
    for (size_t i = 0; i < field_ids.size(); i++) {
        auto start_off = target->tell();
        target->keep_alive(cws[i]);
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
            target->write_zeros(padding_size);
        }
        // The file target retains this writer through plan execution.
        cws[i].reset();
    }

    auto data = co_await target->releaseAsync();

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

    co_return chunks;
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
