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
#include "common/ChunkWritePlan.h"
#include "folly/coro/BlockingWait.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <ranges>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "NamedType/underlying_functionalities.hpp"
#include "arrow/array/array_binary.h"
#include "arrow/array/array_nested.h"
#include "arrow/record_batch.h"
#include "arrow/util/bitmap_ops.h"
#include "arrow/util/bit_util.h"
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

void
ChunkBitmap::Append(const arrow::Array& array, size_t start, size_t count) {
    if (!count)
        return;
    const auto* bits = array.null_bitmap_data();
    start += array.offset();
    const auto end = (ranges_.empty() ? 0 : ranges_.back().end) + count;
    if (!ranges_.empty() && ranges_.back().bits == bits &&
        ranges_.back().source_end == start) {
        ranges_.back().source_end += count;
        ranges_.back().end = end;
    } else {
        ranges_.push_back({bits, start + count, end});
    }
}

void
ChunkBitmap::Copy(size_t offset, std::span<uint8_t> output) const {
    std::memset(output.data(), padding_, output.size());
    const auto begin = offset * 8;
    const auto end = std::min(begin + output.size() * 8, ranges_.back().end);
    auto range = std::ranges::upper_bound(ranges_, begin, {}, &Range::end);
    for (auto pos = begin; pos < end; ++range) {
        const auto count = std::min(end, range->end) - pos;
        if (range->bits) {
            arrow::internal::CopyBitmap(range->bits,
                                        range->source_end - (range->end - pos),
                                        count,
                                        output.data(),
                                        pos - begin);
        } else {
            arrow::bit_util::SetBitsTo(output.data(), pos - begin, count, true);
        }
        pos += count;
    }
}

void
ChunkBitmap::Write(ChunkTarget& target, uint8_t padding) {
    if (ranges_.empty())
        return;
    padding_ = padding;
    const auto bytes = (ranges_.back().end + 7) / 8;
    if (auto* file = dynamic_cast<MmapChunkTarget*>(&target)) {
        file->CheckWrite(bytes);
        file->plan_->AppendBitmap(*this, bytes);
    } else {
        std::vector<uint8_t> bitmap(bytes);
        Copy(0, bitmap);
        target.WriteView(bitmap.data(), bytes);
    }
}

void
ChunkWriterBase::WriteValidity(const arrow::ArrayVector& arrays,
                               ChunkTarget& target) {
    if (!nullable_)
        return;
    validity_ = {};
    for (const auto& array : arrays)
        validity_.Append(*array, 0, array->length());
    validity_.Write(target, 0xff);
}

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
    target->WriteView(offsets.data(), offsets.size() * sizeof(uint32_t));

    for (const auto& segment : payload_segments) {
        target->WriteView(segment.first, segment.second);
    }

    target->WriteZeros(padding_size);
}

}  // namespace

std::pair<size_t, size_t>
StringChunkWriter::CalculateSize(const arrow::ArrayVector& array_vec) {
    // Single pass over Arrow: compute row count, absolute Milvus offsets, and
    // contiguous Arrow payload segments. WriteToTarget emits each payload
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
StringChunkWriter::WriteToTarget(const arrow::ArrayVector& array_vec,
                                 const std::shared_ptr<ChunkTarget>& target) {
    // chunk layout: null bitmap, offsets[row_nums_+1], str1..strN, padding
    WriteValidity(array_vec, *target);

    WriteBinaryLikePayload(
        offsets_, payload_segments_, target, MMAP_STRING_PADDING);
}

std::pair<size_t, size_t>
JSONChunkWriter::CalculateSize(const arrow::ArrayVector& array_vec) {
    // Single pass over Arrow: compute row count, absolute Milvus offsets, and
    // contiguous Arrow payload segments. No per-row simdjson::padded_string
    // allocation — WriteToTarget emits a single SIMDJSON padding region.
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
JSONChunkWriter::WriteToTarget(const arrow::ArrayVector& array_vec,
                               const std::shared_ptr<ChunkTarget>& target) {
    // chunk layout: null bitmap, offsets[row_nums_+1], json1..jsonN, padding
    WriteValidity(array_vec, *target);

    WriteBinaryLikePayload(
        offsets_, payload_segments_, target, simdjson::SIMDJSON_PADDING);
}

std::pair<size_t, size_t>
GeometryChunkWriter::CalculateSize(const arrow::ArrayVector& array_vec) {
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
GeometryChunkWriter::WriteToTarget(const arrow::ArrayVector& array_vec,
                                   const std::shared_ptr<ChunkTarget>& target) {
    // chunk layout: null bitmap, offsets, wkb strings, padding
    WriteValidity(array_vec, *target);

    WriteBinaryLikePayload(
        offsets_, payload_segments_, target, MMAP_GEOMETRY_PADDING);
}

std::pair<size_t, size_t>
ArrayChunkWriter::CalculateSize(const arrow::ArrayVector& array_vec) {
    // Parse ScalarFieldProto once per row here and cache the resulting
    // Array objects so WriteToTarget does not re-parse. Also produce the
    // interleaved [off0, len0, off1, len1, ..., offN-1, lenN-1, offN] header
    // so WriteToTarget can emit it in a single target->write call.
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
ArrayChunkWriter::WriteToTarget(const arrow::ArrayVector& array_vec,
                                const std::shared_ptr<ChunkTarget>& target) {
    const bool is_string = IsStringDataType(element_type_);

    WriteValidity(array_vec, *target);

    // Header: interleaved [off0, len0, off1, len1, ..., offN-1, lenN-1, offN]
    target->WriteView(header_.data(), header_.size() * sizeof(uint32_t));

    if (auto* mmap_target = dynamic_cast<MmapChunkTarget*>(target.get())) {
        mmap_target->WriteArrayPayload(*this, header_.back() - header_.front());
    } else {
        for (const auto& arr : cached_arrays_) {
            if (is_string) {
                target->WriteView(arr.get_offsets_data(),
                                  arr.length() * sizeof(uint32_t));
            }
            target->WriteView(arr.data(), arr.byte_size());
        }
    }

    target->WriteZeros(MMAP_ARRAY_PADDING);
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
VectorArrayChunkWriter::CalculateSize(const arrow::ArrayVector& array_vec) {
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
VectorArrayChunkWriter::WriteToTarget(
    const arrow::ArrayVector& array_vec,
    const std::shared_ptr<ChunkTarget>& target) {
    offsets_lens_.clear();
    logical_lengths_.clear();
    element_validity_ = {};
    auto& offsets_lens = offsets_lens_;
    auto& logical_lengths = logical_lengths_;
    offsets_lens.reserve(row_nums_ * 2 + 1);
    std::vector<std::span<const uint8_t>> ranges;
    ranges.reserve(array_vec.size());
    if (element_nullable_)
        logical_lengths.reserve(row_nums_);
    size_t logical_count = 0;
    const auto width = vector_bytes_per_element(element_type_, dim_);

    WriteValidity(array_vec, *target);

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
                element_validity_.Append(
                    *binary_values, start_idx, end_idx - start_idx);
                logical_count += end_idx - start_idx;
            }
            for (int32_t j = start_idx; j < end_idx; ++j) {
                const bool valid = list_array->values()->IsValid(j);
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

    target->WriteView(offsets_lens.data(),
                      offsets_lens.size() * sizeof(uint32_t));

    if (element_nullable_) {
        target->WriteView(logical_lengths.data(),
                          logical_lengths.size() * sizeof(uint32_t));
        element_validity_.Write(*target, 0);
    }

    for (auto range : ranges) {
        target->WriteView(range.data(), range.size());
    }

    target->WriteZeros(MMAP_ARRAY_PADDING);
}

std::pair<size_t, size_t>
SparseFloatVectorChunkWriter::CalculateSize(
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
SparseFloatVectorChunkWriter::WriteToTarget(
    const arrow::ArrayVector& array_vec,
    const std::shared_ptr<ChunkTarget>& target) {
    std::vector<std::span<const uint8_t>> ranges;
    ranges.reserve(array_vec.size());
    offsets_.clear();
    auto& offsets = offsets_;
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
    }
    offsets.push_back(offset);
    WriteValidity(array_vec, *target);
    target->WriteView(offsets.data(), offsets.size() * sizeof(uint64_t));
    for (auto range : ranges) {
        target->WriteView(range.data(), range.size());
    }
}

int64_t
ChunkWriteMemoryEstimate::MmapBufferBytes(size_t cell_count) noexcept {
    return cell_count == 0 ? 0 : ChunkWritePlan::kMaxBufferBytes;
}

ChunkWriteMemoryEstimate::ChunkWriteMemoryEstimate(
    const std::unordered_map<FieldId, FieldMeta>& fields, bool use_mmap)
    : fixed_bytes_(use_mmap ? MmapBufferBytes() : 0) {
    for (const auto& [id, field] : fields) {
        const auto type = field.get_data_type();
        if (type == DataType::ARRAY) {
            has_array_ = true;
            if (!use_mmap)
                break;
        } else if (use_mmap && type == DataType::VECTOR_ARRAY) {
            // Offset and length per row, plus logical lengths for nullable elements.
            fixed_bytes_ += sizeof(uint32_t);
            bytes_per_row_ +=
                (field.is_element_nullable() ? 3 : 2) * sizeof(uint32_t);
        } else if (use_mmap && type == DataType::VECTOR_SPARSE_U32_F32) {
            fixed_bytes_ += sizeof(uint64_t);
            bytes_per_row_ += sizeof(uint64_t);
        }
    }
}

static inline std::shared_ptr<ChunkWriterBase>
CreateChunkWriter(const FieldMeta& field_meta) {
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
MakeChunk(const FieldMeta& field_meta,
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

namespace {
// The writer borrows Arrow data until serialization. File targets retain it
// through completion of the positioned writes.
struct ChunkColumn {
    std::shared_ptr<ChunkWriterBase> writer;
    size_t offset;
    size_t size;
};

size_t
AlignedChunkSize(size_t size) {
    return (size + ChunkTarget::ALIGNED_SIZE - 1) &
           ~(ChunkTarget::ALIGNED_SIZE - 1);
}

// Borrows a single stack column or a group until materialization completes.
// Each column keeps its raw size while the mapping covers the aligned layout.
struct ChunkLayout {
    std::span<ChunkColumn> columns;
    std::span<const arrow::ArrayVector> arrays;
    size_t capacity;
    size_t rows;
    std::span<const FieldId> field_ids{};

    void
    Serialize(const std::shared_ptr<ChunkTarget>& target) const {
        for (size_t i = 0; i < columns.size(); ++i) {
            auto& [writer, offset, size] = columns[i];
            writer->WriteToTarget(arrays[i], target);
            target->KeepAlive(std::move(writer));
            const auto written = target->Tell() - offset;
            if (field_ids.empty()) {
                AssertInfo(
                    written == size,
                    "Chunk serialized size {} does not match planned size {}",
                    written,
                    size);
            } else if (written != size) {
                ThrowInfo(DataTypeInvalid,
                          "The written size {} of field {} does not match the "
                          "expected size {}",
                          written,
                          field_ids[i].get(),
                          size);
            }
            // Consecutive columns start on page boundaries. Standalone
            // targets already zero the unused tail of the mapping.
            if (!field_ids.empty()) {
                target->WriteZeros(AlignedChunkSize(size) - size);
            }
        }
    }

    ChunkBuffer
    InMemory(bool populate) const {
        auto target = std::make_shared<MemChunkTarget>(capacity, populate);
        Serialize(target);
        return TakeBuffer(*target, target->Release(), "");
    }

    folly::coro::Task<ChunkBuffer>
    InFile(bool populate,
           const std::string& path,
           proto::common::LoadPriority priority,
           MmapChunkWritebackMode writeback,
           const ChunkWriteContext& context) const {
        auto target = co_await MmapChunkTarget::CreateAsync(
            path,
            populate,
            capacity,
            storage::io::GetPriorityFromLoadPriority(priority),
            writeback,
            context);
        Serialize(target);
        auto* data = co_await target->ReleaseAsync();
        co_return TakeBuffer(*target, data, path);
    }

 private:
    // Keep fallback cleanup armed if allocating the guard fails.
    ChunkBuffer
    TakeBuffer(auto& target, char* data, const std::string& path) const {
        auto guard = std::make_shared<ChunkMmapGuard>(data, capacity, path);
        target.TransferOwnership();
        return {data, capacity, rows, std::move(guard)};
    }
};
}  // namespace

ChunkBuffer
CreateChunkBuffer(const FieldMeta& field_meta,
                  const arrow::ArrayVector& array_vec,
                  bool mmap_populate,
                  const std::string& file_path,
                  proto::common::LoadPriority load_priority,
                  MmapChunkWritebackMode writeback_mode,
                  const ChunkWriteContext& context) {
    auto writer = CreateChunkWriter(field_meta);
    const auto [size, rows] = writer->CalculateSize(array_vec);
    ChunkColumn column{std::move(writer), 0, size};
    const ChunkLayout layout{
        {&column, 1}, {&array_vec, 1}, AlignedChunkSize(size), rows};
    auto buffer = file_path.empty()
                      ? layout.InMemory(mmap_populate)
                      : folly::coro::blockingWait(layout.InFile(mmap_populate,
                                                                file_path,
                                                                load_priority,
                                                                writeback_mode,
                                                                context));
    buffer.size = size;
    return buffer;
}

std::unique_ptr<Chunk>
MakeChunkFromBuffer(const FieldMeta& field_meta,
                    const ChunkBuffer& buffer,
                    size_t row_nums_override) {
    auto row_nums =
        row_nums_override == 0 ? buffer.row_nums : row_nums_override;
    return MakeChunk(
        field_meta, row_nums, buffer.data, buffer.size, buffer.guard);
}

std::unique_ptr<Chunk>
CreateChunk(const FieldMeta& field_meta,
            const arrow::ArrayVector& array_vec,
            bool mmap_populate,
            const std::string& file_path,
            proto::common::LoadPriority load_priority,
            MmapChunkWritebackMode writeback_mode,
            const ChunkWriteContext& context) {
    auto buffer = CreateChunkBuffer(field_meta,
                                    array_vec,
                                    mmap_populate,
                                    file_path,
                                    load_priority,
                                    writeback_mode,
                                    context);
    return MakeChunkFromBuffer(field_meta, buffer, 0);
}

std::unordered_map<FieldId, std::shared_ptr<Chunk>>
CreateGroupChunk(const std::vector<FieldId>& field_ids,
                 const std::vector<FieldMeta>& field_metas,
                 const std::vector<arrow::ArrayVector>& array_vec,
                 bool mmap_populate,
                 const std::string& file_path,
                 proto::common::LoadPriority load_priority,
                 MmapChunkWritebackMode writeback_mode,
                 const ChunkWriteContext& context) {
    return folly::coro::blockingWait(CreateGroupChunkAsync(field_ids,
                                                           field_metas,
                                                           array_vec,
                                                           mmap_populate,
                                                           file_path,
                                                           load_priority,
                                                           writeback_mode,
                                                           context));
}

folly::coro::Task<std::unordered_map<FieldId, std::shared_ptr<Chunk>>>
CreateGroupChunkAsync(const std::vector<FieldId>& field_ids,
                      const std::vector<FieldMeta>& field_metas,
                      const std::vector<arrow::ArrayVector>& array_vec,
                      bool mmap_populate,
                      std::string file_path,
                      proto::common::LoadPriority load_priority,
                      MmapChunkWritebackMode writeback_mode,
                      ChunkWriteContext context) {
    std::vector<ChunkColumn> columns;
    columns.reserve(field_ids.size());
    size_t total_aligned_size = 0;
    size_t final_row_nums = 0;
    for (size_t i = 0; i < field_ids.size(); ++i) {
        auto writer = CreateChunkWriter(field_metas[i]);
        const auto [size, rows] = writer->CalculateSize(array_vec[i]);
        if (i != 0 && rows != final_row_nums) {
            ThrowInfo(DataTypeInvalid,
                      "All columns should have the same number of rows");
        }
        final_row_nums = rows;
        columns.push_back({std::move(writer), total_aligned_size, size});
        total_aligned_size += AlignedChunkSize(size);
    }
    const ChunkLayout layout{
        columns, array_vec, total_aligned_size, final_row_nums, field_ids};
    ChunkBuffer buffer;
    if (file_path.empty()) {
        buffer = layout.InMemory(mmap_populate);
    } else {
        buffer = co_await layout.InFile(
            mmap_populate, file_path, load_priority, writeback_mode, context);
    }
    std::unordered_map<FieldId, std::shared_ptr<Chunk>> chunks;
    chunks.reserve(columns.size());
    for (size_t i = 0; i < field_ids.size(); i++) {
        chunks[field_ids[i]] = MakeChunk(field_metas[i],
                                         final_row_nums,
                                         buffer.data + columns[i].offset,
                                         columns[i].size,
                                         buffer.guard);
        LOG_DEBUG(
            "created chunk for field {} with chunk offset: {}, chunk "
            "size: {}, file path: {}",
            field_ids[i].get(),
            columns[i].offset,
            columns[i].size,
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
ReadSingleColumnBatches(std::shared_ptr<arrow::RecordBatchReader> reader) {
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
