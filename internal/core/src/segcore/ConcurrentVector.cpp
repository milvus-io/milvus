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

#include "segcore/ConcurrentVector.h"

#include <algorithm>
#include <cstdint>

#include "common/Types.h"
#include "common/Utils.h"
#include "fmt/core.h"
#include "pb/schema.pb.h"
#include "simdjson/padded_string.h"

namespace milvus::segcore {

namespace {

// Writes element_count rows into a column of ConcurrentVector<Type>. The rows
// are moved out of `rows`, which the caller built from the payload and does
// not use again, so each row is copied once and not twice.
template <typename Type>
void
MoveRowsIntoColumn(VectorBase* column,
                   ssize_t element_offset,
                   std::vector<Type>& rows,
                   ssize_t element_count) {
    // Moving modifies the source row, so a short payload would be written
    // past its end, not only read. A longer one is as misaligned, so it is
    // rejected too rather than cut to element_count.
    AssertInfo(rows.size() == static_cast<size_t>(element_count),
               "payload holds {} rows, expected {}",
               rows.size(),
               element_count);
    auto* typed_column = dynamic_cast<ConcurrentVector<Type>*>(column);
    AssertInfo(typed_column != nullptr,
               "the column does not store the row type of the payload");
    typed_column->move_data_raw(element_offset, rows.data(), element_count);
}

}  // namespace

void
VectorBase::set_data_raw(ssize_t element_offset,
                         ssize_t element_count,
                         const DataArray* data,
                         const FieldMeta& field_meta) {
    if (field_meta.is_vector()) {
        if (field_meta.get_data_type() == DataType::VECTOR_FLOAT) {
            return set_data_raw(element_offset,
                                VEC_FIELD_DATA(data, float).data(),
                                element_count);
        } else if (field_meta.get_data_type() == DataType::VECTOR_BINARY) {
            return set_data_raw(
                element_offset, VEC_FIELD_DATA(data, binary), element_count);
        } else if (field_meta.get_data_type() == DataType::VECTOR_FLOAT16) {
            return set_data_raw(
                element_offset, VEC_FIELD_DATA(data, float16), element_count);
        } else if (field_meta.get_data_type() == DataType::VECTOR_BFLOAT16) {
            return set_data_raw(
                element_offset, VEC_FIELD_DATA(data, bfloat16), element_count);
        } else if (field_meta.get_data_type() ==
                   DataType::VECTOR_SPARSE_U32_F32) {
            return set_data_raw(
                element_offset,
                SparseBytesToRows(
                    data->vectors().sparse_float_vector().contents())
                    .get(),
                element_count);
        } else if (field_meta.get_data_type() == DataType::VECTOR_INT8) {
            return set_data_raw(
                element_offset, VEC_FIELD_DATA(data, int8), element_count);
        } else if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
            auto& vector_array = data->vectors().vector_array().data();
            const auto& valid_data = GetFieldDataRowValidData(*data);
            std::vector<VectorArray> data_raw{};
            if (field_meta.is_nullable() &&
                valid_data.size() == element_count) {
                ssize_t valid_count = 0;
                for (ssize_t i = 0; i < element_count; ++i) {
                    if (valid_data[i]) {
                        ++valid_count;
                    }
                }
                data_raw.reserve(valid_count);
                if (vector_array.size() == element_count) {
                    for (ssize_t i = 0; i < element_count; ++i) {
                        if (valid_data[i]) {
                            data_raw.emplace_back(
                                VectorArray(vector_array[i],
                                            field_meta.is_element_nullable()));
                        }
                    }
                } else {
                    AssertInfo(
                        vector_array.size() == valid_count,
                        "compact nullable VECTOR_ARRAY data size {} must "
                        "match valid count {}",
                        vector_array.size(),
                        valid_count);
                    for (auto& e : vector_array) {
                        data_raw.emplace_back(
                            VectorArray(e, field_meta.is_element_nullable()));
                    }
                }
            } else {
                AssertInfo(vector_array.size() == element_count,
                           "VECTOR_ARRAY data size {} must match element "
                           "count {} when not using compact nullable format",
                           vector_array.size(),
                           element_count);
                data_raw.reserve(vector_array.size());
                for (auto& e : vector_array) {
                    data_raw.emplace_back(
                        VectorArray(e, field_meta.is_element_nullable()));
                }
            }
            return set_data_raw(element_offset, data_raw.data(), element_count);
        } else {
            ThrowInfo(DataTypeInvalid, "unsupported vector type");
        }
    }

    switch (field_meta.get_data_type()) {
        case DataType::BOOL: {
            return set_data_raw(
                element_offset, FIELD_DATA(data, bool).data(), element_count);
        }
        case DataType::INT8: {
            auto& src_data = FIELD_DATA(data, int);
            std::vector<int8_t> data_raw(src_data.size());
            std::copy_n(src_data.data(), src_data.size(), data_raw.data());
            return set_data_raw(element_offset, data_raw.data(), element_count);
        }
        case DataType::INT16: {
            auto& src_data = FIELD_DATA(data, int);
            std::vector<int16_t> data_raw(src_data.size());
            std::copy_n(src_data.data(), src_data.size(), data_raw.data());
            return set_data_raw(element_offset, data_raw.data(), element_count);
        }
        case DataType::INT32: {
            return set_data_raw(
                element_offset, FIELD_DATA(data, int).data(), element_count);
        }
        case DataType::INT64: {
            return set_data_raw(
                element_offset, FIELD_DATA(data, long).data(), element_count);
        }
        case DataType::FLOAT: {
            return set_data_raw(
                element_offset, FIELD_DATA(data, float).data(), element_count);
        }
        case DataType::DOUBLE: {
            return set_data_raw(
                element_offset, FIELD_DATA(data, double).data(), element_count);
        }
        case DataType::TIMESTAMPTZ: {
            return set_data_raw(element_offset,
                                FIELD_DATA(data, timestamptz).data(),
                                element_count);
        }
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT: {
            auto& field_data = FIELD_DATA(data, string);
            std::vector<std::string> data_raw(field_data.begin(),
                                              field_data.end());
            return MoveRowsIntoColumn(
                this, element_offset, data_raw, element_count);
        }
        case DataType::JSON: {
            auto& json_data = FIELD_DATA(data, json);
            std::vector<Json> data_raw{};
            data_raw.reserve(json_data.size());
            for (auto& json_bytes : json_data) {
                data_raw.emplace_back(simdjson::padded_string(json_bytes));
            }

            return MoveRowsIntoColumn(
                this, element_offset, data_raw, element_count);
        }
        case DataType::GEOMETRY: {
            // get the geometry array of a column from proto message
            auto& geometry_data = FIELD_DATA(data, geometry);
            std::vector<std::string> data_raw{};
            data_raw.reserve(geometry_data.size());
            for (auto& geometry_bytes : geometry_data) {
                //this geometry_bytes consider as wkt strings from milvus-proto
                data_raw.emplace_back(
                    std::string(geometry_bytes.data(), geometry_bytes.size()));
            }
            return MoveRowsIntoColumn(
                this, element_offset, data_raw, element_count);
        }
        case DataType::ARRAY: {
            auto& array_data = FIELD_DATA(data, array);
            std::vector<Array> data_raw{};
            data_raw.reserve(array_data.size());
            for (auto& array_bytes : array_data) {
                data_raw.emplace_back(Array(array_bytes));
            }

            return set_data_raw(element_offset, data_raw.data(), element_count);
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported datatype {}",
                                  field_meta.get_data_type()));
        }
    }
}

namespace {

template <typename ArrayType>
void
SetArrayProtoRows(
    const std::shared_ptr<ChunkVectorBase<ArrayType>>& chunks_ptr,
    int64_t size_per_chunk,
    ssize_t element_offset,
    std::span<const ScalarFieldProto* const> rows,
    const std::shared_ptr<const proto::schema::TypeSchema>& array_type) {
    if (rows.empty()) {
        return;
    }

    const auto element_count = static_cast<ssize_t>(rows.size());
    const auto end_offset = element_offset + element_count;

    int64_t chunk_num;
    int64_t allocation_chunk_size;
    if (size_per_chunk == MAX_ROW_COUNT) {
        chunk_num = 1;
        allocation_chunk_size = end_offset;
    } else {
        chunk_num = upper_div(end_offset, size_per_chunk);
        allocation_chunk_size = size_per_chunk;
    }
    chunks_ptr->emplace_to_at_least(chunk_num, allocation_chunk_size);

    using ArrayChunkVector =
        ThreadSafeChunkVector<ArrayType, VariableLengthChunk<ArrayType>, true>;
    auto* chunks = static_cast<ArrayChunkVector*>(chunks_ptr.get());

    ssize_t current_offset = element_offset;
    size_t source_offset = 0;
    while (source_offset < rows.size()) {
        const auto chunk_id = current_offset / size_per_chunk;
        const auto chunk_offset = current_offset % size_per_chunk;
        const auto remaining_in_chunk =
            static_cast<ssize_t>(size_per_chunk - chunk_offset);
        const auto remaining_rows =
            static_cast<ssize_t>(rows.size() - source_offset);
        const auto copy_count = std::min(remaining_in_chunk, remaining_rows);
        chunks->copy_array_rows_to_chunk(
            chunk_id,
            static_cast<size_t>(chunk_offset),
            rows.subspan(source_offset, static_cast<size_t>(copy_count)),
            array_type);
        current_offset += copy_count;
        source_offset += static_cast<size_t>(copy_count);
    }
}

std::vector<const ScalarFieldProto*>
GetArrayProtoRows(const DataArray& data,
                  ssize_t element_count,
                  const ScalarFieldProto& null_row,
                  const ScalarFieldProto* legacy_empty) {
    const auto& array_data = FIELD_DATA((&data), array);
    const auto& validity = GetFieldDataRowValidData(data);
    const bool has_validity = validity.size() == element_count;
    ssize_t valid_count = 0;
    if (has_validity) {
        for (ssize_t i = 0; i < element_count; ++i) {
            valid_count += validity.Get(i);
        }
    }
    const bool compact = has_validity && array_data.size() == valid_count &&
                         array_data.size() != element_count;
    AssertInfo(
        array_data.size() == element_count || compact,
        "array payload has {} rows, expected {} dense or {} compact rows",
        array_data.size(),
        element_count,
        valid_count);
    std::vector<const ScalarFieldProto*> rows;
    rows.reserve(element_count);
    ssize_t physical = 0;
    for (ssize_t i = 0; i < element_count; ++i) {
        // Native dense rows carry typed placeholders. The segment keeps
        // their row validity separately from the payload view.
        if (has_validity && !validity.Get(i) &&
            (compact || legacy_empty != nullptr)) {
            rows.push_back(&null_row);
        } else {
            const auto& row =
                array_data.Get(static_cast<int>(compact ? physical++ : i));
            // A valid legacy row with no oneof means an empty array.
            rows.push_back(legacy_empty && row.data_case() ==
                                               ScalarFieldProto::DATA_NOT_SET
                               ? legacy_empty
                               : &row);
        }
    }
    return rows;
}

}  // namespace

void
ConcurrentVector<Array>::set_data_raw(ssize_t element_offset,
                                      ssize_t element_count,
                                      const DataArray* data,
                                      const FieldMeta& field_meta) {
    std::call_once(array_type_once_, [&] {
        if (array_type_ == nullptr) {
            array_type_ = std::make_shared<const proto::schema::TypeSchema>(
                field_meta.get_array_type_schema());
        }
    });
    ScalarFieldProto null_row;
    const auto empty = MakeEmptyScalarArrayRow(field_meta.get_element_type());
    const auto rows = GetArrayProtoRows(*data, element_count, null_row, &empty);
    SetArrayProtoRows(
        chunks_ptr_, size_per_chunk_, element_offset, rows, array_type_);
}

void
ConcurrentVector<Array>::set_data_raw(ssize_t element_offset,
                                      const void* source,
                                      ssize_t element_count) {
    if (element_count == 0) {
        return;
    }
    const auto* arrays = static_cast<const Array*>(source);
    std::call_once(array_type_once_, [&] {
        if (array_type_ != nullptr) {
            return;
        }
        auto type = std::make_shared<proto::schema::TypeSchema>();
        type->set_nullable(true);
        auto element_type = DataType::BOOL;
        for (ssize_t i = 0; i < element_count; ++i) {
            if ((!valid_data_ptr_ ||
                 valid_data_ptr_->is_valid(element_offset + i)) &&
                arrays[i].get_element_type() != DataType::NONE) {
                element_type = arrays[i].get_element_type();
                type->mutable_array_element()->set_nullable(
                    arrays[i].is_element_nullable());
                break;
            }
        }
        type->mutable_array_element()->set_leaf_type(
            static_cast<proto::schema::DataType>(element_type));
        array_type_ = std::move(type);
    });
    const auto empty_row = MakeEmptyScalarArrayRow(
        DataType(array_type_->array_element().leaf_type()));
    ssize_t source_offset = 0;
    // Bound transport conversion to one chunk rather than duplicating an
    // entire loaded FieldData batch in protobuf form.
    const auto batch_rows = std::min(element_count, size_per_chunk_);
    std::vector<ScalarFieldProto> protos(batch_rows);
    std::vector<const ScalarFieldProto*> rows(batch_rows);
    auto valid_data = std::make_unique<bool[]>(batch_rows);
    while (source_offset < element_count) {
        const auto offset = element_offset + source_offset;
        const auto count = std::min(element_count - source_offset,
                                    size_per_chunk_ - offset % size_per_chunk_);
        bulk_is_valid_range(offset, count, valid_data.get());
        for (ssize_t i = 0; i < count; ++i) {
            protos[i].Clear();
            if (valid_data[i]) {
                const auto& array = arrays[source_offset + i];
                protos[i] = array.get_element_type() == DataType::NONE
                                ? empty_row
                                : array.output_data();
            }
            rows[i] = &protos[i];
        }
        SetArrayProtoRows(
            chunks_ptr_,
            size_per_chunk_,
            offset,
            std::span<const ScalarFieldProto* const>(rows.data(), count),
            array_type_);
        source_offset += count;
    }
}

void
ConcurrentVector<ArrayValue>::set_data_raw(ssize_t element_offset,
                                           ssize_t element_count,
                                           const DataArray* data,
                                           const FieldMeta& field_meta) {
    std::call_once(array_type_once_, [&] {
        array_type_ = std::make_shared<const proto::schema::TypeSchema>(
            field_meta.get_array_type_schema());
    });
    ScalarFieldProto null_row;
    const auto rows =
        GetArrayProtoRows(*data, element_count, null_row, nullptr);
    set_proto_rows(element_offset, rows);
}

void
ConcurrentVector<ArrayValue>::set_proto_rows(
    ssize_t element_offset, std::span<const ScalarFieldProto* const> rows) {
    SetArrayProtoRows(
        chunks_ptr_, size_per_chunk_, element_offset, rows, array_type_);
}

}  // namespace milvus::segcore
