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

#include <boost/iterator/counting_iterator.hpp>
#include <folly/OperationCancelled.h>
#include <folly/ScopeGuard.h>
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "storage/LoadScheduling.h"
#include "storage/AsyncLoadExecutor.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "segcore/storagev2translator/AsyncLoadPipeline.h"
#include "storage/LoadConfig.h"
#include "common/FastMem.h"
#include <cxxabi.h>
#include <algorithm>
#include <cstring>
#include <exception>
#include <functional>
#include <folly/futures/Future.h>
#include <iosfwd>
#include <iterator>
#include <limits>
#include <map>
#include <filesystem>
#include <memory>
#include <new>
#include <mutex>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>
#include "segcore/default_fs.h"

#include "NamedType/named_type_impl.hpp"
#include "arrow/api.h"
#include "arrow/util/bitmap_ops.h"
#include "bitset/bitset.h"
#include "boost/iterator/iterator_facade.hpp"
#include "cachinglayer/CacheSlot.h"
#include "common/Array.h"
#include "common/ArrayValue.h"
#include "common/StructElementOffsets.h"
#include "common/StructTextValues.h"
#include "common/ArrowDataWrapper.h"
#include "common/Channel.h"
#include "common/ColumnarArrayChunkBuilder.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/Json.h"
#include "common/LoadInfo.h"
#include "common/Schema.h"
#include "common/Span.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Utils.h"
#include "common/VectorArray.h"
#include "glog/logging.h"
#include "index/Utils.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/growing/GrowingVectorSource.h"
#include "knowhere/comp/index_param.h"
#include "log/Log.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/common/metadata.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/manifest.h"
#include "milvus-storage/column_loader.h"
#include "mmap/Types.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "query/SearchOnGrowing.h"
#include "segcore/AckResponder.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/DeletedRecord.h"
#include "segcore/InsertRecord.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/Utils.h"
#include "segcore/memory_planner.h"
#include "storage/EntryStreamUtils.h"
#include "storage/KeyRetriever.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "milvus-storage/lob_column/lob_column_reader.h"
#include "milvus-storage/lob_column/lob_reference.h"
#include "segcore/TextColumnCache.h"

namespace milvus::segcore {

namespace {

// Call only after selecting raw storage: index APIs must keep logical IDs even
// if an interim index takes over between NULL filtering and vector retrieval.
std::vector<int64_t>
MapValidVectorOffsets(const VectorBase& vec,
                      const int64_t* logical_offsets,
                      int64_t count) {
    std::vector<int64_t> physical_offsets;
    if (vec.is_mapping_storage()) {
        auto valid_data = std::make_unique<bool[]>(count);
        vec.get_offset_mapping().FilterValidLogicalOffsets(
            logical_offsets, count, valid_data.get(), physical_offsets);
        AssertInfo(physical_offsets.size() == count,
                   "Valid vector offsets must map to stored rows");
    }
    return physical_offsets;
}

constexpr int64_t kPendingValidityBlockRows = 4096;

template <typename IsValid>
std::vector<int64_t>
BuildValidityPrefix(int64_t row_count, IsValid&& is_valid) {
    AssertInfo(
        row_count >= 0, "negative pending vector row count {}", row_count);
    std::vector<int64_t> prefix;
    prefix.reserve(
        static_cast<size_t>(row_count / kPendingValidityBlockRows +
                            (row_count % kPendingValidityBlockRows != 0)));

    int64_t valid_count = 0;
    for (int64_t i = 0; i < row_count; ++i) {
        if (i % kPendingValidityBlockRows == 0) {
            prefix.push_back(valid_count);
        }
        valid_count += is_valid(i) ? 1 : 0;
    }
    return prefix;
}

template <typename IsValid>
int64_t
PhysicalRowsBefore(const std::vector<int64_t>& prefix,
                   int64_t logical_offset,
                   IsValid&& is_valid) {
    AssertInfo(logical_offset >= 0,
               "negative pending vector logical offset {}",
               logical_offset);
    const auto block = logical_offset / kPendingValidityBlockRows;
    AssertInfo(block < static_cast<int64_t>(prefix.size()),
               "pending vector logical offset {} has no validity block",
               logical_offset);
    int64_t physical = prefix[static_cast<size_t>(block)];
    const auto block_begin = block * kPendingValidityBlockRows;
    for (int64_t i = block_begin; i < logical_offset; ++i) {
        physical += is_valid(i) ? 1 : 0;
    }
    return physical;
}

template <typename EngineType, typename Consume>
void
WithProtoVectorValues(const DataArray& data,
                      int64_t physical_begin,
                      int64_t physical_count,
                      const FieldMeta& field_meta,
                      Consume&& consume) {
    // Consume synchronously so decoded sparse rows remain alive through the
    // append callback.
    using StorageType = index::GrowingVectorStorageType<EngineType>;
    if constexpr (std::is_same_v<EngineType, float>) {
        const auto& values = data.vectors().float_vector().data();
        const auto dim = field_meta.get_dim();
        AssertInfo(
            values.size() >=
                static_cast<size_t>((physical_begin + physical_count) * dim),
            "growing float vector payload is truncated");
        consume(physical_count == 0 ? nullptr
                                    : values.data() + physical_begin * dim,
                dim);
    } else if constexpr (std::is_same_v<EngineType, float16>) {
        const auto& bytes = data.vectors().float16_vector();
        const auto dim = field_meta.get_dim();
        AssertInfo(bytes.size() >=
                       static_cast<size_t>((physical_begin + physical_count) *
                                           dim * sizeof(float16)),
                   "growing float16 vector payload is truncated");
        consume(physical_count == 0
                    ? nullptr
                    : reinterpret_cast<const float16*>(bytes.data()) +
                          physical_begin * dim,
                dim);
    } else if constexpr (std::is_same_v<EngineType, bfloat16>) {
        const auto& bytes = data.vectors().bfloat16_vector();
        const auto dim = field_meta.get_dim();
        AssertInfo(bytes.size() >=
                       static_cast<size_t>((physical_begin + physical_count) *
                                           dim * sizeof(bfloat16)),
                   "growing bfloat16 vector payload is truncated");
        consume(physical_count == 0
                    ? nullptr
                    : reinterpret_cast<const bfloat16*>(bytes.data()) +
                          physical_begin * dim,
                dim);
    } else {
        static_assert(std::is_same_v<EngineType, sparse_u32_f32>);
        const auto& sparse = data.vectors().sparse_float_vector();
        AssertInfo(sparse.contents_size() >= physical_begin + physical_count,
                   "growing sparse vector payload is truncated");
        std::vector<std::string_view> rows;
        rows.reserve(static_cast<size_t>(physical_count));
        for (int64_t i = 0; i < physical_count; ++i) {
            rows.emplace_back(sparse.contents(physical_begin + i));
        }
        auto values = SparseBytesToRows(rows);
        consume(static_cast<const StorageType*>(values.get()), sparse.dim());
    }
}

template <typename EngineType, typename Consume>
void
WithLoadedVectorValues(const FieldDataPtr& data,
                       int64_t physical_begin,
                       int64_t physical_count,
                       const FieldMeta& field_meta,
                       Consume&& consume) {
    using StorageType = index::GrowingVectorStorageType<EngineType>;
    if constexpr (std::is_same_v<EngineType, sparse_u32_f32>) {
        const auto* values = static_cast<const StorageType*>(data->Data());
        const auto sparse_data =
            std::dynamic_pointer_cast<const FieldData<SparseFloatVector>>(data);
        AssertInfo(sparse_data != nullptr,
                   "growing sparse FieldData has an incompatible "
                   "representation");
        consume(physical_count == 0 ? nullptr : values + physical_begin,
                sparse_data->Dim());
    } else {
        const auto dim = field_meta.get_dim();
        const auto* values = static_cast<const StorageType*>(data->Data());
        consume(physical_count == 0 ? nullptr : values + physical_begin * dim,
                dim);
    }
}

FieldDataPtr
CheckpointFieldData(const FieldMeta& field,
                    const std::shared_ptr<arrow::Array>& array,
                    int64_t rows) {
    const auto type = field.get_data_type();
    auto data = storage::CreateFieldData(
        type,
        field.get_element_type(),
        field.is_nullable(),
        IsVectorDataType(type) && !IsSparseFloatVectorDataType(type)
            ? field.get_dim()
            : 1,
        rows,
        field.is_native_list_array() && type == DataType::ARRAY
            ? std::make_optional(field.get_array_type_schema())
            : std::nullopt);
    data->FillFieldData(rows == array->length() ? array
                                                : array->Slice(0, rows));
    return data;
}

int64_t
GetLoadedFieldRows(
    std::span<const std::unordered_map<FieldId, std::vector<FieldDataPtr>>>
        column_group_results,
    FieldId field_id) {
    int64_t rows = 0;
    bool found = false;
    for (const auto& column_group_result : column_group_results) {
        auto it = column_group_result.find(field_id);
        if (it == column_group_result.end()) {
            continue;
        }
        found = true;
        for (const auto& field_data : it->second) {
            rows += field_data->get_num_rows();
        }
    }
    return found ? rows : -1;
}

void
AssertLoadedFieldRows(
    std::span<const std::unordered_map<FieldId, std::vector<FieldDataPtr>>>
        column_group_results,
    FieldId field_id,
    int64_t expected_rows,
    const char* field_name) {
    if (expected_rows == 0) {
        return;
    }
    auto rows = GetLoadedFieldRows(column_group_results, field_id);
    if (!(rows == expected_rows)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "growing segment loads {} rows for {} field {}, "
                  "but load info expects {} rows",
                  rows,
                  field_name,
                  field_id.get(),
                  expected_rows);
    }
}

void
AssertAllLoadedFieldRows(
    const std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>&
        column_group_results,
    int64_t expected_rows) {
    if (expected_rows == 0) {
        return;
    }

    std::unordered_map<FieldId, int64_t> loaded_rows;
    for (const auto& column_group_result : column_group_results) {
        for (const auto& [field_id, field_data] : column_group_result) {
            auto& rows = loaded_rows[field_id];
            for (const auto& data : field_data) {
                rows += data->get_num_rows();
            }
        }
    }

    for (const auto& [field_id, rows] : loaded_rows) {
        if (!(rows == expected_rows)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "growing segment StorageV3 manifest loads {} rows for "
                      "field {}, but SegmentLoadInfo expects {} rows",
                      rows,
                      field_id.get(),
                      expected_rows);
        }
    }
}

int32_t
GetVectorArrayLength(const proto::schema::VectorField& vec_field,
                     DataType element_type,
                     int64_t dim) {
    if (vec_field.valid_data_size() != 0) {
        return vec_field.valid_data_size();
    }
    switch (element_type) {
        case DataType::VECTOR_FLOAT:
            return vec_field.float_vector().data_size() / dim;
        case DataType::VECTOR_FLOAT16:
            return vec_field.float16_vector().size() / (dim * 2);
        case DataType::VECTOR_BFLOAT16:
            return vec_field.bfloat16_vector().size() / (dim * 2);
        case DataType::VECTOR_BINARY:
            return vec_field.binary_vector().size() / (dim / 8);
        case DataType::VECTOR_INT8:
            return vec_field.int8_vector().size() / dim;
        default:
            ThrowInfo(ErrorCode::UnexpectedError,
                      "Unexpected VECTOR_ARRAY element type: {}",
                      element_type);
    }
    return 0;
}

bool
TryAddLogicalSize(CFieldLogicalSize& total, CFieldLogicalSize size) {
    constexpr auto max = std::numeric_limits<uint64_t>::max();
    if (size.payload_bytes > max - total.payload_bytes ||
        size.validity_bits > max - total.validity_bits) {
        return false;
    }
    total.payload_bytes += size.payload_bytes;
    total.validity_bits += size.validity_bits;
    return true;
}

// Insert data can be dense with NULL placeholders or compact with just
// the present values. Only dense data uses the mask to index its payload.
template <typename Values, typename Visit>
void
VisitPresentValues(const Values& values,
                   const google::protobuf::RepeatedField<bool>& valid,
                   Visit visit) {
    const bool dense = values.size() == valid.size();
    for (int i = 0; i < values.size(); ++i) {
        if (!dense || valid[i]) {
            visit(values.Get(i));
        }
    }
}

uint64_t
RowValidityBits(const FieldMeta& field, uint64_t rows) {
    // For a flattened StructArray, the parent owns the shared row mask.
    return field.is_nullable() && !IsStructSubField(field.get_name().get())
               ? rows
               : 0;
}

void
AddScalarArraySize(CFieldLogicalSize& size,
                   const ScalarFieldProto& array,
                   DataType element_type,
                   bool nullable,
                   const proto::schema::TypeSchema* element_schema) {
    const auto& valid = array.valid_data();
    if (element_type == DataType::ARRAY) {
        const auto& values = array.array_data().data();
        if (nullable) {
            size.validity_bits += std::max(values.size(), valid.size());
        }
        const auto& child = element_schema->array_element();
        const auto child_type = child.has_array_element()
                                    ? DataType::ARRAY
                                    : static_cast<DataType>(child.leaf_type());
        VisitPresentValues(values, valid, [&](const auto& value) {
            AddScalarArraySize(
                size, value, child_type, child.nullable(), &child);
        });
        return;
    }

    if (IsStringDataType(element_type)) {
        const auto& values = array.string_data().data();
        if (nullable) {
            size.validity_bits += std::max(values.size(), valid.size());
        }
        VisitPresentValues(values, valid, [&](const auto& value) {
            size.payload_bytes += value.size();
        });
        return;
    }

    const auto count =
        element_type == DataType::TIMESTAMPTZ
            ? static_cast<size_t>(array.timestamptz_data().data_size())
            : GetLeafElementCount(array, element_type);
    if (nullable) {
        size.validity_bits +=
            std::max(count, static_cast<size_t>(valid.size()));
    }
    const auto present =
        valid.empty() ? count : std::count(valid.begin(), valid.end(), true);
    size.payload_bytes += present * GetDataTypeSize(element_type);
}

void
AddScalarArraySize(CFieldLogicalSize& size,
                   const ScalarFieldProto& array,
                   const FieldMeta& field) {
    const auto* element = field.is_native_list_array()
                              ? &field.get_array_type_schema().array_element()
                              : nullptr;
    AddScalarArraySize(size,
                       array,
                       field.get_element_type(),
                       field.is_element_nullable(),
                       element);
}

std::optional<CFieldLogicalSize>
MeasureInsertField(const DataArray& data,
                   const FieldMeta& field,
                   uint64_t rows) {
    const auto type = field.get_data_type();
    const auto& valid = GetFieldDataRowValidData(data);
    CFieldLogicalSize size{0, RowValidityBits(field, rows)};
    if (!IsVariableDataType(type)) {
        const auto present =
            valid.empty() ? rows : std::count(valid.begin(), valid.end(), true);
        size.payload_bytes = field.get_sizeof() * present;
        return size;
    }

    auto add_bytes = [&](const auto& values) {
        VisitPresentValues(values, valid, [&](const auto& value) {
            size.payload_bytes += value.size();
        });
    };

    switch (type) {
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            add_bytes(data.scalars().string_data().data());
            break;
        case DataType::JSON:
            add_bytes(data.scalars().json_data().data());
            break;
        case DataType::GEOMETRY:
            add_bytes(data.scalars().geometry_data().data());
            break;
        case DataType::VECTOR_SPARSE_U32_F32:
            add_bytes(data.vectors().sparse_float_vector().contents());
            break;
        case DataType::ARRAY:
            VisitPresentValues(
                data.scalars().array_data().data(),
                valid,
                [&](const auto& row) { AddScalarArraySize(size, row, field); });
            break;
        case DataType::VECTOR_ARRAY: {
            const auto dim = field.get_dim();
            const auto element_type = field.get_element_type();
            VisitPresentValues(
                data.vectors().vector_array().data(),
                valid,
                [&](const auto& row) {
                    const auto length =
                        GetVectorArrayLength(row, element_type, dim);
                    const auto& element_valid = row.valid_data();
                    const auto present = element_valid.empty()
                                             ? length
                                             : std::count(element_valid.begin(),
                                                          element_valid.end(),
                                                          true);
                    size.payload_bytes +=
                        present * GetDataTypeSize(element_type, dim);
                    if (field.is_element_nullable()) {
                        size.validity_bits += length;
                    }
                });
            break;
        }
        default:
            return std::nullopt;
    }
    return size;
}

template <typename IsValid, typename StringLength>
void
AddLoadedArrayLeafSize(CFieldLogicalSize& size,
                       DataType element_type,
                       bool nullable,
                       size_t length,
                       IsValid is_valid,
                       StringLength string_length) {
    if (nullable) {
        size.validity_bits += length;
    }

    if (IsStringDataType(element_type)) {
        for (size_t i = 0; i < length; ++i) {
            if (is_valid(i)) {
                size.payload_bytes += string_length(i);
            }
        }
        return;
    }

    size_t present = 0;
    for (size_t i = 0; i < length; ++i) {
        present += is_valid(i);
    }
    size.payload_bytes += present * GetDataTypeSize(element_type);
}

void
AddLoadedArraySize(CFieldLogicalSize& size, const ArrayValueView& array) {
    const auto& element = array.type().array_element();
    const auto element_type = array.element_type();
    const auto length = array.size();
    if (element_type != DataType::ARRAY) {
        AddLoadedArrayLeafSize(
            size,
            element_type,
            element.nullable(),
            length,
            [&array](size_t i) { return array.is_valid(i); },
            [&array](size_t i) {
                return array.get_data_unchecked<std::string_view>(i).size();
            });
        return;
    }

    if (element.nullable()) {
        size.validity_bits += length;
    }
    for (size_t i = 0; i < length; ++i) {
        if (array.is_valid(i)) {
            AddLoadedArraySize(size, array.array_at(i));
        }
    }
}

CFieldLogicalSize
MeasureLoadedField(const std::vector<FieldDataPtr>& batches,
                   const FieldMeta& field,
                   size_t rows) {
    CFieldLogicalSize size{0, RowValidityBits(field, rows)};
    const auto type = field.get_data_type();
    for (const auto& data : batches) {
        const auto length = data->get_num_rows();
        if (!IsVariableDataType(type)) {
            // Some FieldData readers populate validity without caching a null count.
            const auto present = data->IsNullable() && length > 0
                                     ? arrow::internal::CountSetBits(
                                           data->ValidData(), 0, length)
                                     : length;
            size.payload_bytes += field.get_sizeof() * present;
            continue;
        }
        if (type == DataType::VECTOR_SPARSE_U32_F32) {
            // Sparse FieldData stores only present rows and DataSize() sums
            // their index/value bytes.
            size.payload_bytes += data->DataSize();
            continue;
        }
        int64_t physical = 0;
        for (int64_t row = 0; row < length; ++row) {
            if (data->IsNullable() && !data->is_valid(row)) {
                continue;
            }
            if (type == DataType::ARRAY) {
                // The decoded ARRAY column preserves the element validity.
                if (field.is_native_list_array()) {
                    const auto& value =
                        static_cast<const ArrayValue*>(data->Data())[row];
                    AddLoadedArraySize(size, value.View());
                } else {
                    const auto& value =
                        static_cast<const Array*>(data->Data())[row];
                    AddLoadedArrayLeafSize(
                        size,
                        field.get_element_type(),
                        field.is_element_nullable(),
                        value.length(),
                        [&value](int i) { return value.is_element_valid(i); },
                        [&value](int i) {
                            return value.get_data_unchecked<std::string_view>(i)
                                .size();
                        });
                }
            } else if (type == DataType::VECTOR_ARRAY) {
                // Nullable vector-array FieldData compacts the present rows.
                const auto& value =
                    static_cast<const VectorArray*>(data->Data())[physical++];
                size.payload_bytes += value.byte_size();
                if (field.is_element_nullable()) {
                    size.validity_bits += value.length();
                }
            } else {
                size.payload_bytes += data->DataSize(row);
            }
        }
    }
    return size;
}

void
ExtractArrayLengthsFromFieldData(const std::vector<FieldDataPtr>& field_data,
                                 const FieldMeta& field_meta,
                                 int32_t* array_lengths) {
    auto data_type = field_meta.get_data_type();
    int64_t offset = 0;

    for (const auto& data : field_data) {
        auto num_rows = data->get_num_rows();

        if (data_type == DataType::VECTOR_ARRAY) {
            auto* raw_data = static_cast<const VectorArray*>(data->Data());
            int64_t physical_row = 0;
            for (int64_t i = 0; i < num_rows; ++i) {
                if (data->IsNullable() && !data->is_valid(i)) {
                    array_lengths[offset + i] = 0;
                    continue;
                }
                auto source_index = data->IsNullable() ? physical_row++ : i;
                array_lengths[offset + i] = raw_data[source_index].length();
            }
        } else {
            if (field_meta.is_native_list_array()) {
                auto* raw_data = static_cast<const ArrayValue*>(data->Data());
                for (int64_t i = 0; i < num_rows; ++i) {
                    array_lengths[offset + i] =
                        data->IsNullable() && !data->is_valid(i)
                            ? 0
                            : static_cast<int32_t>(raw_data[i].size());
                }
            } else {
                // Regular nullable ARRAY FieldData is dense: invalid rows
                // retain their physical Array slot but contribute no logical
                // elements.
                auto* raw_data = static_cast<const Array*>(data->Data());
                for (int64_t i = 0; i < num_rows; ++i) {
                    if (data->IsNullable() && !data->is_valid(i)) {
                        array_lengths[offset + i] = 0;
                        continue;
                    }
                    array_lengths[offset + i] = raw_data[i].length();
                }
            }
        }
        offset += num_rows;
    }
}

void
ExtractArrayLengths(const proto::schema::FieldData& field_data,
                    const FieldMeta& field_meta,
                    int64_t num_rows,
                    int32_t* array_lengths) {
    auto data_type = field_meta.get_data_type();
    const auto& valid_data = GetFieldDataRowValidData(field_data);
    if (data_type == DataType::VECTOR_ARRAY) {
        const auto& vector_array = field_data.vectors().vector_array();
        int64_t dim = field_meta.get_dim();
        auto element_type = field_meta.get_element_type();
        bool compact_nullable = false;
        if (field_meta.is_nullable()) {
            int64_t valid_count = 0;
            if (valid_data.size() == num_rows) {
                for (int64_t i = 0; i < num_rows; ++i) {
                    if (valid_data[i]) {
                        ++valid_count;
                    }
                }
            }
            auto dense_aligned = vector_array.data_size() == num_rows;
            compact_nullable = valid_data.size() == num_rows &&
                               vector_array.data_size() == valid_count;
            AssertInfo(
                dense_aligned || compact_nullable,
                "nullable VECTOR_ARRAY supports only dense-aligned data "
                "(data_size == num_rows) or compact data "
                "(valid_data_size == num_rows and data_size == valid_count), "
                "got data_size {}, valid_data_size {}, num_rows {}, "
                "valid_count {}",
                vector_array.data_size(),
                valid_data.size(),
                num_rows,
                valid_count);
            compact_nullable = compact_nullable && !dense_aligned;
        } else {
            AssertInfo(vector_array.data_size() == num_rows,
                       "non-nullable VECTOR_ARRAY data_size {} must match "
                       "num_rows {}",
                       vector_array.data_size(),
                       num_rows);
        }
        int64_t physical_row = 0;
        auto has_valid_data = valid_data.size() == num_rows;

        for (int i = 0; i < num_rows; ++i) {
            if (field_meta.is_nullable() && has_valid_data && !valid_data[i]) {
                array_lengths[i] = 0;
                continue;
            }

            auto source_index = compact_nullable ? physical_row++ : i;
            AssertInfo(source_index < vector_array.data_size(),
                       "VECTOR_ARRAY row {} is missing from field data",
                       source_index);
            array_lengths[i] = GetVectorArrayLength(
                vector_array.data(source_index), element_type, dim);
        }
    } else {
        // ARRAY: extract from scalars().array_data().data(i)
        const auto& array_data = field_data.scalars().array_data();
        if (field_meta.is_native_list_array()) {
            const auto has_valid_data = valid_data.size() == num_rows;
            const auto nested =
                field_meta.get_element_type() == DataType::ARRAY;
            int64_t valid_count = 0;
            if (has_valid_data) {
                for (int64_t i = 0; i < num_rows; ++i) {
                    valid_count += valid_data[i];
                }
            }
            const bool compact_nullable =
                has_valid_data && array_data.data_size() == valid_count &&
                array_data.data_size() != num_rows;
            AssertInfo(array_data.data_size() == num_rows || compact_nullable,
                       "native list field {} has {} payload rows for {} "
                       "logical rows and {} valid rows",
                       field_meta.get_id().get(),
                       array_data.data_size(),
                       num_rows,
                       valid_count);
            int64_t physical_row = 0;
            for (int64_t i = 0; i < num_rows; ++i) {
                if (has_valid_data && !valid_data[i]) {
                    array_lengths[i] = 0;
                    continue;
                }
                const auto& row =
                    array_data.data(compact_nullable ? physical_row++ : i);
                array_lengths[i] =
                    row.valid_data_size() > 0
                        ? row.valid_data_size()
                        : (nested ? row.array_data().data_size()
                                  : GetLeafElementCount(
                                        row, field_meta.get_element_type()));
            }
            return;
        }
        auto element_type = field_meta.get_element_type();

        for (int i = 0; i < num_rows; ++i) {
            int32_t array_len = 0;

            switch (element_type) {
                case DataType::BOOL:
                    array_len = array_data.data(i).bool_data().data_size();
                    break;
                case DataType::INT8:
                case DataType::INT16:
                case DataType::INT32:
                    array_len = array_data.data(i).int_data().data_size();
                    break;
                case DataType::INT64:
                    array_len = array_data.data(i).long_data().data_size();
                    break;
                case DataType::FLOAT:
                    array_len = array_data.data(i).float_data().data_size();
                    break;
                case DataType::DOUBLE:
                    array_len = array_data.data(i).double_data().data_size();
                    break;
                case DataType::STRING:
                case DataType::VARCHAR:
                    array_len = array_data.data(i).string_data().data_size();
                    break;
                default:
                    ThrowInfo(ErrorCode::UnexpectedError,
                              "Unexpected array type: {}",
                              element_type);
            }

            array_lengths[i] = array_len;
        }
    }

    // Handle nullable fields
    if (field_meta.is_nullable() && !valid_data.empty()) {
        for (int i = 0; i < num_rows; ++i) {
            if (!valid_data[i]) {
                array_lengths[i] = 0;  // null → empty array
            }
        }
    }
}

void
ValidateGeometryInsertDataShape(const proto::schema::FieldData& field_data,
                                const FieldMeta& field_meta,
                                int64_t num_rows) {
    AssertInfo(
        field_data.has_scalars() && field_data.scalars().has_geometry_data(),
        "geometry field {} is missing geometry payload",
        field_meta.get_id().get());

    const auto data_size = field_data.scalars().geometry_data().data_size();
    AssertInfo(data_size == num_rows,
               "geometry field {} payload size {} must match num_rows {}",
               field_meta.get_id().get(),
               data_size,
               num_rows);

    if (field_meta.is_nullable()) {
        // New payloads carry validity in ScalarField.valid_data, legacy ones
        // in FieldData.valid_data; resolve it the same way the ingest path
        // reads it (GetFieldDataRowValidData).
        const auto valid_size = GetFieldDataRowValidData(field_data).size();
        AssertInfo(valid_size == num_rows,
                   "nullable geometry field {} valid_data size {} must match "
                   "num_rows {}",
                   field_meta.get_id().get(),
                   valid_size,
                   num_rows);
    }
}

// A StorageV2 column-group load only carries fields that were written to
// binlogs. A TEXT field added to the schema after the segment was written
// (AddField) has no binlog column, so the schema alone must not reject the
// load: the empty column is backfilled by FillAbsentFields. Only a load info
// that actually carries TEXT field data is invalid, because TEXT cannot be
// persisted without a StorageV3 manifest (LOB spillover / query path).
bool
LoadInfoHasTextField(const LoadFieldDataInfo& load_info, const Schema& schema) {
    for (const auto& [_, info] : load_info.field_infos) {
        auto fid = FieldId(info.field_id);
        if (schema.has_field(fid) &&
            schema.operator[](fid).get_data_type() == DataType::TEXT) {
            return true;
        }
    }
    return false;
}

}  // anonymous namespace

void
SegmentGrowingImpl::InitializeStructElementOffsets() {
    std::unique_lock lock(struct_element_offsets_map_mutex_);
    auto schema = get_schema_snapshot();

    // Group fields by struct_name
    std::unordered_map<std::string, std::vector<FieldId>> struct_fields;

    for (auto field_id : schema->get_field_ids()) {
        const auto& field_meta = (*schema)[field_id];
        auto struct_name = GetStructNameForArrayField(field_meta);
        if (struct_name.has_value()) {
            struct_fields[*struct_name].push_back(field_id);
        }
    }

    // Create one StructElementOffsetsGrowing per struct, shared by all its fields
    for (const auto& [struct_name, field_ids] : struct_fields) {
        auto struct_element_offsets =
            std::make_shared<StructElementOffsetsGrowing>();

        // The first sub-field in schema order supplies lengths for inserts.
        FieldId representative_field = field_ids[0];

        // Map all field_ids from this struct to the same StructElementOffsetsGrowing
        for (auto field_id : field_ids) {
            struct_element_offsets_map_[field_id] = struct_element_offsets;
        }

        // Record representative field for Insert-time updates
        struct_representative_fields_.insert(representative_field);

        LOG_INFO(
            "Created StructElementOffsetsGrowing for struct '{}' with {} "
            "fields, "
            "representative field_id={}",
            struct_name,
            field_ids.size(),
            representative_field.get());
    }
}

void
SegmentGrowingImpl::InitializeFunctionOutputIndexes(
    const Schema& schema,
    const std::function<bool(FieldId)>& has_field_in_input) {
    // Select function-output owners from the first nonempty input.
    // Schema changes flush and fence existing growing segments via
    // AlterCollection -> flushAndFenceSegmentAllocUntil, preventing
    // pre- and post-schema-change rows from mixing in one segment.
    std::call_once(function_output_indexes_once_, [&] {
        growing_indexes_.Initialize(
            schema,
            index_meta_,
            segcore_config_,
            id_,
            insert_record_,
            [&](FieldId id) {
                return schema.is_function_output(id) &&
                       insert_record_.is_data_exist(id) &&
                       has_field_in_input(id);
            });
    });
}

int64_t
SegmentGrowingImpl::PreInsert(int64_t size) {
    auto reserved_begin = insert_record_.reserved.fetch_add(size);
    return reserved_begin;
}

void
SegmentGrowingImpl::mask_with_delete(BitsetTypeView& bitset,
                                     int64_t ins_barrier,
                                     Timestamp timestamp) const {
    deleted_record_.Query(bitset, ins_barrier, timestamp);
}

void
SegmentGrowingImpl::try_remove_chunks(FieldId fieldId,
                                      const Schema& schema,
                                      int64_t covered_row_end) {
    if (!schema[fieldId].is_vector() || !growing_indexes_.Has(fieldId)) {
        return;
    }
    auto* column = insert_record_.get_data_base(fieldId);
    if (!column || column->num_chunk() == 0) {
        return;
    }
    // Arm first, then check for an already-published reader. Either side of
    // the last write / first publication race can complete the handoff.
    growing_indexes_.ArmRawColumnRelease(fieldId, column, covered_row_end);
    if (growing_indexes_.CanReleaseVectorColumn(fieldId, covered_row_end)) {
        column->clear();
    }
}

void
SegmentGrowingImpl::StageInsertVectorInput(
    int64_t row_begin,
    int64_t row_end,
    const std::shared_ptr<InsertRecordProto>& insert_record,
    const std::unordered_map<FieldId, int64_t>& field_offsets) {
    bool needed = false;
    auto schema = get_schema_snapshot();
    for (const auto& [field_id, field_meta] : schema->get_fields()) {
        if (IsVectorDataType(field_meta.get_data_type()) &&
            growing_indexes_.Has(field_id)) {
            needed = true;
            break;
        }
    }
    if (!needed) {
        return;
    }

    PendingVectorInput pending;
    pending.row_end = row_end;
    pending.insert_record = insert_record;
    pending.insert_field_offsets = field_offsets;

    const auto row_count = row_end - row_begin;
    for (const auto& [field_id, field_meta] : schema->get_fields()) {
        if (!IsVectorDataType(field_meta.get_data_type()) ||
            !growing_indexes_.Has(field_id)) {
            continue;
        }
        auto offset_it = field_offsets.find(field_id);
        if (offset_it == field_offsets.end()) {
            continue;
        }
        const auto& data = insert_record->fields_data(offset_it->second);
        PendingVectorInput::FieldLocation location;
        if (field_meta.is_nullable()) {
            const auto& validity = GetFieldDataRowValidData(data);
            AssertInfo(validity.size() == static_cast<size_t>(row_count),
                       "nullable growing vector field {} validity has {} "
                       "rows, expected {}",
                       field_id.get(),
                       validity.size(),
                       row_count);
            location.valid_prefix = BuildValidityPrefix(
                row_count,
                [&](int64_t i) { return validity[static_cast<size_t>(i)]; });
        }
        pending.field_locations.emplace(field_id, std::move(location));
    }

    std::lock_guard lock(growing_index_feed_mutex_);
    growing_indexes_.SuspendRawColumnRelease();
    const auto result =
        pending_vector_inputs_.try_emplace(row_begin, std::move(pending));
    AssertInfo(result.second,
               "duplicate pending growing vector insert range [{}, {})",
               row_begin,
               row_end);
}

void
SegmentGrowingImpl::StageLoadedVectorInput(
    FieldId field_id,
    int64_t row_begin,
    int64_t row_end,
    const std::vector<FieldDataPtr>& field_data) {
    if (!growing_indexes_.Has(field_id)) {
        return;
    }
    const auto schema = get_schema_snapshot();
    const auto& field_meta = schema->operator[](field_id);
    auto retained = field_data;
    PendingVectorInput::FieldLocation location;
    location.loaded_row_ends.reserve(retained.size());
    location.loaded_physical_ends.reserve(retained.size());
    int64_t logical_rows = 0;
    int64_t physical_rows = 0;
    for (const auto& data : retained) {
        AssertInfo(data != nullptr,
                   "loaded growing vector field {} contains null FieldData",
                   field_id.get());
        logical_rows += data->get_num_rows();
        physical_rows += field_meta.is_nullable() ? data->get_valid_rows()
                                                  : data->get_num_rows();
        location.loaded_row_ends.push_back(logical_rows);
        location.loaded_physical_ends.push_back(physical_rows);
    }
    AssertInfo(logical_rows == row_end - row_begin,
               "loaded growing vector field {} contains {} rows, expected {}",
               field_id.get(),
               logical_rows,
               row_end - row_begin);
    if (field_meta.is_nullable()) {
        size_t part = 0;
        int64_t part_begin = 0;
        location.valid_prefix =
            BuildValidityPrefix(logical_rows, [&](int64_t i) {
                while (i >= location.loaded_row_ends[part]) {
                    part_begin = location.loaded_row_ends[part++];
                }
                return retained[part]->is_valid(i - part_begin);
            });
    }
    location.loaded_fields = std::move(retained);

    std::lock_guard lock(growing_index_feed_mutex_);
    growing_indexes_.SuspendRawColumnRelease();
    auto [it, inserted] = pending_vector_inputs_.try_emplace(row_begin);
    auto& pending = it->second;
    if (inserted) {
        pending.row_end = row_end;
    }
    AssertInfo(pending.row_end == row_end && !pending.insert_record,
               "inconsistent pending growing vector load range [{}, {})",
               row_begin,
               row_end);
    const auto location_result =
        pending.field_locations.try_emplace(field_id, std::move(location));
    AssertInfo(location_result.second,
               "duplicate pending loaded vector location {} for range [{}, {})",
               field_id.get(),
               row_begin,
               row_end);
}

void
SegmentGrowingImpl::CompleteGrowingRawRange(int64_t row_begin,
                                            int64_t row_end,
                                            bool require_index_flush) {
    AssertInfo(row_begin >= 0 && row_begin <= row_end,
               "invalid completed growing raw range [{}, {})",
               row_begin,
               row_end);
    std::lock_guard lock(growing_index_feed_mutex_);
    growing_raw_ready_.AddSegment(row_begin, row_end);
    if (require_index_flush) {
        growing_index_required_flush_end_ = std::max(
            growing_index_required_flush_end_.value_or(row_end), row_end);
    }
    PublishGrowingIndexesThroughRawReady();
}

void
SegmentGrowingImpl::PublishGrowingIndexesThroughRawReady() {
    const auto raw_ready_end = growing_raw_ready_.GetAck();
    AssertInfo(growing_index_feed_cursor_ <= raw_ready_end,
               "growing index feed cursor {} exceeds raw-ready row end {}",
               growing_index_feed_cursor_,
               raw_ready_end);

    auto schema = get_schema_snapshot();
    const auto configured_batch_rows = segcore_config_.get_chunk_rows();
    AssertInfo(configured_batch_rows > 0,
               "growing index feed batch size must be positive");
    const auto batch_rows =
        std::min<int64_t>(configured_batch_rows, kTextLobIndexBuildBatchSize);

    auto flush_required_generation = [&]() {
        if (growing_index_required_flush_end_.has_value() &&
            growing_index_feed_cursor_ >= *growing_index_required_flush_end_) {
            growing_indexes_.FlushAll();
            growing_index_required_flush_end_.reset();
        }
    };

    // A previous load may have fed its complete range and then failed while
    // publishing an owner generation. Retry that boundary before accepting a
    // later Insert range into the owners.
    flush_required_generation();

    while (growing_index_feed_cursor_ < raw_ready_end) {
        if (!growing_index_pending_feed_end_.has_value()) {
            auto next_end = std::min<int64_t>(
                raw_ready_end, growing_index_feed_cursor_ + batch_rows);
            auto pending_it =
                pending_vector_inputs_.lower_bound(growing_index_feed_cursor_);
            if (pending_it != pending_vector_inputs_.end() &&
                pending_it->first == growing_index_feed_cursor_) {
                next_end = std::min(next_end, pending_it->second.row_end);
            } else {
                if (pending_it != pending_vector_inputs_.begin()) {
                    const auto previous = std::prev(pending_it);
                    if (previous->second.row_end > growing_index_feed_cursor_) {
                        next_end = std::min(next_end, previous->second.row_end);
                    }
                }
                if (pending_it != pending_vector_inputs_.end()) {
                    next_end = std::min(next_end, pending_it->first);
                }
            }
            growing_index_pending_feed_end_ = next_end;
        }
        const auto batch_end = *growing_index_pending_feed_end_;
        AssertInfo(batch_end > growing_index_feed_cursor_ &&
                       batch_end <= raw_ready_end,
                   "invalid pending growing index feed range [{}, {}) for "
                   "raw-ready end {}",
                   growing_index_feed_cursor_,
                   batch_end,
                   raw_ready_end);

        for (const auto& [field_id, field_meta] : schema->get_fields()) {
            if (growing_indexes_.Has(field_id)) {
                FeedGrowingIndexRange(
                    field_meta, growing_index_feed_cursor_, batch_end);
            }
        }

        // Preserve this exact batch end across an exception. Every owner then
        // retries the same immutable range; no owner is asked to accept a
        // larger partially overlapping batch.
        growing_index_feed_cursor_ = batch_end;
        growing_index_pending_feed_end_.reset();
        flush_required_generation();
    }

    // Reclamation allocates the replacement chunk directory. Complete it
    // before advancing the main visibility ACK so an allocation failure can
    // retry this exact accepted prefix without returning an error after rows
    // became visible. A later staged input may still be writing into the raw
    // generation outside this mutex; retain that generation until the staged
    // range itself reaches this accepted boundary.
    const bool has_unaccepted_staged_input = std::any_of(
        pending_vector_inputs_.begin(),
        pending_vector_inputs_.end(),
        [&](const auto& input) {
            return input.second.row_end > growing_index_feed_cursor_;
        });
    if (!has_unaccepted_staged_input) {
        for (const auto& [field_id, field_meta] : schema->get_fields()) {
            if (IsVectorDataType(field_meta.get_data_type())) {
                try_remove_chunks(
                    field_id, *schema, growing_index_feed_cursor_);
            }
        }
    }

    const auto visible_end = insert_record_.row_count();
    AssertInfo(visible_end <= growing_index_feed_cursor_,
               "query-visible growing row end {} exceeds indexed prefix {}",
               visible_end,
               growing_index_feed_cursor_);
    if (visible_end < growing_index_feed_cursor_) {
        // AckResponder inserts the new end before erasing the existing begin.
        // Allocation failure therefore leaves the query-visible boundary
        // unchanged, while the already-fed prefix remains retryable here.
        std::lock_guard lock(field_usage_mutex_);
        insert_record_.ack_responder_->AddSegment(visible_end,
                                                  growing_index_feed_cursor_);
        for (auto& [_, usage] : field_usage_) {
            usage.PublishThrough(growing_index_feed_cursor_);
        }
    }

    const auto published_end = insert_record_.row_count();
    for (auto it = pending_vector_inputs_.begin();
         it != pending_vector_inputs_.end() &&
         it->second.row_end <= published_end;) {
        it = pending_vector_inputs_.erase(it);
    }
}

void
SegmentGrowingImpl::FeedGrowingIndexRange(const FieldMeta& field_meta,
                                          int64_t row_begin,
                                          int64_t row_end,
                                          GrowingIndexSet::Appender* staged) {
    AssertInfo(row_begin >= 0 && row_begin <= row_end,
               "invalid growing index feed range [{}, {}) for field {}",
               row_begin,
               row_end,
               field_meta.get_id().get());
    if (row_begin == row_end) {
        return;
    }

    const auto field_id = field_meta.get_id();
    const auto data_type = field_meta.get_data_type();

    auto append_vector = [&]<typename T>(int64_t offset,
                                         const index::VectorBatch<T>& batch) {
        if (staged != nullptr) {
            GrowingIndexSet::AppendTo(*staged, field_id, offset, batch);
        } else {
            growing_indexes_.Append(field_id, offset, batch);
        }
    };

    if (IsVectorDataType(data_type)) {
        AssertInfo(data_type == DataType::VECTOR_FLOAT ||
                       data_type == DataType::VECTOR_FLOAT16 ||
                       data_type == DataType::VECTOR_BFLOAT16 ||
                       data_type == DataType::VECTOR_SPARSE_U32_F32,
                   "field {} type {} has no connected growing vector feed",
                   field_id.get(),
                   data_type);

        auto pending_it = pending_vector_inputs_.upper_bound(row_begin);
        if (pending_it != pending_vector_inputs_.begin()) {
            --pending_it;
        } else {
            pending_it = pending_vector_inputs_.end();
        }
        const PendingVectorInput* pending = nullptr;
        int64_t pending_begin = 0;
        if (pending_it != pending_vector_inputs_.end() &&
            pending_it->first <= row_begin &&
            row_end <= pending_it->second.row_end) {
            pending = &pending_it->second;
            pending_begin = pending_it->first;
        }

        auto make_validity = [&](auto&& is_valid,
                                 int64_t source_begin,
                                 int64_t source_count,
                                 FixedVector<bool>& valid,
                                 int64_t& physical_count) -> const bool* {
            physical_count = source_count;
            if (!field_meta.is_nullable()) {
                return static_cast<const bool*>(nullptr);
            }
            valid.resize(static_cast<size_t>(source_count));
            physical_count = 0;
            for (int64_t i = 0; i < source_count; ++i) {
                const bool value = is_valid(source_begin + i);
                valid[static_cast<size_t>(i)] = value;
                physical_count += value ? 1 : 0;
            }
            return valid.data();
        };

        auto feed_typed = [&]<typename EngineType, typename RawTrait>() {
            using StorageType = index::GrowingVectorStorageType<EngineType>;

            if (pending != nullptr && pending->insert_record != nullptr) {
                auto offset_it = pending->insert_field_offsets.find(field_id);
                if (offset_it != pending->insert_field_offsets.end()) {
                    const auto& data =
                        pending->insert_record->fields_data(offset_it->second);
                    const auto source_begin = row_begin - pending_begin;
                    const auto source_count = row_end - row_begin;
                    auto location_it = pending->field_locations.find(field_id);
                    AssertInfo(
                        location_it != pending->field_locations.end(),
                        "pending growing vector field {} has no input location",
                        field_id.get());
                    const auto& location = location_it->second;
                    const auto& validity = GetFieldDataRowValidData(data);
                    AssertInfo(
                        !field_meta.is_nullable() ||
                            validity.size() ==
                                static_cast<size_t>(pending->row_end -
                                                    pending_begin),
                        "nullable growing vector field {} validity has {} "
                        "rows, expected {}",
                        field_id.get(),
                        validity.size(),
                        pending->row_end - pending_begin);
                    FixedVector<bool> valid;
                    const auto physical_begin =
                        field_meta.is_nullable()
                            ? PhysicalRowsBefore(
                                  location.valid_prefix,
                                  source_begin,
                                  [&](int64_t i) {
                                      return validity[static_cast<size_t>(i)];
                                  })
                            : source_begin;
                    int64_t physical_count = 0;
                    const bool* valid_data = make_validity(
                        [&](int64_t i) {
                            return validity[static_cast<size_t>(i)];
                        },
                        source_begin,
                        source_count,
                        valid,
                        physical_count);
                    WithProtoVectorValues<EngineType>(
                        data,
                        physical_begin,
                        physical_count,
                        field_meta,
                        [&](const StorageType* values, int64_t dim) {
                            append_vector(row_begin,
                                          index::VectorBatch<StorageType>{
                                              static_cast<size_t>(source_count),
                                              values,
                                              dim,
                                              valid_data});
                        });
                    return;
                }
            }

            if (pending != nullptr) {
                auto location_it = pending->field_locations.find(field_id);
                if (location_it != pending->field_locations.end() &&
                    !location_it->second.loaded_fields.empty()) {
                    const auto& location = location_it->second;
                    const auto& loaded = location.loaded_fields;
                    const auto source_range_begin = row_begin - pending_begin;
                    auto part_it =
                        std::upper_bound(location.loaded_row_ends.begin(),
                                         location.loaded_row_ends.end(),
                                         source_range_begin);
                    auto part = static_cast<size_t>(std::distance(
                        location.loaded_row_ends.begin(), part_it));

                    auto loaded_is_valid = [&](int64_t source_offset) {
                        auto it =
                            std::upper_bound(location.loaded_row_ends.begin(),
                                             location.loaded_row_ends.end(),
                                             source_offset);
                        const auto index = static_cast<size_t>(std::distance(
                            location.loaded_row_ends.begin(), it));
                        AssertInfo(index < loaded.size(),
                                   "loaded growing vector field {} offset {} "
                                   "is out of range",
                                   field_id.get(),
                                   source_offset);
                        const auto begin =
                            index == 0 ? 0
                                       : location.loaded_row_ends[index - 1];
                        return loaded[index]->is_valid(source_offset - begin);
                    };

                    int64_t fed_end = row_begin;
                    for (; part < loaded.size() && fed_end < row_end; ++part) {
                        const auto& data = loaded[part];
                        const auto field_begin =
                            pending_begin +
                            (part == 0 ? 0
                                       : location.loaded_row_ends[part - 1]);
                        const auto field_end =
                            pending_begin + location.loaded_row_ends[part];
                        const auto part_begin =
                            std::max(row_begin, field_begin);
                        const auto part_end = std::min(row_end, field_end);
                        if (part_begin < part_end) {
                            const auto source_begin = part_begin - field_begin;
                            const auto source_count = part_end - part_begin;
                            FixedVector<bool> valid;
                            const auto physical_before_field =
                                part == 0
                                    ? 0
                                    : location.loaded_physical_ends[part - 1];
                            const auto physical_begin =
                                field_meta.is_nullable()
                                    ? PhysicalRowsBefore(
                                          location.valid_prefix,
                                          part_begin - pending_begin,
                                          loaded_is_valid) -
                                          physical_before_field
                                    : source_begin;
                            int64_t physical_count = 0;
                            const bool* valid_data = make_validity(
                                [&](int64_t i) { return data->is_valid(i); },
                                source_begin,
                                source_count,
                                valid,
                                physical_count);
                            WithLoadedVectorValues<EngineType>(
                                data,
                                physical_begin,
                                physical_count,
                                field_meta,
                                [&](const StorageType* values, int64_t dim) {
                                    append_vector(
                                        part_begin,
                                        index::VectorBatch<StorageType>{
                                            static_cast<size_t>(source_count),
                                            values,
                                            dim,
                                            valid_data});
                                });
                            fed_end = part_end;
                        }
                    }
                    AssertInfo(
                        fed_end == row_end,
                        "loaded growing vector field {} only covers row {} "
                        "of requested end {}",
                        field_id.get(),
                        fed_end,
                        row_end);
                    return;
                }
            }

            // Schema reopen and all-null synthesized fields have no external
            // input handle. Their bounded backfill reads the immutable raw
            // generation.
            auto* raw = insert_record_.get_data_base(field_id);
            const auto chunks = raw->acquire_chunks();
            FixedVector<bool> valid;
            const bool* valid_data = nullptr;
            if (field_meta.is_nullable()) {
                valid.resize(static_cast<size_t>(row_end - row_begin));
                auto field_valid = insert_record_.get_valid_data(field_id);
                AssertInfo(field_valid != nullptr,
                           "nullable growing vector field {} has no validity",
                           field_id.get());
                field_valid->bulk_is_valid_range(
                    row_begin, row_end - row_begin, valid.data());
                valid_data = valid.data();
            }
            const auto& mapping = raw->get_offset_mapping();
            const auto physical_begin = mapping.IsEnabled()
                                            ? mapping.ValidCountBelow(row_begin)
                                            : row_begin;
            const auto physical_end = mapping.IsEnabled()
                                          ? mapping.ValidCountBelow(row_end)
                                          : row_end;
            const auto physical_count = physical_end - physical_begin;

            const auto* typed =
                dynamic_cast<const ConcurrentVector<RawTrait>*>(raw);
            AssertInfo(typed != nullptr,
                       "growing vector raw column has an incompatible type");
            const auto elements = typed->elements_per_row();
            std::vector<StorageType> values(
                static_cast<size_t>(physical_count * elements));
            for (int64_t i = 0; i < physical_count; ++i) {
                const auto* row =
                    typed->get_physical_element(chunks, physical_begin + i);
                AssertInfo(row != nullptr,
                           "growing vector raw row {} is unavailable",
                           physical_begin + i);
                std::copy_n(row, elements, values.data() + i * elements);
            }
            int64_t dim =
                field_meta.get_data_type() == DataType::VECTOR_SPARSE_U32_F32
                    ? 0
                    : field_meta.get_dim();
            if constexpr (std::is_same_v<EngineType, sparse_u32_f32>) {
                for (const auto& row : values) {
                    dim = std::max(dim, static_cast<int64_t>(row.dim()));
                }
            }
            append_vector(row_begin,
                          index::VectorBatch<StorageType>{
                              static_cast<size_t>(row_end - row_begin),
                              values.data(),
                              dim,
                              valid_data});
        };

        switch (data_type) {
            case DataType::VECTOR_FLOAT:
                feed_typed.template operator()<float, FloatVector>();
                break;
            case DataType::VECTOR_FLOAT16:
                feed_typed.template operator()<float16, Float16Vector>();
                break;
            case DataType::VECTOR_BFLOAT16:
                feed_typed.template operator()<bfloat16, BFloat16Vector>();
                break;
            case DataType::VECTOR_SPARSE_U32_F32:
                feed_typed
                    .template operator()<sparse_u32_f32, SparseFloatVector>();
                break;
            default:
                ThrowInfo(UnexpectedError,
                          "unsupported connected growing vector type {}",
                          data_type);
        }
        return;
    }

    const auto configured_batch_rows = segcore_config_.get_chunk_rows();
    AssertInfo(configured_batch_rows > 0,
               "growing index feed batch size must be positive");
    const auto batch_rows = data_type == DataType::TEXT
                                ? std::min<int64_t>(configured_batch_rows,
                                                    kTextLobIndexBuildBatchSize)
                                : configured_batch_rows;

    auto append = [&](int64_t offset, const index::TextBatch& batch) {
        if (staged != nullptr) {
            GrowingIndexSet::AppendTo(*staged, field_id, offset, batch);
        } else {
            growing_indexes_.Append(field_id, offset, batch);
        }
    };

    if (field_meta.uses_element_text_domain()) {
        const auto feed = [&](const auto* column) {
            StructTextValues documents;
            FixedVector<bool> present;
            for (auto offset = row_begin; offset < row_end;
                 offset += batch_rows) {
                const auto rows =
                    std::min<int64_t>(batch_rows, row_end - offset);
                documents.Clear();
                if (field_meta.is_nullable()) {
                    present.resize(rows);
                    insert_record_.get_valid_data(field_id)
                        ->bulk_is_valid_range(offset, rows, present.data());
                }
                for (int64_t i = 0; i < rows; ++i) {
                    if (present.empty() || present[i]) {
                        documents.Append(column->view_element(offset + i));
                    }
                }
                append(offset,
                       index::TextBatch{static_cast<size_t>(rows),
                                        documents.values.data(),
                                        documents.Validity(),
                                        documents.values.size()});
            }
        };
        if (field_meta.is_native_list_array()) {
            feed(insert_record_.get_data<ArrayValue>(field_id));
        } else {
            feed(insert_record_.get_data<Array>(field_id));
        }
        return;
    }

    AssertInfo(IsStringDataType(data_type) || data_type == DataType::GEOMETRY,
               "field {} type {} has no connected growing feed",
               field_id.get(),
               data_type);
    const auto* values = dynamic_cast<const ConcurrentVector<std::string>*>(
        insert_record_.get_data_base(field_id));
    AssertInfo(values != nullptr,
               "growing field {} must use string storage",
               field_id.get());

    for (auto offset = row_begin; offset < row_end; offset += batch_rows) {
        const auto count = std::min<int64_t>(batch_rows, row_end - offset);
        FixedVector<bool> valid(static_cast<size_t>(count), true);
        const bool* valid_data = nullptr;
        if (field_meta.is_nullable()) {
            auto field_valid = insert_record_.get_valid_data(field_id);
            AssertInfo(field_valid != nullptr,
                       "nullable growing field {} has no validity storage",
                       field_id.get());
            field_valid->bulk_is_valid_range(offset, count, valid.data());
            valid_data = valid.data();
        }

        std::vector<std::string> owned;
        std::vector<std::string_view> views(static_cast<size_t>(count));
        if (data_type == DataType::TEXT) {
            std::vector<int64_t> offsets(static_cast<size_t>(count));
            for (int64_t i = 0; i < count; ++i) {
                offsets[static_cast<size_t>(i)] =
                    valid_data == nullptr || valid_data[i] ? offset + i
                                                           : INVALID_SEG_OFFSET;
            }
            owned.resize(static_cast<size_t>(count));
            bulk_subscript_text_impl(field_id,
                                     values,
                                     offsets.data(),
                                     count,
                                     [&](size_t i, std::string value) {
                                         owned[i] = std::move(value);
                                     });
            for (size_t i = 0; i < owned.size(); ++i) {
                views[i] = owned[i];
            }
        } else {
            for (int64_t i = 0; i < count; ++i) {
                views[static_cast<size_t>(i)] =
                    values->view_element(offset + i);
            }
        }

        append(offset,
               index::TextBatch{
                   static_cast<size_t>(count), views.data(), valid_data});
    }
}

ResourceUsage
SegmentGrowingImpl::EstimateSegmentResourceUsage() const {
    auto schema = get_schema_snapshot();
    return EstimateSegmentResourceUsage(*schema);
}

cachinglayer::ResourceUsage
SegmentGrowingImpl::EstimateSegmentResourceUsage(const Schema& schema) const {
    int64_t num_rows = get_row_count();
    if (num_rows == 0) {
        return cachinglayer::ResourceUsage{0, 0};
    }

    bool growing_mmap_enabled = storage::MmapManager::GetInstance()
                                    .GetMmapConfig()
                                    .GetEnableGrowingMmap();

    int64_t memory_bytes = 0;
    int64_t disk_bytes = 0;

    // 1. Timestamps: always in memory for now
    memory_bytes += num_rows * sizeof(Timestamp);
    // RowID is a system column kept for V3 manifest flush.
    memory_bytes += num_rows * sizeof(int64_t);

    // 2. pk2offset_ map: always in memory
    // Use actual allocated memory from the tracking allocator
    memory_bytes += insert_record_.pk2offset_->memory_size();

    // 3. Field data and interim index
    // For vector fields with interim index:
    //   - IVF_FLAT_CC: index stores raw data, so count index_size = raw_size * memExpansionRate (memory)
    //   - SCANN_DVR: index doesn't store raw data, so count raw_size (memory or mmap)
    // For other fields: count raw_size based on mmap setting
    bool interim_index_enabled =
        segcore_config_.get_enable_interim_segment_index();
    bool is_ivf_flat_cc =
        segcore_config_.get_dense_vector_intermin_index_type() ==
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;

    auto get_variable_field_bytes = [this, num_rows](FieldId field_id) {
        std::shared_lock lck(mutex_);
        const auto stats = GetVariableFieldStatsUnlocked(field_id);
        if (stats.rows <= num_rows) {
            return stats.total_bytes;
        }
        // Inserts can update the counters before their rows become visible.
        // Scale once, without rounding a mostly NULL field down to 0 B/row.
        return static_cast<int64_t>(static_cast<__int128>(stats.total_bytes) *
                                    num_rows / stats.rows);
    };

    for (const auto& [field_id, field_meta] : schema.get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }

        int64_t field_bytes = 0;
        auto data_type = field_meta.get_data_type();

        if (field_meta.is_vector()) {
            // Calculate raw vector size
            // Note: get_dim() cannot be called on sparse vectors, so handle that case separately
            if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
                field_bytes = get_variable_field_bytes(field_id);
            } else {
                int64_t dim = field_meta.get_dim();
                switch (data_type) {
                    case DataType::VECTOR_FLOAT:
                        field_bytes = num_rows * dim * sizeof(float);
                        break;
                    case DataType::VECTOR_FLOAT16:
                        field_bytes = num_rows * dim * sizeof(float16);
                        break;
                    case DataType::VECTOR_BFLOAT16:
                        field_bytes = num_rows * dim * sizeof(bfloat16);
                        break;
                    case DataType::VECTOR_BINARY:
                        field_bytes = num_rows * (dim / 8);
                        break;
                    case DataType::VECTOR_INT8:
                        field_bytes = num_rows * dim * sizeof(int8_t);
                        break;
                    default:
                        break;
                }
            }

            // Check if this field has interim index
            bool has_interim_index =
                interim_index_enabled && growing_indexes_.Has(field_id);

            if (has_interim_index) {
                if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
                    // sparse vector interim index does not support file mmap
                    // index memory + raw data memory ~ 2x raw data memory
                    memory_bytes += field_bytes * 2;
                } else {
                    // Dense vector interim index estimation based on index type
                    if (is_ivf_flat_cc) {
                        // IVF_FLAT_CC: index stores raw data
                        // Index memory = raw_size * memExpansionRate
                        memory_bytes += static_cast<int64_t>(
                            field_bytes *
                            segcore_config_
                                .get_interim_index_mem_expansion_rate());
                    } else {
                        // SCANN_DVR or no interim index
                        if (growing_mmap_enabled) {
                            disk_bytes += field_bytes;
                        } else {
                            memory_bytes += field_bytes;
                        }
                    }
                }
            } else {
                if (growing_mmap_enabled) {
                    disk_bytes += field_bytes;
                } else {
                    memory_bytes += field_bytes;
                }
            }
        } else {
            // Scalar fields
            switch (data_type) {
                case DataType::BOOL:
                    field_bytes = num_rows * sizeof(bool);
                    break;
                case DataType::INT8:
                    field_bytes = num_rows * sizeof(int8_t);
                    break;
                case DataType::INT16:
                    field_bytes = num_rows * sizeof(int16_t);
                    break;
                case DataType::INT32:
                    field_bytes = num_rows * sizeof(int32_t);
                    break;
                case DataType::INT64:
                case DataType::TIMESTAMPTZ:
                    field_bytes = num_rows * sizeof(int64_t);
                    break;
                case DataType::FLOAT:
                    field_bytes = num_rows * sizeof(float);
                    break;
                case DataType::DOUBLE:
                    field_bytes = num_rows * sizeof(double);
                    break;
                case DataType::VARCHAR:
                case DataType::TEXT:
                case DataType::GEOMETRY:
                case DataType::JSON:
                case DataType::ARRAY:
                    field_bytes = get_variable_field_bytes(field_id);
                    break;
                default:
                    break;
            }

            // Scalar fields: memory or disk based on mmap setting
            if (growing_mmap_enabled) {
                disk_bytes += field_bytes;
            } else {
                memory_bytes += field_bytes;
            }
        }
    }

    // 4. TEXT LOB spillover disk usage. Growing reader/writer generations are
    // not yet included here; accounting them must also include retired pinned
    // generations rather than reviving the old TextMatchIndex container.
    {
        std::shared_lock lock(text_lob_mutex_);
        for (const auto& [field_id, spillover] : text_lob_spillovers_) {
            if (spillover) {
                disk_bytes += static_cast<int64_t>(spillover->GetDiskUsage());
            }
        }
    }

    // 5. Deleted records overhead
    memory_bytes += deleted_record_.mem_size();

    // Apply safety margin
    constexpr double kResourceSafetyMargin = 1.2;
    memory_bytes = static_cast<int64_t>(memory_bytes * kResourceSafetyMargin);
    disk_bytes = static_cast<int64_t>(disk_bytes * kResourceSafetyMargin);

    return cachinglayer::ResourceUsage{memory_bytes, disk_bytes};
}

void
SegmentGrowingImpl::UpdateResourceTracking() {
    auto schema = get_schema_snapshot();
    UpdateResourceTracking(*schema);
}

void
SegmentGrowingImpl::UpdateResourceTracking(const Schema& schema) {
    auto new_resource = EstimateSegmentResourceUsage(schema);

    // Lock to ensure refund-then-charge is atomic
    std::lock_guard<std::mutex> lock(resource_tracking_mutex_);

    auto old_resource = tracked_resource_;

    if (old_resource.AnyGTZero()) {
        cachinglayer::Manager::GetInstance().RefundLoadedResource(
            old_resource, fmt::format("growing_segment_{}_refund", id_));
    }

    if (new_resource.AnyGTZero()) {
        cachinglayer::Manager::GetInstance().ChargeLoadedResource(
            new_resource, fmt::format("growing_segment_{}_charge", id_));
    }

    tracked_resource_ = new_resource;
}

// THREADING CONTRACT
//
// Plain schemas tolerate concurrent Insert calls: each batch writes only the
// logical range PreInsert reserved for it, so batches never overlap in storage.
//
// A schema holding a NULLABLE VECTOR field does not. Those fields store only
// non-null rows, and the physical offset of a batch is derived from how many
// valid rows exist right now (ConcurrentVectorImpl::set_data_raw reads
// offset_mapping_.GetValidCount()). Two batches racing there would claim the
// same physical range, and out-of-order batches would break the monotonic
// physical->logical order that GrowingOffsetMapping::ValidCountBelow binary
// searches. Segcore does not serialize this for the caller; it asserts on it in
// GrowingOffsetMapping::Append.
//
// The contract holds because the querynode pipeline drives each vchannel from a
// single goroutine (streamPipeline::work -> insertNode::Operate ->
// shardDelegator::ProcessInsert), delivering a growing segment's inserts one at
// a time in reserved logical order.
void
SegmentGrowingImpl::Insert(
    int64_t reserved_offset,
    int64_t num_rows,
    const int64_t* row_ids,
    const Timestamp* timestamps_raw,
    std::shared_ptr<InsertRecordProto> insert_record_proto) {
    AssertInfo(insert_record_proto->num_rows() == num_rows,
               "Entities_raw count not equal to insert size");
    // protect schema being changed during insert
    // schema change cannot happends during insertion,
    // otherwise, there might be some data not following new schema
    std::shared_lock lck(sch_mutex_);
    auto schema = get_schema_snapshot();

    // step 1: check insert data if valid
    std::unordered_map<FieldId, int64_t> field_id_to_offset;
    int64_t field_offset = 0;

    for (const auto& field : insert_record_proto->fields_data()) {
        auto field_id = FieldId(field.field_id());
        AssertInfo(!field_id_to_offset.count(field_id), "duplicate field data");
        field_id_to_offset.emplace(field_id, field_offset++);
        AssertInfo(insert_record_.is_data_exist(field_id),
                   "unexpected new field in growing segment {}, field id {}",
                   id_,
                   field.field_id());
    }

    // Only old proxy messages missing a child need sibling lengths. Normal
    // inserts calculate their representative lengths in the write loop below.
    std::unordered_set<std::string> structs_to_fill;
    for (auto field_id : schema->get_field_ids()) {
        if (field_id_to_offset.count(field_id) > 0 ||
            schema->is_function_output(field_id)) {
            continue;
        }
        if (auto name = GetStructNameForArrayField((*schema)[field_id])) {
            structs_to_fill.insert(*name);
        }
    }

    // Capture lengths from real input before synthetic children are attached.
    // The representative may itself be missing from an old proxy message.
    std::unordered_map<std::string, std::vector<int32_t>> struct_lengths;
    std::unordered_map<std::string, std::vector<uint8_t>> struct_validity;
    for (auto field_id : schema->get_field_ids()) {
        auto source = field_id_to_offset.find(field_id);
        if (source == field_id_to_offset.end()) {
            continue;
        }
        const auto& meta = (*schema)[field_id];
        auto name = GetStructNameForArrayField(meta);
        if (!name || structs_to_fill.count(*name) == 0 ||
            struct_lengths.count(*name) > 0) {
            continue;
        }
        const auto& source_data =
            insert_record_proto->fields_data(source->second);
        auto& lengths = struct_lengths[*name];
        lengths.resize(num_rows);
        ExtractArrayLengths(source_data, meta, num_rows, lengths.data());
        const auto& valid_data = GetFieldDataRowValidData(source_data);
        AssertInfo(!meta.is_nullable() || valid_data.size() == num_rows,
                   "struct provider {} has {} validity rows, expected {}",
                   field_id.get(),
                   valid_data.size(),
                   num_rows);
        auto& valid = struct_validity[*name];
        valid.resize(num_rows, 1);
        for (int64_t i = 0; i < num_rows && !valid_data.empty(); ++i) {
            valid[i] = valid_data.Get(i);
        }
    }

    // segment have latest schema while insert used old one
    // need to fill insert data with field_meta
    for (auto& [field_id, field_meta] : schema->get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }
        if (field_id_to_offset.count(field_id) > 0) {
            continue;
        }
        if (schema->is_function_output(field_id)) {
            LOG_INFO(
                "schema newer than insert data found for segment {}, skip "
                "bulk fill for function output field {}",
                id_,
                field_id.get());
            continue;
        }
        LOG_INFO(
            "schema newer than insert data found for segment {}, attach empty "
            "field data"
            "not exist field {}, data type {}",
            id_,
            field_id.get(),
            field_meta.get_data_type());
        std::unique_ptr<DataArray> data;
        auto name = GetStructNameForArrayField(field_meta);
        if (name && struct_lengths.count(*name) > 0) {
            const auto& lengths = struct_lengths.at(*name);
            const auto& valid = struct_validity.at(*name);
            data = CreateNullStructSubFieldDataArray(
                field_meta, lengths.data(), num_rows, [&](int64_t i) {
                    return valid[i] != 0;
                });
        } else {
            data = bulk_subscript_not_exist_field(field_meta, num_rows);
        }
        insert_record_proto->add_fields_data()->CopyFrom(*data);
        field_id_to_offset.emplace(field_id, field_offset++);
    }

    // Validate geometry row alignment before mutating any segment-owned
    // storage. Geometry scalars are dense at this boundary (nullable rows keep
    // an empty physical payload slot), and valid_data is one entry per logical
    // row. Treating a truncated internal message as NULL later in the index or
    // cache path would be too late: the raw column and validity vectors copy
    // num_rows entries first.
    for (const auto& [field_id, field_meta] : schema_->get_fields()) {
        if (field_id.get() < START_USER_FIELDID ||
            field_meta.get_data_type() != DataType::GEOMETRY) {
            continue;
        }
        auto data_it = field_id_to_offset.find(field_id);
        if (data_it == field_id_to_offset.end()) {
            AssertInfo(schema_->is_function_output(field_id),
                       "geometry field {} missing from insert",
                       field_id.get());
            continue;
        }
        ValidateGeometryInsertDataShape(
            insert_record_proto->fields_data(data_it->second),
            field_meta,
            num_rows);
    }

    if (num_rows > 0) {
        InitializeFunctionOutputIndexes(*schema, [&](FieldId id) {
            return field_id_to_offset.contains(id);
        });
    }

    // Retain the typed input before any growing owner can observe this range.
    // Once an interim reader owns raw data, the column may stay reclaimed and
    // retries must still replay the exact immutable payload.
    StageInsertVectorInput(reserved_offset,
                           reserved_offset + num_rows,
                           insert_record_proto,
                           field_id_to_offset);

    // step 2: sort timestamp
    // query node already guarantees that the timestamp is ordered, avoid field data copy in c++

    // step 3: fill into Segment.ConcurrentVector, no mmap_descriptor is used for timestamps
    insert_record_.timestamps_.set_data_raw(
        reserved_offset, timestamps_raw, num_rows);
    stats_.mem_size += num_rows * sizeof(Timestamp);

    AssertInfo(row_ids != nullptr, "row ids should not be null");
    insert_record_.row_ids_.set_data_raw(reserved_offset, row_ids, num_rows);
    stats_.mem_size += num_rows * sizeof(int64_t);

    for (auto& [field_id, field_meta] : schema->get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }
        if (field_id_to_offset.count(field_id) == 0) {
            AssertInfo(schema->is_function_output(field_id),
                       "field {} missing from insert without bulk fill",
                       field_id.get());
            continue;
        }
        auto data_offset = field_id_to_offset[field_id];
        const auto& field_data = insert_record_proto->fields_data(data_offset);
        auto column = insert_record_.get_column(field_id);
        AssertInfo(
            column != nullptr, "missing growing field {}", field_id.get());
        // A synchronized vector interim index that owns raw data consumes
        // later batches directly. Do not repopulate chunks reclaimed by
        // try_remove_chunks. Scalar indexes do not take over raw-data
        // ownership from ConcurrentVector.
        const bool index_owns_raw_data =
            IsVectorDataType(field_meta.get_data_type()) &&
            growing_indexes_.CanReleaseVectorColumn(field_id,
                                                    insert_record_.row_count());
        if (index_owns_raw_data ||
            field_meta.get_data_type() == DataType::TEXT) {
            if (const auto& valid = column->Validity()) {
                valid->set_data_raw(
                    reserved_offset, num_rows, &field_data, field_meta);
            }
            if (!index_owns_raw_data) {
                auto spillover = GetTextLobSpillover(field_id);
                AssertInfo(spillover != nullptr,
                           "TEXT field must have spillover");
                const auto& string_data = field_data.scalars().string_data();

                std::vector<std::string> ref_strings(num_rows);
                for (int64_t i = 0; i < num_rows; i++) {
                    const auto& text = string_data.data(i);
                    ref_strings[i] = spillover->WriteAndEncode(text);
                }

                column->Storage().set_data_raw(
                    reserved_offset, ref_strings.data(), num_rows);
            }
        } else {
            column->WriteRange(reserved_offset, num_rows, field_data);
        }

        std::shared_ptr<StructElementOffsetsGrowing> struct_element_offsets;
        {
            std::shared_lock lock(struct_element_offsets_map_mutex_);
            if (struct_representative_fields_.count(field_id) > 0) {
                auto offsets_it = struct_element_offsets_map_.find(field_id);
                if (offsets_it != struct_element_offsets_map_.end()) {
                    struct_element_offsets = offsets_it->second;
                }
            }
        }
        if (struct_element_offsets != nullptr) {
            const auto& field_data =
                insert_record_proto->fields_data(data_offset);

            std::vector<int32_t> array_lengths(num_rows);
            ExtractArrayLengths(
                field_data, field_meta, num_rows, array_lengths.data());

            struct_element_offsets->Insert(
                reserved_offset, array_lengths.data(), num_rows);
        }

        // update average row data size
        auto field_data_size = GetRawDataSizeOfDataArray(
            &insert_record_proto->fields_data(data_offset),
            field_meta,
            num_rows);
        if (IsVariableDataType(field_meta.get_data_type())) {
            SegmentInternalInterface::set_field_avg_size(
                field_meta, num_rows, field_data_size);
        }

        // Build geometry cache for GEOMETRY fields
        if (field_meta.get_data_type() == DataType::GEOMETRY &&
            segcore_config_.get_enable_geometry_cache()) {
            BuildGeometryCacheForInsert(
                field_id,
                &insert_record_proto->fields_data(data_offset),
                reserved_offset,
                num_rows);
        }

        stats_.mem_size += field_data_size;
        RecordFieldLogicalSize(
            field_id,
            reserved_offset,
            num_rows,
            MeasureInsertField(insert_record_proto->fields_data(data_offset),
                               field_meta,
                               num_rows));
    }

    // step 4: set pks to offset
    auto field_id = schema->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(field_id.get() != INVALID_FIELD_ID, "Primary key is -1");
    std::vector<PkType> pks(num_rows);
    ParsePksFromFieldData(pks,
                          *insert_record_proto->mutable_fields_data(
                              field_id_to_offset[field_id]));
    for (int i = 0; i < num_rows; ++i) {
        insert_record_.insert_pk(pks[i], reserved_offset + i);
    }

    // step 5: update the resource usage
    UpdateResourceTracking(*schema);

    // Raw rows become query-visible only after every connected growing owner
    // has accepted the same contiguous prefix.
    CompleteGrowingRawRange(reserved_offset,
                            reserved_offset + num_rows,
                            /*require_index_flush=*/false);
}

void
SegmentGrowingImpl::LoadFieldData(const LoadFieldDataInfo& infos,
                                  milvus::OpContext* op_ctx) {
    milvus::OpContext fallback_ctx;
    op_ctx = op_ctx ? op_ctx : &fallback_ctx;
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadFieldData()");
    switch (infos.storage_version) {
        case STORAGE_V2:
            load_column_group_data_internal(infos, op_ctx);
            break;
        default:
            load_field_data_internal(infos, op_ctx);
            break;
    }
}

void
SegmentGrowingImpl::load_field_data_internal(const LoadFieldDataInfo& infos,
                                             milvus::OpContext* op_ctx) {
    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_field_data_internal()");
    AssertInfo(infos.field_infos.find(TimestampFieldID.get()) !=
                   infos.field_infos.end(),
               "timestamps field data should be included");
    AssertInfo(
        infos.field_infos.find(RowFieldID.get()) != infos.field_infos.end(),
        "rowID field data should be included");
    auto schema = get_schema_snapshot();
    auto primary_field_id =
        schema->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(primary_field_id.get() != INVALID_FIELD_ID, "Primary key is -1");
    AssertInfo(infos.field_infos.find(primary_field_id.get()) !=
                   infos.field_infos.end(),
               "primary field data should be included");

    size_t num_rows = storage::GetNumRowsForLoadInfo(infos);
    if (num_rows > 0) {
        InitializeFunctionOutputIndexes(*schema, [&](FieldId id) {
            return infos.field_infos.contains(id.get());
        });
    }
    auto reserved_offset = PreInsert(num_rows);
    auto pool = ThreadPools::GetMiddleLoadExecutor(op_ctx, infos.load_priority);
    const auto cancel_token =
        op_ctx ? op_ctx->cancellation_token : folly::CancellationToken{};
    for (auto& [id, info] : infos.field_infos) {
        auto field_id = FieldId(id);
        CheckCancellation(op_ctx,
                          id_,
                          field_id.get(),
                          "SegmentGrowingImpl::load_field_data_internal()");

        // Skip fields that have been dropped from schema (except system fields)
        if (!SystemProperty::Instance().IsSystem(field_id) &&
            !schema->has_field(field_id)) {
            LOG_INFO("growing segment skips dropped field {} during load",
                     field_id.get());
            continue;
        }

        if (!SystemProperty::Instance().IsSystem(field_id)) {
            const auto& field_meta = (*schema)[field_id];
            if (field_meta.is_native_list_array() &&
                infos.storage_version < STORAGE_V2) {
                ThrowInfo(ErrorCode::Unsupported,
                          "native-list ARRAY field {} is supported only by "
                          "Storage "
                          "V2/V3",
                          field_id.get());
            }
        }

        auto insert_files = info.insert_files;
        storage::SortByPath(insert_files);

        auto channel = std::make_shared<FieldDataChannel>();
        int total = 0;
        for (int num : info.entries_nums) {
            total += num;
        }
        if (total != info.row_count) {
            AssertInfo(total <= info.row_count,
                       "binlog number should less than or equal row_count");
            const auto& field_meta = (*schema)[field_id];
            AssertInfo(field_meta.is_nullable(),
                       "nullable must be true when lack rows");
            auto lack_num = info.row_count - total;
            std::optional<proto::schema::TypeSchema> array_type;
            if (infos.storage_version >= STORAGE_V2 &&
                field_meta.get_data_type() == DataType::ARRAY &&
                field_meta.is_native_list_array()) {
                array_type = field_meta.get_array_type_schema();
            }
            auto field_data = storage::CreateFieldDataFromDefaultValue(
                field_meta.get_data_type(),
                true,
                lack_num,
                field_meta.default_value(),
                std::move(array_type));
            channel->push(field_data);
        }

        LOG_INFO("segment {} loads field {} with num_rows {}",
                 this->get_segment_id(),
                 field_id.get(),
                 num_rows);
        std::optional<proto::schema::TypeSchema> array_type;
        if (!SystemProperty::Instance().IsSystem(field_id)) {
            const auto& field_meta = (*schema)[field_id];
            if (infos.storage_version >= STORAGE_V2 &&
                field_meta.get_data_type() == DataType::ARRAY &&
                field_meta.is_native_list_array()) {
                array_type = field_meta.get_array_type_schema();
            }
        }
        auto load_future = folly::via(pool.get(),
                                      std::bind(LoadFieldDatasFromRemote,
                                                insert_files,
                                                channel,
                                                infos.load_priority,
                                                std::move(array_type),
                                                cancel_token))
                               .semi();
        auto drain_load =
            folly::makeGuard([&]() { storage::DrainFuture(load_future); });

        LOG_INFO("segment {} submits load field {} task to thread pool",
                 this->get_segment_id(),
                 field_id.get());
        auto field_data = storage::CollectFieldDataChannel(channel);
        CheckCancellation(op_ctx,
                          id_,
                          field_id.get(),
                          "SegmentGrowingImpl::load_field_data_internal()");
        load_field_data_common(
            field_id, reserved_offset, field_data, primary_field_id, num_rows);
        // Build geometry cache for GEOMETRY fields, matching both storage-v2
        // load paths. Without this the rows loaded here are acked below
        // (readable) but have no cache entry, so once a later insert populates
        // the cache at its own absolute offsets, every query against these
        // historical rows reads an unfilled slot and silently reports no
        // match.
        //
        // has_field() gates the schema lookup: this loop intentionally lets
        // the system fields (RowID, Timestamp) through its dropped-field
        // guard above, and they are absent from the schema's fields, so an
        // unguarded operator[] asserts on every load. load_field_data_common
        // applies the same guard for the same reason. Read the snapshot taken
        // above, as the rest of this function does, rather than schema_.
        if (schema->has_field(field_id) &&
            schema->operator[](field_id).get_data_type() ==
                DataType::GEOMETRY &&
            segcore_config_.get_enable_geometry_cache()) {
            BuildGeometryCacheForLoad(field_id, field_data, reserved_offset);
        }
    }

    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_field_data_internal()");
    FillAbsentFieldsThrough(reserved_offset + num_rows);
    CompleteGrowingRawRange(reserved_offset,
                            reserved_offset + num_rows,
                            /*require_index_flush=*/true);
}

void
SegmentGrowingImpl::RecordFieldLogicalSize(
    FieldId field_id,
    int64_t begin,
    int64_t rows,
    std::optional<CFieldLogicalSize> size) {
    if (rows == 0) {
        return;
    }
    std::lock_guard lock(field_usage_mutex_);
    auto& usage = field_usage_[field_id];
    if (!usage.published.size || begin < usage.published.end) {
        return;
    }
    usage.pending.try_emplace(begin,
                              FieldLogicalUsage::Range{begin + rows, size});
    if (const auto visible_end = get_row_count(); begin < visible_end) {
        usage.PublishThrough(visible_end);
    }
}

void
SegmentGrowingImpl::FieldLogicalUsage::PublishThrough(int64_t visible_end) {
    auto* previous = &published;
    for (auto it = pending.begin();
         it != pending.end() && it->second.end <= visible_end;) {
        auto& [begin, range] = *it;
        if (range.end <= previous->end) {
            it = pending.erase(it);
            continue;
        }
        if (!range.size || (begin == previous->end &&
                            !TryAddLogicalSize(*previous->size, *range.size))) {
            published.size.reset();
            pending.clear();
            return;
        }
        if (begin == previous->end) {
            previous->end = range.end;
            it = pending.erase(it);
        } else {
            previous = &range;
            ++it;
        }
    }
}

int64_t
SegmentGrowingImpl::FieldLogicalUsage::RecordedEnd() const {
    auto recorded_end = published.end;
    for (const auto& [begin, range] : pending) {
        if (begin != recorded_end) {
            break;
        }
        recorded_end = range.end;
    }
    return recorded_end;
}

int64_t
SegmentGrowingImpl::GetFieldLogicalSizes(const int64_t* fields,
                                         int64_t field_count,
                                         CFieldLogicalSize* sizes) const {
    std::lock_guard lock(field_usage_mutex_);
    const auto visible_rows = get_row_count();
    for (int64_t index = 0; index < field_count; ++index) {
        if (visible_rows == 0) {
            sizes[index] = {};
            continue;
        }
        const auto it = field_usage_.find(FieldId(fields[index]));
        if (it == field_usage_.end() || !it->second.published.size ||
            it->second.published.end != visible_rows) {
            return index;
        }
        sizes[index] = *it->second.published.size;
    }
    return field_count;
}

void
SegmentGrowingImpl::load_field_data_common(
    FieldId field_id,
    size_t reserved_offset,
    const std::vector<FieldDataPtr>& field_data,
    FieldId primary_field_id,
    size_t num_rows,
    FieldDataSource source) {
    if (field_id == TimestampFieldID) {
        // step 2: sort timestamp
        // query node already guarantees that the timestamp is ordered, avoid field data copy in c++

        // step 3: fill into Segment.ConcurrentVector
        insert_record_.timestamps_.set_data_raw(reserved_offset, field_data);
        return;
    }

    if (field_id == RowFieldID) {
        insert_record_.row_ids_.set_data_raw(reserved_offset, field_data);
        stats_.mem_size += storage::GetByteSizeOfFieldDatas(field_data);
        return;
    }

    // Skip if field has been dropped from schema
    auto schema = get_schema_snapshot();
    if (!schema->has_field(field_id)) {
        LOG_INFO(
            "growing segment skips dropped field {} in load_field_data_common",
            field_id.get());
        return;
    }

    const auto& field_meta = (*schema)[field_id];

    if (IsVectorDataType(field_meta.get_data_type())) {
        StageLoadedVectorInput(field_id,
                               static_cast<int64_t>(reserved_offset),
                               static_cast<int64_t>(reserved_offset + num_rows),
                               field_data);
    }

    if (insert_record_.is_valid_data_exist(field_id)) {
        insert_record_.get_valid_data(field_id)->set_data_raw(reserved_offset,
                                                              field_data);
    }
    // Keep the load path aligned with Insert: once a vector interim index owns
    // raw data, append the loaded batch to the index without rebuilding raw
    // chunks. Scalar indexes do not take over raw-data ownership.
    const bool index_owns_raw_data =
        IsVectorDataType(field_meta.get_data_type()) &&
        growing_indexes_.CanReleaseVectorColumn(field_id,
                                                insert_record_.row_count());
    if (!index_owns_raw_data && field_meta.get_data_type() == DataType::TEXT &&
        source == FieldDataSource::Binlog) {
        auto* spillover = GetTextLobSpillover(field_id);
        AssertInfo(spillover != nullptr,
                   "TEXT field {} has no local spillover",
                   field_id.get());
        auto* text_column = dynamic_cast<ConcurrentVector<std::string>*>(
            insert_record_.get_data_base(field_id));
        AssertInfo(text_column != nullptr,
                   "TEXT field {} must use string storage",
                   field_id.get());

        auto output_offset = static_cast<int64_t>(reserved_offset);
        const auto batch_rows = std::min<int64_t>(
            segcore_config_.get_chunk_rows(), kTextLobIndexBuildBatchSize);
        AssertInfo(batch_rows > 0,
                   "TEXT load encoding batch size must be positive");
        for (const auto& data : field_data) {
            const auto rows = data->get_num_rows();
            const auto* strings = static_cast<const std::string*>(data->Data());
            for (int64_t batch_start = 0; batch_start < rows;
                 batch_start += batch_rows) {
                const auto count =
                    std::min<int64_t>(batch_rows, rows - batch_start);
                std::vector<std::string> refs;
                refs.reserve(static_cast<size_t>(count));
                for (int64_t i = 0; i < count; ++i) {
                    const auto row = batch_start + i;
                    if (field_meta.is_nullable() && !data->is_valid(row)) {
                        refs.push_back(spillover->WriteAndEncode("", 0));
                    } else {
                        const auto& value = strings[row];
                        refs.push_back(spillover->WriteAndEncode(value.data(),
                                                                 value.size()));
                    }
                }
                text_column->set_data_raw(
                    output_offset + batch_start, refs.data(), count);
            }
            output_offset += rows;
        }
        AssertInfo(
            output_offset == static_cast<int64_t>(reserved_offset + num_rows),
            "TEXT field {} load contains {} rows, expected {}",
            field_id.get(),
            output_offset - static_cast<int64_t>(reserved_offset),
            num_rows);
    } else if (!index_owns_raw_data) {
        insert_record_.get_data_base(field_id)->set_data_raw(reserved_offset,
                                                             field_data);
    }
    if (field_meta.get_data_type() == DataType::TEXT &&
        source == FieldDataSource::Manifest) {
        // Publish the physical representation boundary only after the V3 refs
        // are in the column. Feed/query reads take one snapshot of this value
        // per batch and never confuse legacy raw text with an encoded ref.
        std::unique_lock lock(text_lob_mutex_);
        text_loaded_row_counts_[field_id] = reserved_offset + num_rows;
    }
    if (field_id == primary_field_id) {
        insert_record_.insert_pks(reserved_offset, field_data);
    }

    // update average row data size
    if (IsVariableDataType(field_meta.get_data_type())) {
        SegmentInternalInterface::set_field_avg_size(
            field_meta, num_rows, storage::GetByteSizeOfFieldDatas(field_data));
    }

    std::shared_ptr<StructElementOffsetsGrowing> struct_element_offsets;
    {
        std::shared_lock lock(struct_element_offsets_map_mutex_);
        if (struct_representative_fields_.count(field_id) > 0) {
            auto offsets_it = struct_element_offsets_map_.find(field_id);
            if (offsets_it != struct_element_offsets_map_.end()) {
                struct_element_offsets = offsets_it->second;
            }
        }
    }
    if (struct_element_offsets != nullptr) {
        std::vector<int32_t> array_lengths(num_rows);
        ExtractArrayLengthsFromFieldData(
            field_data, field_meta, array_lengths.data());

        struct_element_offsets->Insert(
            reserved_offset, array_lengths.data(), num_rows);

        LOG_INFO(
            "Updated StructElementOffsetsGrowing for field {} with {} rows",
            field_id.get(),
            num_rows);
    }

    stats_.mem_size += storage::GetByteSizeOfFieldDatas(field_data);
    if (source == FieldDataSource::Binlog) {
        RecordFieldLogicalSize(
            field_id,
            reserved_offset,
            num_rows,
            MeasureLoadedField(field_data, field_meta, num_rows));
    }

    LOG_INFO("segment {} loads field {} done",
             this->get_segment_id(),
             field_id.get());
}

void
SegmentGrowingImpl::load_column_group_data_internal(
    const LoadFieldDataInfo& infos, milvus::OpContext* op_ctx) {
    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_column_group_data_internal()");
    auto schema = get_schema_snapshot();
    AssertInfo(!LoadInfoHasTextField(infos, *schema),
               "TEXT growing segment cannot be loaded from StorageV2 column "
               "groups; StorageV3 manifest is required");

    auto primary_field_id =
        schema->get_primary_field_id().value_or(FieldId(-1));

    size_t num_rows = storage::GetNumRowsForLoadInfo(infos);
    auto reserved_offset = PreInsert(num_rows);
    auto parallel_degree =
        static_cast<uint64_t>(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);
    std::unordered_set<FieldId> loaded_function_outputs;
    folly::Executor::KeepAlive<> pool;
    const auto& fields = schema->get_fields();
    for (auto& [id, info] : infos.field_infos) {
        auto column_group_id = FieldId(id);
        CheckCancellation(
            op_ctx,
            id_,
            column_group_id.get(),
            "SegmentGrowingImpl::load_column_group_data_internal()");
        const auto& insert_files = info.insert_files;
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        LOG_INFO(
            "[StorageV2] segment {} loads column group {} with num_rows {}",
            this->get_segment_id(),
            column_group_id.get(),
            num_rows);

        auto prepared_files = PrepareGrowingParquetFiles(insert_files,
                                                         fs,
                                                         infos.load_priority,
                                                         op_ctx,
                                                         id_,
                                                         column_group_id.get());
        std::unordered_map<FieldId, std::vector<FieldDataPtr>> field_data_map;
        static const std::string operation =
            "SegmentGrowingImpl::load_column_group_data_internal()";
        std::mutex scratch_mutex;
        auto convert = [&](const arrow::Table& table,
                           const folly::CancellationToken& token,
                           auto&& append) {
            size_t batch_num_rows = table.num_rows();
            for (int i = 0; i < table.schema()->num_fields(); ++i) {
                storage::ThrowIfCancelled(token, operation);
                AssertInfo(
                    table.schema()->field(i)->metadata()->Contains(
                        milvus_storage::ARROW_FIELD_ID_KEY),
                    "[StorageV2] field id not found in metadata for field "
                    "{}",
                    table.schema()->field(i)->name());
                auto field_id =
                    std::stoll(table.schema()
                                   ->field(i)
                                   ->metadata()
                                   ->Get(milvus_storage::ARROW_FIELD_ID_KEY)
                                   ->data());

                const auto it = fields.find(FieldId(field_id));
                if (it == fields.end()) {
                    LOG_INFO(
                        "growing segment skips dropped field {} in column "
                        "group",
                        field_id);
                    continue;
                }

                const auto& field = it->second;
                auto data_type = field.get_data_type();
                auto field_data = storage::CreateFieldData(
                    data_type,
                    field.get_element_type(),
                    field.is_nullable(),
                    IsVectorDataType(data_type) &&
                            !IsSparseFloatVectorDataType(data_type)
                        ? field.get_dim()
                        : 1,
                    batch_num_rows,
                    field.is_native_list_array() && data_type == DataType::ARRAY
                        ? std::make_optional(field.get_array_type_schema())
                        : std::nullopt);
                // Bound temporary decoded buffers to one column per group.
                if (IsArrayDataType(data_type) ||
                    IsSparseFloatVectorDataType(data_type) ||
                    data_type == DataType::BOOL) {
                    std::lock_guard lock(scratch_mutex);
                    storage::ThrowIfCancelled(token, operation);
                    field_data->FillFieldData(table.column(i));
                } else {
                    field_data->FillFieldData(table.column(i));
                }
                append(it->first, std::move(field_data));
            }
        };

        auto append = [&](FieldId id, FieldDataPtr data) {
            field_data_map[id].push_back(std::move(data));
        };

        // Keep only out-of-order results. Never wait for an earlier file under admission.
        using Columns = std::vector<std::pair<FieldId, FieldDataPtr>>;
        std::mutex merge_mutex;
        size_t next = 0;
        std::unordered_map<size_t, Columns> pending;
        auto consume = [&](size_t index,
                           const arrow::Table& table,
                           const folly::CancellationToken& token) {
            Columns columns;
            columns.reserve(table.num_columns());
            convert(table, token, [&](FieldId id, FieldDataPtr data) {
                columns.emplace_back(id, std::move(data));
            });

            std::lock_guard lock(merge_mutex);
            storage::ThrowIfCancelled(token, operation);
            if (index != next) {
                pending.emplace(index, std::move(columns));
                return;
            }
            for (;;) {
                for (auto& [id, data] : columns) {
                    append(id, std::move(data));
                }
                auto it = pending.find(++next);
                if (it == pending.end()) {
                    break;
                }
                columns = std::move(it->second);
                pending.erase(it);
            }
        };
        if (!TryReadGrowingRowGroups(insert_files,
                                     prepared_files,
                                     infos.load_priority,
                                     op_ctx,
                                     consume)) {
            if (!pool) {
                pool = ThreadPools::GetMiddleLoadExecutor(op_ctx,
                                                          infos.load_priority);
            }

            auto column_group_info = FieldDataInfo(
                column_group_id.get(), num_rows, "", false, infos.shard);
            column_group_info.arrow_reader_channel->set_capacity(
                parallel_degree);

            std::vector<std::vector<int64_t>> row_group_lists;
            row_group_lists.reserve(prepared_files.size());
            for (const auto& prepared : prepared_files) {
                auto& groups = row_group_lists.emplace_back(
                    prepared->row_group_metadata().size());
                std::iota(groups.begin(), groups.end(), 0);
            }

            // create parallel degree split strategy
            auto strategy =
                std::make_unique<ParallelDegreeSplitStrategy>(parallel_degree);

            auto load_future = folly::via(pool.get(), [&]() {
                                   return LoadWithStrategy(
                                       insert_files,
                                       column_group_info.arrow_reader_channel,
                                       DEFAULT_FIELD_MAX_MEMORY_LIMIT,
                                       std::move(strategy),
                                       row_group_lists,
                                       fs,
                                       nullptr,
                                       infos.load_priority,
                                       prepared_files,
                                       op_ctx);
                               }).semi();

            LOG_INFO(
                "[StorageV2] segment {} submits load column group {} task to "
                "thread pool",
                this->get_segment_id(),
                column_group_id.get());

            // The load task captures this frame by reference and may be blocked
            // pushing into the bounded channel. If the consumer loop below
            // throws, unblock the task and wait for it before unwinding
            // (see #46958).
            bool channel_exhausted = false;
            auto drain_on_unwind = folly::makeGuard([&]() {
                if (!channel_exhausted) {
                    try {
                        std::shared_ptr<milvus::ArrowDataWrapper> discard;
                        while (column_group_info.arrow_reader_channel->pop(
                            discard)) {
                        }
                    } catch (...) {
                    }
                }
                storage::DrainFuture(load_future);
            });

            std::shared_ptr<milvus::ArrowDataWrapper> r;

            const auto token = op_ctx ? op_ctx->cancellation_token
                                      : folly::CancellationToken{};
            while (column_group_info.arrow_reader_channel->pop(r)) {
                CheckCancellation(
                    op_ctx, id_, column_group_id.get(), operation);
                for (const auto& table_info : r->arrow_tables) {
                    convert(*table_info.table, token, append);
                }
            }
            // The loop consumed the close marker, even if the producer failed.
            channel_exhausted = true;
            // access underlying feature to get exception if any
            std::move(load_future).get();
            drain_on_unwind.dismiss();
        }

        for (auto& [field_id, field_data] : field_data_map) {
            CheckCancellation(
                op_ctx,
                id_,
                field_id.get(),
                "SegmentGrowingImpl::load_column_group_data_internal()");
            if (schema->is_function_output(field_id)) {
                AssertLoadedFieldRows(std::span(&field_data_map, 1),
                                      field_id,
                                      num_rows,
                                      "function output");
                loaded_function_outputs.insert(field_id);
            }
            load_field_data_common(field_id,
                                   reserved_offset,
                                   field_data,
                                   primary_field_id,
                                   num_rows);
            // Build geometry cache for GEOMETRY fields
            if (schema->operator[](field_id).get_data_type() ==
                    DataType::GEOMETRY &&
                segcore_config_.get_enable_geometry_cache()) {
                BuildGeometryCacheForLoad(
                    field_id, field_data, reserved_offset);
            }
        }
    }

    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_column_group_data_internal()");
    if (num_rows > 0) {
        // Packed groups expose their field IDs in the decoded Arrow schema.
        // Owners added here consume the complete raw columns on first publish.
        InitializeFunctionOutputIndexes(*schema, [&](FieldId id) {
            return loaded_function_outputs.contains(id);
        });
    }
    FillAbsentFieldsThrough(reserved_offset + num_rows);
    CompleteGrowingRawRange(reserved_offset,
                            reserved_offset + num_rows,
                            /*require_index_flush=*/true);
}

SegcoreError
SegmentGrowingImpl::Delete(int64_t size,
                           const IdArray* ids,
                           const Timestamp* timestamps_raw) {
    auto schema = get_schema_snapshot();
    auto field_id = schema->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(field_id.get() != -1, "Primary key is -1");
    auto& field_meta = schema->operator[](field_id);
    std::vector<PkType> pks(size);
    ParsePksFromIDs(pks, field_meta.get_data_type(), *ids);

    // filter out the deletions that the primary key not exists
    std::vector<std::tuple<Timestamp, PkType>> ordering(size);
    for (int i = 0; i < size; i++) {
        ordering[i] = std::make_tuple(timestamps_raw[i], pks[i]);
    }
    auto end =
        std::remove_if(ordering.begin(),
                       ordering.end(),
                       [&](const std::tuple<Timestamp, PkType>& record) {
                           return !insert_record_.contain(std::get<1>(record));
                       });
    size = end - ordering.begin();
    ordering.resize(size);
    if (size == 0) {
        return SegcoreError::success();
    }

    // step 1: sort timestamp
    std::sort(ordering.begin(), ordering.end());
    std::vector<PkType> sort_pks(size);
    std::vector<Timestamp> sort_timestamps(size);

    for (int i = 0; i < size; i++) {
        auto [t, pk] = ordering[i];
        sort_timestamps[i] = t;
        sort_pks[i] = pk;
    }

    // step 2: fill delete record
    deleted_record_.StreamPush(std::move(sort_pks), sort_timestamps.data());

    // step 3: update resource tracking
    UpdateResourceTracking();

    return SegcoreError::success();
}

void
SegmentGrowingImpl::LoadDeletedRecord(const LoadDeletedRecordInfo& info) {
    AssertInfo(info.row_count > 0, "The row count of deleted record is 0");
    AssertInfo(info.primary_keys, "Deleted primary keys is null");
    AssertInfo(info.timestamps, "Deleted timestamps is null");
    // step 1: get pks and timestamps
    auto schema = get_schema_snapshot();
    auto field_id =
        schema->get_primary_field_id().value_or(FieldId(INVALID_FIELD_ID));
    AssertInfo(field_id.get() != INVALID_FIELD_ID,
               "Primary key has invalid field id");
    auto& field_meta = schema->operator[](field_id);
    int64_t size = info.row_count;
    std::vector<PkType> pks(size);
    ParsePksFromIDs(pks, field_meta.get_data_type(), *info.primary_keys);
    auto timestamps = reinterpret_cast<const Timestamp*>(info.timestamps);

    // step 2: push delete info to delete_record
    deleted_record_.LoadPush(std::move(pks), timestamps);
}

cachinglayer::PinWrapper<SpanBase>
SegmentGrowingImpl::chunk_data_impl(milvus::OpContext* op_ctx,
                                    FieldId field_id,
                                    int64_t chunk_id) const {
    auto schema = get_schema_snapshot();
    const auto& field_meta = (*schema)[field_id];
    if (field_meta.is_native_list_array()) {
        if (field_meta.has_nullable_array_element()) {
            ThrowInfo(ErrorCode::NotImplemented,
                      "expressions on element-nullable array field {} are "
                      "not supported yet",
                      field_meta.get_name().get());
        }
        ThrowInfo(ErrorCode::Unsupported,
                  "Span API does not support native-list ARRAY field {}",
                  field_id.get());
    }
    return cachinglayer::PinWrapper<SpanBase>(
        get_insert_record().get_span_base(field_id, chunk_id));
}

void
SegmentGrowingImpl::ApplyFieldValidData(milvus::OpContext* op_ctx,
                                        FieldId field_id,
                                        int64_t chunk_id,
                                        int64_t offset,
                                        int64_t size,
                                        TargetBitmapView valid_result) const {
    (void)op_ctx;
    if (size == 0) {
        return;
    }
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    if (!field_meta.is_nullable()) {
        return;
    }

    auto valid_vec_ptr = insert_record_.get_valid_data(field_id);
    auto data = insert_record_.get_data_base(field_id);
    auto row_offset = data->get_size_per_chunk() * chunk_id + offset;
    auto valid_data = valid_vec_ptr->get_chunk_data(row_offset);
    for (int64_t i = 0; i < size; ++i) {
        if (!valid_data[i]) {
            valid_result[i] = false;
        }
    }
}

void
SegmentGrowingImpl::ApplyFieldValidDataByRange(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t logical_offset,
    int64_t count,
    TargetBitmapView valid_result,
    const SegmentReadSnapshot*) const {
    (void)op_ctx;
    if (count == 0) {
        return;
    }
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    if (!field_meta.is_nullable()) {
        return;
    }

    auto valid_vec_ptr = insert_record_.get_valid_data(field_id);
    std::unique_ptr<bool[]> valid_data(new bool[count]);
    valid_vec_ptr->bulk_is_valid_range(logical_offset, count, valid_data.get());
    for (int64_t i = 0; i < count; ++i) {
        if (!valid_data[i]) {
            valid_result[i] = false;
        }
    }
}

void
SegmentGrowingImpl::ApplyFieldValidDataByOffsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* offsets,
    int64_t count,
    TargetBitmapView valid_result,
    const SegmentReadSnapshot*) const {
    (void)op_ctx;
    if (count == 0) {
        return;
    }
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    if (!field_meta.is_nullable()) {
        return;
    }

    auto valid_vec_ptr = insert_record_.get_valid_data(field_id);
    std::unique_ptr<bool[]> valid_data(new bool[count]);
    valid_vec_ptr->bulk_is_valid(offsets, count, valid_data.get());
    for (int64_t i = 0; i < count; ++i) {
        if (!valid_data[i]) {
            valid_result[i] = false;
        }
    }
}

cachinglayer::PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
SegmentGrowingImpl::chunk_string_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    ThrowInfo(ErrorCode::NotImplemented,
              "chunk string view impl not implement for growing segment");
}

cachinglayer::PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>
SegmentGrowingImpl::chunk_array_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    ThrowInfo(ErrorCode::NotImplemented,
              "chunk array view impl not implement for growing segment");
}

cachinglayer::PinWrapper<std::pair<std::vector<ArrayValueView>, ValidityView>>
SegmentGrowingImpl::chunk_array_value_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    (void)op_ctx;

    auto schema = get_schema_snapshot();
    const auto& field_meta = (*schema)[field_id];
    AssertInfo(field_meta.is_native_list_array(),
               "chunk_array_value_view_impl only supports recursive ARRAY "
               "fields");

    const auto* array_data = insert_record_.get_data<ArrayValue>(field_id);
    const auto size_per_chunk = array_data->get_size_per_chunk();
    const auto active_count = insert_record_.row_count();
    AssertInfo(chunk_id >= 0,
               "Retrieve array value views with invalid chunk id:{}",
               chunk_id);

    int64_t start_offset = 0;
    int64_t len = size_per_chunk;
    if (offset_len.has_value()) {
        start_offset = offset_len->first;
        len = offset_len->second;
        AssertInfo(start_offset >= 0 && start_offset < size_per_chunk,
                   "Retrieve array value views with out-of-bound offset:{}, "
                   "len:{}, wrong",
                   start_offset,
                   len);
        AssertInfo(len > 0 && len <= size_per_chunk,
                   "Retrieve array value views with out-of-bound offset:{}, "
                   "len:{}, wrong",
                   start_offset,
                   len);
        AssertInfo(start_offset + len <= size_per_chunk,
                   "Retrieve array value views with out-of-bound offset:{}, "
                   "len:{}, wrong",
                   start_offset,
                   len);
    }

    const auto logical_start = chunk_id * size_per_chunk + start_offset;
    AssertInfo(logical_start >= 0 && logical_start < active_count,
               "Retrieve array value views with out-of-bound chunk:{}, "
               "offset:{}, len:{}",
               chunk_id,
               start_offset,
               len);
    if (offset_len.has_value()) {
        AssertInfo(logical_start + len <= active_count,
                   "Retrieve array value views with out-of-bound chunk:{}, "
                   "offset:{}, len:{}",
                   chunk_id,
                   start_offset,
                   len);
    } else {
        len = std::min(len, active_count - logical_start);
    }

    std::vector<ArrayValueView> views;
    views.reserve(len);
    if (field_meta.is_nullable()) {
        auto valid_data = insert_record_.get_valid_data(field_id);
        const auto* row_valid = valid_data->get_chunk_data(logical_start);
        for (int64_t i = 0; i < len; ++i) {
            views.push_back(array_data->view_element(logical_start + i));
        }
        std::pair<std::vector<ArrayValueView>, ValidityView> content{
            std::move(views), ValidityView::FromExpanded(row_valid)};
        return cachinglayer::PinWrapper<
            std::pair<std::vector<ArrayValueView>, ValidityView>>(
            std::move(valid_data), std::move(content));
    }

    for (int64_t i = 0; i < len; ++i) {
        views.push_back(array_data->view_element(logical_start + i));
    }
    std::pair<std::vector<ArrayValueView>, ValidityView> content{
        std::move(views), ValidityView{}};
    return cachinglayer::PinWrapper<
        std::pair<std::vector<ArrayValueView>, ValidityView>>(
        std::move(content));
}

cachinglayer::PinWrapper<std::pair<std::vector<VectorArrayView>, ValidityView>>
SegmentGrowingImpl::chunk_vector_array_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    (void)op_ctx;

    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    AssertInfo(field_meta.get_data_type() == DataType::VECTOR_ARRAY,
               "chunk_vector_array_view_impl only supports VECTOR_ARRAY field");

    auto vector_data = insert_record_.get_data<VectorArray>(field_id);
    auto size_per_chunk = vector_data->get_size_per_chunk();
    auto active_count = insert_record_.row_count();
    auto start_offset = int64_t{0};
    auto len = size_per_chunk;
    if (offset_len.has_value()) {
        start_offset = offset_len->first;
        len = offset_len->second;
    }

    AssertInfo(start_offset >= 0 && start_offset < size_per_chunk,
               "Retrieve vector array views with out-of-bound offset:{}, "
               "len:{}, wrong",
               start_offset,
               len);
    AssertInfo(len >= 0 && len <= size_per_chunk,
               "Retrieve vector array views with out-of-bound offset:{}, "
               "len:{}, wrong",
               start_offset,
               len);
    AssertInfo(start_offset + len <= size_per_chunk,
               "Retrieve vector array views with out-of-bound offset:{}, "
               "len:{}, wrong",
               start_offset,
               len);

    auto logical_start = chunk_id * size_per_chunk + start_offset;
    AssertInfo(logical_start >= 0 && logical_start <= active_count,
               "Retrieve vector array views with out-of-bound offset:{}, "
               "len:{}, wrong",
               start_offset,
               len);
    if (offset_len.has_value()) {
        AssertInfo(logical_start + len <= active_count,
                   "Retrieve vector array views with out-of-bound offset:{}, "
                   "len:{}, wrong",
                   start_offset,
                   len);
    } else {
        len = std::min(len, active_count - logical_start);
    }

    std::vector<VectorArrayView> views;
    views.reserve(len);
    const bool nullable = field_meta.is_nullable();

    // One batch conversion for the whole contiguous range instead of a
    // logical->physical search (plus a validity lock) per row: the
    // expression layer walks every chunk of the segment through here, so
    // per-row lookups made one full scan O(rows * log valid). The mapping
    // walks an ascending batch with a cursor, and row validity comes from
    // the same counts snapshot as the physical offsets. For a non-mapping
    // column this is the identity.
    std::vector<int64_t> logical_offsets(len);
    std::iota(logical_offsets.begin(), logical_offsets.end(), logical_start);
    auto row_valid = std::make_unique<bool[]>(len);
    std::vector<int64_t> physical_offsets;
    vector_data->get_offset_mapping().FilterValidLogicalOffsets(
        logical_offsets.data(), len, row_valid.get(), physical_offsets);

    size_t next_physical = 0;
    auto append_valid_view = [&] {
        views.push_back(vector_data->view_physical_element(
            physical_offsets[next_physical++]));
    };

    if (nullable) {
        auto valid_data = std::make_shared<FixedVector<bool>>();
        valid_data->reserve(len);
        for (int64_t i = 0; i < len; ++i) {
            valid_data->push_back(row_valid[i]);
            if (!row_valid[i]) {
                views.emplace_back();
                continue;
            }
            append_valid_view();
        }
        std::pair<std::vector<VectorArrayView>, ValidityView> content{
            std::move(views), ValidityView::FromExpanded(valid_data->data())};
        return cachinglayer::PinWrapper<
            std::pair<std::vector<VectorArrayView>, ValidityView>>(
            std::move(valid_data), std::move(content));
    }

    AssertInfo(physical_offsets.size() == static_cast<size_t>(len),
               "Cannot find VECTOR_ARRAY data in segment offset range [{}, {})",
               logical_start,
               logical_start + len);
    for (int64_t i = 0; i < len; ++i) {
        append_valid_view();
    }
    std::pair<std::vector<VectorArrayView>, ValidityView> content{
        std::move(views), ValidityView{}};
    return cachinglayer::PinWrapper<
        std::pair<std::vector<VectorArrayView>, ValidityView>>(
        std::move(content));
}

cachinglayer::PinWrapper<
    std::pair<std::vector<std::string_view>, FixedVector<bool>>>
SegmentGrowingImpl::chunk_string_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    auto schema = get_schema_snapshot();
    const auto& meta = (*schema)[field_id];
    AssertInfo(meta.get_data_type() == DataType::VARCHAR,
               "growing string views require VARCHAR; TEXT needs LOB decoding");
    const auto* values = insert_record_.get_data<std::string>(field_id);
    const auto chunk_rows = values->get_size_per_chunk();
    const auto active_count = insert_record_.row_count();
    AssertInfo(chunk_id >= 0 && chunk_id <= active_count / chunk_rows,
               "invalid growing string chunk");
    std::vector<int64_t> logical;
    logical.reserve(offsets.size());
    for (auto offset : offsets) {
        AssertInfo(offset >= 0 && offset < chunk_rows &&
                       offset < active_count - chunk_id * chunk_rows,
                   "invalid growing string offset");
        logical.push_back(chunk_id * chunk_rows + offset);
    }
    FixedVector<bool> valid;
    if (meta.is_nullable()) {
        valid.resize(offsets.size());
        insert_record_.get_valid_data(field_id)->bulk_is_valid(
            logical.data(), logical.size(), valid.data());
    }
    std::vector<std::string_view> views;
    views.reserve(offsets.size());
    for (size_t i = 0; i < logical.size(); ++i) {
        views.push_back(valid.empty() || valid[i]
                            ? values->view_element(logical[i])
                            : std::string_view{});
    }
    return cachinglayer::PinWrapper<
        std::pair<std::vector<std::string_view>, FixedVector<bool>>>(
        std::make_pair(std::move(views), std::move(valid)));
}

cachinglayer::PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>
SegmentGrowingImpl::chunk_array_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    ThrowInfo(
        ErrorCode::NotImplemented,
        "chunk array views by offsets not implemented for growing segment");
}

cachinglayer::PinWrapper<
    std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>
SegmentGrowingImpl::chunk_array_value_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    (void)op_ctx;

    auto schema = get_schema_snapshot();
    const auto& field_meta = (*schema)[field_id];
    AssertInfo(field_meta.is_native_list_array(),
               "chunk_array_value_views_by_offsets only supports recursive "
               "ARRAY fields");

    const auto* array_data = insert_record_.get_data<ArrayValue>(field_id);
    const auto size_per_chunk = array_data->get_size_per_chunk();
    const auto active_count = insert_record_.row_count();
    AssertInfo(chunk_id >= 0,
               "Retrieve array value views with invalid chunk id:{}",
               chunk_id);
    const auto logical_chunk_start = chunk_id * size_per_chunk;
    AssertInfo(logical_chunk_start >= 0 && logical_chunk_start < active_count,
               "Retrieve array value views with out-of-bound chunk:{}",
               chunk_id);

    std::vector<ArrayValueView> views;
    views.reserve(offsets.size());
    std::vector<int64_t> logical_offsets;
    logical_offsets.reserve(offsets.size());
    for (auto offset : offsets) {
        AssertInfo(offset >= 0 && offset < size_per_chunk,
                   "Retrieve array value view with out-of-bound offset:{} "
                   "for chunk size:{}",
                   offset,
                   size_per_chunk);
        const auto logical_offset = logical_chunk_start + offset;
        AssertInfo(logical_offset >= 0 && logical_offset < active_count,
                   "Retrieve array value view with out-of-bound chunk:{}, "
                   "offset:{}",
                   chunk_id,
                   offset);
        logical_offsets.push_back(logical_offset);
    }

    FixedVector<bool> valid_data;
    if (field_meta.is_nullable()) {
        valid_data.resize(offsets.size());
        insert_record_.get_valid_data(field_id)->bulk_is_valid(
            logical_offsets.data(), logical_offsets.size(), valid_data.data());
    }
    for (auto logical_offset : logical_offsets) {
        views.push_back(array_data->view_element(logical_offset));
    }

    std::pair<std::vector<ArrayValueView>, FixedVector<bool>> content{
        std::move(views), std::move(valid_data)};
    return cachinglayer::PinWrapper<
        std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>(
        std::move(content));
}

int64_t
SegmentGrowingImpl::num_chunk(FieldId field_id) const {
    auto size = get_insert_record().row_count();
    return upper_div(size, segcore_config_.get_chunk_rows());
}

DataType
SegmentGrowingImpl::GetFieldDataType(milvus::FieldId field_id) const {
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    return field_meta.get_data_type();
}

// Reports a row's matches in input order; DeletedRecord relies on it.
void
SegmentGrowingImpl::search_batch_pks(
    const std::vector<PkType>& pks,
    const Timestamp* timestamps,
    bool include_same_ts,
    const std::function<void(const SegOffset offset, const Timestamp ts)>&
        callback) const {
    for (size_t i = 0; i < pks.size(); ++i) {
        auto timestamp = timestamps[i];
        auto offsets =
            insert_record_.search_pk(pks[i], timestamp, include_same_ts);
        for (auto offset : offsets) {
            callback(offset, timestamp);
        }
    }
}

void
SegmentGrowingImpl::vector_search(SearchInfo& search_info,
                                  const void* query_data,
                                  const size_t* query_offsets,
                                  int64_t query_count,
                                  Timestamp timestamp,
                                  const BitsetView& bitset,
                                  milvus::OpContext* op_context,
                                  SearchResult& output) const {
    query::SearchOnGrowing(*this,
                           search_info,
                           query_data,
                           query_offsets,
                           query_count,
                           timestamp,
                           bitset,
                           op_context,
                           output);
}

template <typename SetOutput>
void
SegmentGrowingImpl::bulk_subscript_text_impl(FieldId field_id,
                                             const VectorBase* vec_ptr,
                                             const int64_t* seg_offsets,
                                             int64_t count,
                                             SetOutput set_output) const {
    // TODO(local-format): unify TEXT body reads by segment offset across growing
    // and sealed. Growing's persisted LOB refs and spillover refs are not VARCHAR values.
    auto vec = dynamic_cast<const ConcurrentVector<std::string>*>(vec_ptr);
    AssertInfo(vec != nullptr,
               "TEXT field must use ConcurrentVector<std::string>");
    auto& src = *vec;
    auto spillover = GetTextLobSpillover(field_id);
    AssertInfo(spillover != nullptr, "TEXT field must have spillover");

    std::vector<int64_t> loaded_indices;
    std::vector<milvus_storage::lob_column::EncodedRef> encoded_refs;
    std::vector<int64_t> spillover_indices;
    std::vector<std::string_view> spillover_refs;
    int64_t loaded_end = 0;
    {
        std::shared_lock lock(text_lob_mutex_);
        const auto loaded_end_it = text_loaded_row_counts_.find(field_id);
        loaded_end = loaded_end_it == text_loaded_row_counts_.end()
                         ? 0
                         : loaded_end_it->second;
    }

    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        if (offset == INVALID_SEG_OFFSET) {
            set_output(i, std::string());
            continue;
        }
        if (offset < loaded_end) {
            auto ref_str = src.view_element(offset);
            auto ptr = reinterpret_cast<const uint8_t*>(ref_str.data());
            if (milvus_storage::lob_column::IsInlineData(ptr)) {
                set_output(i,
                           milvus_storage::lob_column::DecodeInlineText(
                               ptr, ref_str.size()));
            } else {
                encoded_refs.push_back({ptr, ref_str.size()});
                loaded_indices.push_back(i);
            }
        } else {
            auto ref_str = src.view_element(offset);
            spillover_refs.push_back(ref_str);
            spillover_indices.push_back(i);
        }
    }

    if (!spillover_refs.empty()) {
        auto texts = spillover->DecodeAndReadBatch(spillover_refs);
        for (size_t j = 0; j < spillover_indices.size(); ++j) {
            set_output(spillover_indices[j], std::move(texts[j]));
        }
    }

    if (!encoded_refs.empty()) {
        std::string lob_base_path;
        {
            std::shared_lock lock(text_lob_mutex_);
            auto path = text_lob_paths_.find(field_id);
            AssertInfo(path != text_lob_paths_.end(),
                       "TEXT field {} has no remote LOB path",
                       field_id.get());
            lob_base_path = path->second;
        }
        auto properties =
            milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                .GetProperties();
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        google::protobuf::RepeatedPtrField<std::string> resolved;
        resolved.Reserve(encoded_refs.size());
        for (size_t j = 0; j < encoded_refs.size(); ++j) {
            resolved.Add();
        }
        auto& cache = GetGlobalTextColumnCache();
        auto schema = get_schema_snapshot();
        cache.ReadBatchInto(
            lob_base_path,
            fs,
            properties,
            encoded_refs,
            &resolved,
            storage::MakeManifestKeyRetriever(schema->has_encryption_zone()));
        for (size_t j = 0; j < loaded_indices.size(); ++j) {
            set_output(loaded_indices[j], std::move(*resolved.Mutable(j)));
        }
    }
}

std::unique_ptr<DataArray>
SegmentGrowingImpl::bulk_subscript(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* seg_offsets,
    int64_t count,
    const std::vector<std::string>& dynamic_field_names) const {
    Assert(!dynamic_field_names.empty());
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    auto vec_ptr = insert_record_.get_data_base(field_id);
    auto result = CreateEmptyScalarDataArray(count, field_meta);
    if (field_meta.is_nullable()) {
        auto valid_data_ptr = insert_record_.get_valid_data(field_id);
        auto res = MutableFieldDataRowValidData(result.get())->mutable_data();
        for (int64_t i = 0; i < count; ++i) {
            auto offset = seg_offsets[i];
            res[i] = valid_data_ptr->is_valid(offset);
        }
    }
    auto vec = dynamic_cast<const ConcurrentVector<Json>*>(vec_ptr);
    auto dst = result->mutable_scalars()->mutable_json_data()->mutable_data();
    auto& src = *vec;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        dst->at(i) =
            ExtractSubJson(std::string_view(src[offset]), dynamic_field_names);
    }
    return result;
}

std::unique_ptr<DataArray>
SegmentGrowingImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                   FieldId field_id,
                                   const int64_t* seg_offsets,
                                   int64_t count) const {
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    auto vec_ptr = insert_record_.get_data_base(field_id);
    if (field_meta.is_vector()) {
        int64_t valid_count = count;
        const bool* valid_data = nullptr;
        const int64_t* valid_logical_offsets = seg_offsets;
        ValidResult filter_result;

        if (field_meta.is_nullable()) {
            filter_result =
                FilterVectorValidOffsets(op_ctx, field_id, seg_offsets, count);
            valid_count = filter_result.valid_count;
            valid_data = filter_result.valid_data.get();
            valid_logical_offsets = filter_result.valid_logical_offsets.data();
        }

        auto result = CreateEmptyVectorDataArray(
            count, valid_count, valid_data, field_meta);
        if (valid_count == 0) {
            return result;
        }
        if (field_meta.get_data_type() == DataType::VECTOR_FLOAT) {
            bulk_subscript_impl<FloatVector>(op_ctx,
                                             field_id,
                                             field_meta.get_sizeof(),
                                             vec_ptr,
                                             valid_logical_offsets,
                                             valid_count,
                                             result->mutable_vectors()
                                                 ->mutable_float_vector()
                                                 ->mutable_data()
                                                 ->mutable_data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_BINARY) {
            bulk_subscript_impl<BinaryVector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_logical_offsets,
                valid_count,
                result->mutable_vectors()->mutable_binary_vector()->data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_FLOAT16) {
            bulk_subscript_impl<Float16Vector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_logical_offsets,
                valid_count,
                result->mutable_vectors()->mutable_float16_vector()->data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_BFLOAT16) {
            bulk_subscript_impl<BFloat16Vector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_logical_offsets,
                valid_count,
                result->mutable_vectors()->mutable_bfloat16_vector()->data());
        } else if (field_meta.get_data_type() ==
                   DataType::VECTOR_SPARSE_U32_F32) {
            bulk_subscript_sparse_float_vector_impl(
                op_ctx,
                field_id,
                (const ConcurrentVector<SparseFloatVector>*)vec_ptr,
                valid_logical_offsets,
                valid_count,
                result->mutable_vectors()->mutable_sparse_float_vector());
            result->mutable_vectors()->set_dim(
                result->vectors().sparse_float_vector().dim());
        } else if (field_meta.get_data_type() == DataType::VECTOR_INT8) {
            bulk_subscript_impl<Int8Vector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_logical_offsets,
                valid_count,
                result->mutable_vectors()->mutable_int8_vector()->data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
            bulk_subscript_vector_array_impl(op_ctx,
                                             *vec_ptr,
                                             seg_offsets,
                                             count,
                                             valid_data,
                                             result->mutable_vectors()
                                                 ->mutable_vector_array()
                                                 ->mutable_data());
        } else {
            ThrowInfo(DataTypeInvalid, "logical error");
        }
        return result;
    }

    AssertInfo(!field_meta.is_vector(),
               "Scalar field meta type is vector type");

    auto result = CreateEmptyScalarDataArray(count, field_meta);
    if (field_meta.is_nullable()) {
        auto valid_data_ptr = insert_record_.get_valid_data(field_id);
        auto res = MutableFieldDataRowValidData(result.get())->mutable_data();
        for (int64_t i = 0; i < count; ++i) {
            auto offset = seg_offsets[i];
            res[i] = valid_data_ptr->is_valid(offset);
        }
    }
    switch (field_meta.get_data_type()) {
        case DataType::BOOL: {
            bulk_subscript_impl<bool>(op_ctx,
                                      vec_ptr,
                                      seg_offsets,
                                      count,
                                      result->mutable_scalars()
                                          ->mutable_bool_data()
                                          ->mutable_data()
                                          ->mutable_data());
            break;
        }
        case DataType::INT8: {
            bulk_subscript_impl<int8_t>(op_ctx,
                                        vec_ptr,
                                        seg_offsets,
                                        count,
                                        result->mutable_scalars()
                                            ->mutable_int_data()
                                            ->mutable_data()
                                            ->mutable_data());
            break;
        }
        case DataType::INT16: {
            bulk_subscript_impl<int16_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_int_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::INT32: {
            bulk_subscript_impl<int32_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_int_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::INT64: {
            bulk_subscript_impl<int64_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_long_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::FLOAT: {
            bulk_subscript_impl<float>(op_ctx,
                                       vec_ptr,
                                       seg_offsets,
                                       count,
                                       result->mutable_scalars()
                                           ->mutable_float_data()
                                           ->mutable_data()
                                           ->mutable_data());
            break;
        }
        case DataType::DOUBLE: {
            bulk_subscript_impl<double>(op_ctx,
                                        vec_ptr,
                                        seg_offsets,
                                        count,
                                        result->mutable_scalars()
                                            ->mutable_double_data()
                                            ->mutable_data()
                                            ->mutable_data());
            break;
        }
        case DataType::TIMESTAMPTZ: {
            bulk_subscript_impl<int64_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_timestamptz_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::VARCHAR: {
            bulk_subscript_ptr_impl<std::string>(op_ctx,
                                                 vec_ptr,
                                                 seg_offsets,
                                                 count,
                                                 result->mutable_scalars()
                                                     ->mutable_string_data()
                                                     ->mutable_data());
            break;
        }
        case DataType::TEXT: {
            auto dst = result->mutable_scalars()
                           ->mutable_string_data()
                           ->mutable_data();
            bulk_subscript_text_impl(field_id,
                                     vec_ptr,
                                     seg_offsets,
                                     count,
                                     [dst](int64_t i, std::string val) {
                                         dst->at(i) = std::move(val);
                                     });
            break;
        }
        case DataType::JSON: {
            bulk_subscript_ptr_impl<Json>(
                op_ctx,
                vec_ptr,
                seg_offsets,
                count,
                result->mutable_scalars()->mutable_json_data()->mutable_data());
            break;
        }
        case DataType::GEOMETRY: {
            bulk_subscript_ptr_impl<std::string>(op_ctx,
                                                 vec_ptr,
                                                 seg_offsets,
                                                 count,
                                                 result->mutable_scalars()
                                                     ->mutable_geometry_data()
                                                     ->mutable_data());
            break;
        }
        case DataType::ARRAY: {
            // element
            bulk_subscript_array_impl(op_ctx,
                                      *vec_ptr,
                                      seg_offsets,
                                      count,
                                      result->mutable_scalars()
                                          ->mutable_array_data()
                                          ->mutable_data());
            break;
        }
        default: {
            ThrowInfo(
                DataTypeInvalid,
                fmt::format("unsupported type {}", field_meta.get_data_type()));
        }
    }
    return result;
}

void
SegmentGrowingImpl::bulk_subscript_sparse_float_vector_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const ConcurrentVector<SparseFloatVector>* vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    milvus::proto::schema::SparseFloatArray* output) const {
    // Retain the raw generation for fallback if the index does not cover
    // this request. A nonempty raw directory can outlive the handoff.
    auto chunks = vec_raw->acquire_chunks();
    auto pin = growing_indexes_.PinVectorDataForOffsets(
        op_ctx, field_id, {seg_offsets, static_cast<size_t>(count)});
    if (!pin) {
        AssertInfo(
            !chunks.empty(),
            "no raw storage covers the requested sparse vectors for field {}",
            field_id.get());
        const auto physical_offsets =
            MapValidVectorOffsets(*vec_raw, seg_offsets, count);
        const auto* raw_offsets =
            physical_offsets.empty() ? seg_offsets : physical_offsets.data();
        SparseRowsToProto(
            [&](size_t i) {
                auto offset = raw_offsets[i];
                return offset != INVALID_SEG_OFFSET
                           ? vec_raw->get_physical_element(chunks, offset)
                           : nullptr;
            },
            count,
            output);
        return;
    }

    const auto& reader =
        dynamic_cast<const index::IVectorReader&>(pin.Reader());
    // Nullable row mapping lives inside knowhere's IdMap (#50524), so the
    // reader takes logical row ids directly.
    auto ids = std::make_shared<knowhere::DataSet>();
    ids->SetRows(count);
    ids->SetDim(1);
    ids->SetIds(seg_offsets);
    ids->SetIsOwner(false);
    auto retrieved = reader.GetSparseVector(ids);
    SparseRowsToProto(
        [&](size_t i) { return retrieved.get() + i; }, count, output);
}

template <typename S>
void
SegmentGrowingImpl::bulk_subscript_ptr_impl(
    milvus::OpContext* op_ctx,
    const VectorBase* vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    google::protobuf::RepeatedPtrField<std::string>* dst) const {
    auto vec = dynamic_cast<const ConcurrentVector<S>*>(vec_raw);
    auto& src = *vec;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        auto view = src.view_element(offset);
        dst->at(i).assign(view.data(), view.size());
    }
}

template <typename S, typename T>
void
SegmentGrowingImpl::bulk_subscript_ptr_impl(const VectorBase* vec_raw,
                                            const int64_t* seg_offsets,
                                            int64_t count,
                                            T* dst) const {
    auto vec = dynamic_cast<const ConcurrentVector<S>*>(vec_raw);
    auto& src = *vec;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        if (offset != INVALID_SEG_OFFSET) {
            dst[i] = T(src.view_element(offset));
        } else {
            dst[i] = T();  // Default-initialize for invalid offsets
        }
    }
}

template <typename T>
void
SegmentGrowingImpl::bulk_subscript_impl(milvus::OpContext* op_ctx,
                                        FieldId field_id,
                                        int64_t element_sizeof,
                                        const VectorBase* vec_raw,
                                        const int64_t* seg_offsets,
                                        int64_t count,
                                        void* output_raw) const {
    static_assert(IsVector<T>);
    auto vec_ptr = dynamic_cast<const ConcurrentVector<T>*>(vec_raw);
    AssertInfo(vec_ptr, "Pointer of vec_raw is nullptr");
    auto& vec = *vec_ptr;

    auto chunks = vec.acquire_chunks();
    auto pin = growing_indexes_.PinVectorDataForOffsets(
        op_ctx, field_id, {seg_offsets, static_cast<size_t>(count)});
    if (!pin) {
        AssertInfo(!chunks.empty(),
                   "no raw storage covers the requested vectors for field {}",
                   field_id.get());
        const auto physical_offsets =
            MapValidVectorOffsets(vec, seg_offsets, count);
        const auto* raw_offsets =
            physical_offsets.empty() ? seg_offsets : physical_offsets.data();
        auto output_base = reinterpret_cast<char*>(output_raw);
        for (int i = 0; i < count; ++i) {
            auto dst = output_base + i * element_sizeof;
            auto offset = raw_offsets[i];
            auto src = (const uint8_t*)vec.get_physical_element(chunks, offset);
            milvus::fastmem::FastMemcpy(dst, src, element_sizeof);
        }
        return;
    }

    const auto& reader =
        dynamic_cast<const index::IVectorReader&>(pin.Reader());
    // Nullable row mapping lives inside knowhere's IdMap (#50524), so the
    // reader takes logical row ids directly.
    auto ids = std::make_shared<knowhere::DataSet>();
    ids->SetRows(count);
    ids->SetDim(1);
    ids->SetIds(seg_offsets);
    ids->SetIsOwner(false);
    auto retrieved = reader.GetVector(ids);
    AssertInfo(retrieved.size() == static_cast<size_t>(count * element_sizeof),
               "growing vector reader returned {} bytes, expected {}",
               retrieved.size(),
               count * element_sizeof);
    milvus::fastmem::FastMemcpy(output_raw, retrieved.data(), retrieved.size());
}

template <typename S, typename T>
void
SegmentGrowingImpl::bulk_subscript_impl(milvus::OpContext* op_ctx,
                                        const VectorBase* vec_raw,
                                        const int64_t* seg_offsets,
                                        int64_t count,
                                        T* output,
                                        bool small_int_raw_type) const {
    static_assert(IsScalar<S>);
    auto vec_ptr = dynamic_cast<const ConcurrentVector<S>*>(vec_raw);
    AssertInfo(vec_ptr, "Pointer of vec_raw is nullptr");
    auto& vec = *vec_ptr;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        output[i] = vec[offset];
    }
}

template <typename T>
void
SegmentGrowingImpl::bulk_subscript_array_impl(
    milvus::OpContext* op_ctx,
    const VectorBase& vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    google::protobuf::RepeatedPtrField<T>* dst) const {
    if (auto vec_ptr =
            dynamic_cast<const ConcurrentVector<ArrayValue>*>(&vec_raw);
        vec_ptr != nullptr) {
        for (int64_t i = 0; i < count; ++i) {
            auto offset = seg_offsets[i];
            if (offset != INVALID_SEG_OFFSET) {
                dst->at(i) = vec_ptr->view_element(offset).output_data();
            }
        }
        return;
    }

    auto vec_ptr = dynamic_cast<const ConcurrentVector<Array>*>(&vec_raw);
    AssertInfo(vec_ptr, "ARRAY field has an unexpected growing vector type");
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        if (offset != INVALID_SEG_OFFSET) {
            dst->at(i) = vec_ptr->view_element(offset).output_data();
        }
    }
}

template <typename T>
void
SegmentGrowingImpl::bulk_subscript_vector_array_impl(
    milvus::OpContext* op_ctx,
    const VectorBase& vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    const bool* valid_data,
    google::protobuf::RepeatedPtrField<T>* dst) const {
    auto vec_ptr = dynamic_cast<const ConcurrentVector<VectorArray>*>(&vec_raw);
    AssertInfo(vec_ptr, "Pointer of vec_raw is nullptr");
    auto& vec = *vec_ptr;
    // One batch conversion instead of a logical->physical search per row:
    // flush and retrieve hand in ascending seg_offsets, which the mapping
    // walks with a cursor. For a non-mapping column this is the identity,
    // and a null row (mapping-invalid) is skipped like INVALID_SEG_OFFSET.
    std::vector<int64_t> physical_offsets;
    auto mapping_valid = std::make_unique<bool[]>(count);
    vec.get_offset_mapping().FilterValidLogicalOffsets(
        seg_offsets, count, mapping_valid.get(), physical_offsets);
    size_t next_physical = 0;
    for (int64_t i = 0; i < count; ++i) {
        if (!mapping_valid[i]) {
            continue;
        }
        const auto physical_offset = physical_offsets[next_physical++];
        if (valid_data != nullptr && !valid_data[i]) {
            continue;
        }
        dst->at(i) = vec.view_physical_element(physical_offset).output_data();
    }
}

void
SegmentGrowingImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                   SystemFieldType system_type,
                                   const int64_t* seg_offsets,
                                   int64_t count,
                                   void* output) const {
    switch (system_type) {
        case SystemFieldType::Timestamp:
            bulk_subscript_impl<Timestamp>(op_ctx,
                                           &this->insert_record_.timestamps_,
                                           seg_offsets,
                                           count,
                                           static_cast<Timestamp*>(output));
            break;
        case SystemFieldType::RowId:
            ThrowInfo(ErrorCode::Unsupported,
                      "RowId retrieve is not supported");
            break;
        default:
            ThrowInfo(DataTypeInvalid, "unknown subscript fields");
    }
}

void
SegmentGrowingImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                   FieldId field_id,
                                   DataType data_type,
                                   const int64_t* seg_offsets,
                                   int64_t count,
                                   void* data,
                                   TargetBitmap& valid_map,
                                   bool small_int_raw_type) const {
    auto vec_ptr = insert_record_.get_data_base(field_id);
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    valid_map.set();
    if (field_meta.is_nullable()) {
        auto valid_vec_ptr = insert_record_.get_valid_data(field_id);
        for (auto i = 0; i < count; i++) {
            valid_map.set(i, valid_vec_ptr->is_valid(seg_offsets[i]));
        }
    }

    switch (field_meta.get_data_type()) {
        case DataType::BOOL: {
            bulk_subscript_impl<bool>(
                op_ctx, vec_ptr, seg_offsets, count, static_cast<bool*>(data));
            break;
        }
        case DataType::INT8: {
            if (small_int_raw_type) {
                bulk_subscript_impl<int8_t>(op_ctx,
                                            vec_ptr,
                                            seg_offsets,
                                            count,
                                            static_cast<int8_t*>(data));
            } else {
                bulk_subscript_impl<int8_t, int32_t>(
                    op_ctx,
                    vec_ptr,
                    seg_offsets,
                    count,
                    static_cast<int32_t*>(data));
            }
            break;
        }
        case DataType::INT16: {
            if (small_int_raw_type) {
                bulk_subscript_impl<int16_t>(op_ctx,
                                             vec_ptr,
                                             seg_offsets,
                                             count,
                                             static_cast<int16_t*>(data));
            } else {
                bulk_subscript_impl<int16_t, int32_t>(
                    op_ctx,
                    vec_ptr,
                    seg_offsets,
                    count,
                    static_cast<int32_t*>(data));
            }
            break;
        }
        case DataType::INT32: {
            bulk_subscript_impl<int32_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         static_cast<int32_t*>(data));
            break;
        }
        case DataType::TIMESTAMPTZ:
        case DataType::INT64: {
            bulk_subscript_impl<int64_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         static_cast<int64_t*>(data));
            break;
        }
        case DataType::FLOAT: {
            bulk_subscript_impl<float>(
                op_ctx, vec_ptr, seg_offsets, count, static_cast<float*>(data));
            break;
        }
        case DataType::DOUBLE: {
            bulk_subscript_impl<double>(op_ctx,
                                        vec_ptr,
                                        seg_offsets,
                                        count,
                                        static_cast<double*>(data));
            break;
        }
        case DataType::VARCHAR: {
            bulk_subscript_ptr_impl<std::string>(
                vec_ptr, seg_offsets, count, static_cast<std::string*>(data));
            break;
        }
        case DataType::TEXT: {
            auto dst = static_cast<std::string*>(data);
            bulk_subscript_text_impl(
                field_id,
                vec_ptr,
                seg_offsets,
                count,
                [dst](int64_t i, std::string val) { dst[i] = std::move(val); });
            break;
        }
        case DataType::JSON: {
            bulk_subscript_ptr_impl<Json>(
                vec_ptr, seg_offsets, count, static_cast<Json*>(data));
            break;
        }
        case DataType::GEOMETRY: {
            bulk_subscript_ptr_impl<std::string>(
                vec_ptr, seg_offsets, count, static_cast<std::string*>(data));
            break;
        }
        case DataType::ARRAY: {
            if (field_meta.is_native_list_array()) {
                ThrowInfo(ErrorCode::Unsupported,
                          "raw Array* API does not support native-list ARRAY "
                          "field "
                          "{}; use protobuf retrieve output",
                          field_id.get());
            }
            auto vec = dynamic_cast<const ConcurrentVector<Array>*>(vec_ptr);
            AssertInfo(vec, "Pointer of vec_ptr is nullptr for ARRAY type");
            auto& src = *vec;
            auto dst = static_cast<Array*>(data);
            for (int64_t i = 0; i < count; ++i) {
                auto offset = seg_offsets[i];
                if (offset != INVALID_SEG_OFFSET) {
                    src.view_element(offset).output_data(dst[i]);
                } else {
                    dst[i] =
                        Array();  // Default-construct empty Array for invalid offsets
                }
            }
            break;
        }
        default: {
            ThrowInfo(
                DataTypeInvalid,
                fmt::format("unsupported type {}", field_meta.get_data_type()));
        }
    }
}

void
SegmentGrowingImpl::search_ids(BitsetType& bitset,
                               const IdArray& id_array,
                               milvus::OpContext* /*op_ctx*/,
                               const SegmentReadSnapshot*) const {
    auto schema = get_schema_snapshot();
    auto field_id = schema->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(field_id.get() != -1, "Primary key is -1");
    auto& field_meta = schema->operator[](field_id);
    auto data_type = field_meta.get_data_type();
    auto ids_size = GetSizeOfIdArray(id_array);
    std::vector<PkType> pks(ids_size);
    ParsePksFromIDs(pks, data_type, id_array);

    BitsetTypeView bitset_view(bitset);
    for (auto& pk : pks) {
        insert_record_.search_pk_range(
            pk, proto::plan::OpType::Equal, bitset_view);
    }
}

int64_t
SegmentGrowingImpl::get_active_count(Timestamp ts) const {
    auto row_count = this->get_row_count();
    auto& ts_vec = this->get_insert_record().timestamps_;
    auto iter = std::upper_bound(
        boost::make_counting_iterator(static_cast<int64_t>(0)),
        boost::make_counting_iterator(row_count),
        ts,
        [&](Timestamp ts, int64_t index) { return ts < ts_vec[index]; });
    return *iter;
}

void
SegmentGrowingImpl::mask_with_timestamps(BitsetTypeView& bitset_chunk,
                                         Timestamp timestamp,
                                         Timestamp collection_ttl,
                                         const SegmentReadSnapshot*) const {
    if (collection_ttl > 0) {
        auto& timestamps = get_timestamps();
        auto size = bitset_chunk.size();
        if (timestamps[size - 1] <= collection_ttl) {
            bitset_chunk.set();
            return;
        }
        auto pilot = upper_bound(timestamps, 0, size, collection_ttl);
        BitsetType bitset;
        bitset.reserve(size);
        bitset.resize(pilot, true);
        bitset.resize(size, false);
        bitset_chunk |= bitset;
    }
}

void
SegmentGrowingImpl::CreateTextIndex(FieldId field_id,
                                    milvus::OpContext* op_ctx) {
    // Check for cancellation before starting
    CheckCancellation(
        op_ctx, id_, field_id.get(), "SegmentGrowingImpl::CreateTextIndex()");

    auto schema = get_schema_snapshot();
    AssertInfo(schema->has_field(field_id),
               "cannot create growing text index for unknown field {}",
               field_id.get());
    const auto& field_meta = schema->operator[](field_id);

    std::lock_guard feed_lock(growing_index_feed_mutex_);
    if (growing_indexes_.Has(field_id)) {
        return;
    }

    auto appender = growing_indexes_.StageAppender(
        field_meta, index_meta_, segcore_config_, id_);
    AssertInfo(appender.has_value() && appender->caps.text_match,
               "field {} is not configured for growing text match",
               field_id.get());
    FeedGrowingIndexRange(
        field_meta, 0, growing_index_feed_cursor_, &*appender);
    GrowingIndexSet::Flush(*appender, field_id);

    GrowingIndexSet::AppenderMap staged;
    staged.emplace(field_id, std::move(*appender));
    growing_indexes_.RegisterBatch(std::move(staged));
}

void
SegmentGrowingImpl::EnsureTextLobSpillover(FieldId field_id) {
    std::unique_lock lock(text_lob_mutex_);
    if (text_lob_spillovers_.find(field_id) != text_lob_spillovers_.end()) {
        text_loaded_row_counts_.try_emplace(field_id, 0);
        return;
    }
    auto& mmap_config = storage::MmapManager::GetInstance().GetMmapConfig();
    auto base_path = mmap_config.GetMmapPath();
    AssertInfo(!base_path.empty(), "Mmap path is empty");

    auto spillover =
        std::make_unique<TextLobSpillover>(id_, field_id, base_path);
    const auto path = spillover->GetPath();
    text_lob_spillovers_.emplace(field_id, std::move(spillover));
    text_loaded_row_counts_.try_emplace(field_id, 0);
    LOG_INFO("Created TEXT LOB spillover for segment {} field {} at {}",
             id_,
             field_id.get(),
             path);
}

void
SegmentGrowingImpl::InitializeTextLobSpillovers() {
    auto schema = get_schema_snapshot();
    for (auto& [field_id, field_meta] : schema->get_fields()) {
        if (field_meta.get_data_type() == DataType::TEXT) {
            EnsureTextLobSpillover(field_id);
        }
    }
}

void
SegmentGrowingImpl::InitTextLobPaths(const std::string& manifest_path) {
    std::vector<FieldId> text_field_ids;
    auto schema = get_schema_snapshot();
    for (auto& [field_id, field_meta] : schema->get_fields()) {
        if (field_meta.get_data_type() == DataType::TEXT) {
            text_field_ids.push_back(field_id);
        }
    }

    if (text_field_ids.empty()) {
        return;
    }

    std::string segment_base_path;
    try {
        nlohmann::json j = nlohmann::json::parse(manifest_path);
        segment_base_path = j.at("base_path").get<std::string>();
    } catch (const std::exception& e) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Failed to parse manifest path for TEXT columns: {}",
                  e.what());
    }

    // segment_base_path format: {root}/{collectionID}/{partitionID}/{segmentID}
    // lob_base_path format: {root}/{collectionID}/{partitionID}/lobs/{field_id}
    std::filesystem::path segment_fs_path(segment_base_path);
    std::filesystem::path partition_path = segment_fs_path.parent_path();

    std::unique_lock lock(text_lob_mutex_);
    for (auto field_id : text_field_ids) {
        std::filesystem::path lob_base_path =
            partition_path / "lobs" / std::to_string(field_id.get());
        text_lob_paths_[field_id] = lob_base_path.string();
        LOG_INFO(
            "Initialized TEXT LOB path for growing segment {} field {}: {}",
            id_,
            field_id.get(),
            lob_base_path.string());
    }
}

void
SegmentGrowingImpl::BulkGetJsonData(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const std::function<void(milvus::Json, size_t, bool)>& fn,
    const int64_t* offsets,
    int64_t count) const {
    auto vec_ptr = dynamic_cast<const ConcurrentVector<Json>*>(
        insert_record_.get_data_base(field_id));
    auto& src = *vec_ptr;
    auto schema = get_schema_snapshot();
    auto& field_meta = schema->operator[](field_id);
    if (field_meta.is_nullable()) {
        auto valid_data_ptr = insert_record_.get_valid_data(field_id);
        for (int64_t i = 0; i < count; ++i) {
            auto offset = offsets[i];
            fn(src[offset], i, valid_data_ptr->is_valid(offset));
        }
    } else {
        for (int64_t i = 0; i < count; ++i) {
            auto offset = offsets[i];
            fn(src[offset], i, true);
        }
    }
}

void
SegmentGrowingImpl::LazyCheckSchema(SchemaPtr sch, milvus::OpContext* op_ctx) {
    (void)op_ctx;
    auto schema = get_schema_snapshot();
    if (sch->get_schema_version() > schema->get_schema_version()) {
        LOG_INFO(
            "lazy check schema segment {} found newer schema version, "
            "current "
            "schema version {}, new schema version {}",
            id_,
            schema->get_schema_version(),
            sch->get_schema_version());
        Reopen(sch);
    }
}

void
SegmentGrowingImpl::Reopen(SchemaPtr sch) {
    std::unique_lock lck(sch_mutex_);
    auto current_schema = get_schema_snapshot();

    // double check condition, avoid multiple assignment
    if (sch->get_schema_version() > current_schema->get_schema_version()) {
        // Inserts take sch_mutex_ shared before the feed mutex. Holding the
        // same order here freezes both the raw prefix and owner set until the
        // new schema and its fully backfilled owners are published together.
        std::lock_guard feed_lock(growing_index_feed_mutex_);
        auto absent_fields = sch->AbsentFields(*current_schema);
        const auto accepted_row_count = growing_index_feed_cursor_;
        const auto raw_ready_end = growing_raw_ready_.GetAck();
        AssertInfo(accepted_row_count <= raw_ready_end,
                   "growing index cursor {} exceeds raw-ready end {} during "
                   "schema reopen",
                   accepted_row_count,
                   raw_ready_end);

        for (const auto& field_meta : *absent_fields) {
            if (sch->is_function_output(field_meta.get_id())) {
                continue;
            }
            if (field_meta.get_data_type() == DataType::TEXT) {
                EnsureTextLobSpillover(field_meta.get_id());
            }
            // A failed in-flight feed may leave a larger raw-ready prefix than
            // the prefix accepted by every owner. Fill new columns through the
            // former so the pending batch can later include the new owner, but
            // backfill that owner only through accepted_row_count below.
            fill_empty_field(field_meta, raw_ready_end);
        }

        GrowingIndexSet::AppenderMap staged_appenders;
        for (const auto& field_meta : *absent_fields) {
            if (sch->is_function_output(field_meta.get_id())) {
                continue;
            }
            const auto field_id = field_meta.get_id();
            auto appender = growing_indexes_.StageAppender(
                field_meta,
                index_meta_,
                segcore_config_,
                id_,
                insert_record_.get_data_base(field_id));
            if (!appender.has_value()) {
                continue;
            }

            if (appender->caps.text_match &&
                IsStringDataType(field_meta.get_data_type())) {
                const bool has_default = field_meta.default_value().has_value();
                AssertInfo(has_default || field_meta.is_nullable(),
                           "new non-nullable text field {} has no default",
                           field_id.get());
                const std::string value =
                    has_default ? field_meta.default_value()->string_data()
                                : std::string();
                const auto batch_rows =
                    std::min<int64_t>(segcore_config_.get_chunk_rows(),
                                      kTextLobIndexBuildBatchSize);
                AssertInfo(batch_rows > 0,
                           "growing text backfill batch size must be positive");
                for (int64_t offset = 0; offset < accepted_row_count;
                     offset += batch_rows) {
                    const auto count = std::min<int64_t>(
                        batch_rows, accepted_row_count - offset);
                    std::vector<std::string_view> values(
                        static_cast<size_t>(count), value);
                    FixedVector<bool> valid(static_cast<size_t>(count),
                                            has_default);
                    index::TextBatch batch{
                        .row_count = static_cast<size_t>(count),
                        .values = values.data(),
                        .valid =
                            field_meta.is_nullable() ? valid.data() : nullptr,
                    };
                    GrowingIndexSet::AppendTo(
                        *appender, field_id, offset, batch);
                }
            } else {
                FeedGrowingIndexRange(
                    field_meta, 0, accepted_row_count, &*appender);
            }
            GrowingIndexSet::Flush(*appender, field_id);
            staged_appenders.emplace(field_id, std::move(*appender));
        }

        // Finish every other schema-side allocation before making any owner
        // visible. RegisterBatch then publishes the complete staged set in one
        // rollback-safe operation; the following shared_ptr store cannot fail.
        // Visit new fields in schema order so the struct offsets provider is
        // the first sub-field in proto order.
        for (auto field_id : sch->get_field_ids()) {
            if (current_schema->has_field(field_id) ||
                sch->is_function_output(field_id)) {
                continue;
            }
            EnsureStructElementOffsetsForField(
                (*sch)[field_id], raw_ready_end, *sch);
        }
        // Struct offsets aliases of sub-fields dropped by this schema stay in
        // the map and keep pointing to the struct's offsets. Erasing them
        // here, before the schema is published, would open a mixed-state
        // window: readers take the schema and the aliases separately and
        // hold no lock across them, so a reader still on the old schema
        // (for example MATCH_ANY resolving the struct through its first
        // sub-field) must keep finding every alias of that schema, both
        // while this Reopen runs (and after it fails partway) and after the
        // new schema is published. All aliases of a struct point to the same
        // offsets object, so a kept alias is always correct; field IDs are
        // never reused, so it cannot be mistaken for a later field.
        //
        // The representative sub-field of each struct, which Insert uses to
        // append element counts, is staged here and swapped in with the
        // schema: Insert holds sch_mutex_ shared, so it runs either before
        // this Reopen or after the schema store, never in between.
        std::unordered_set<FieldId> staged_representatives;
        {
            std::shared_lock lock(struct_element_offsets_map_mutex_);
            std::unordered_set<std::string> represented_structs;
            for (auto field_id : sch->get_field_ids()) {
                auto struct_name = GetStructNameForArrayField((*sch)[field_id]);
                if (struct_name &&
                    struct_element_offsets_map_.count(field_id) > 0 &&
                    represented_structs.insert(*struct_name).second) {
                    staged_representatives.insert(field_id);
                }
            }
        }
        growing_indexes_.RegisterBatch(std::move(staged_appenders));
        {
            std::unique_lock lock(struct_element_offsets_map_mutex_);
            struct_representative_fields_.swap(staged_representatives);
        }
        std::atomic_store_explicit(
            &schema_, std::move(sch), std::memory_order_release);
    }

    auto schema = get_schema_snapshot();
    UpdateResourceTracking(*schema);
}

void
SegmentGrowingImpl::Reopen(
    milvus::OpContext* op_ctx,
    const milvus::proto::segcore::SegmentLoadInfo& new_load_info) {
    ThrowInfo(milvus::UnexpectedError,
              "Unexpected reopening growing segment {} with load info",
              id_);
}

void
SegmentGrowingImpl::Reopen(
    milvus::OpContext* op_ctx,
    const milvus::proto::segcore::SegmentLoadInfo& new_load_info,
    SchemaPtr new_schema) {
    ThrowInfo(milvus::UnexpectedError,
              "Unexpected reopening growing segment {} with load info",
              id_);
}

void
SegmentGrowingImpl::Load(milvus::tracer::TraceContext& trace_ctx,
                         milvus::OpContext* op_ctx) {
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::Load()");
    // Convert load_info_ (SegmentLoadInfo) to LoadFieldDataInfo
    LoadFieldDataInfo field_data_info;

    // Set storage version
    field_data_info.storage_version = load_info_->storageversion();

    // Set load priority
    field_data_info.load_priority = load_info_->priority();
    field_data_info.shard = load_info_->insert_channel();

    auto manifest_path = load_info_->manifest_path();
    if (manifest_path != "") {
        LoadColumnsGroups(manifest_path, op_ctx);
        CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::Load()");
        FillAbsentFields();
        return;
    }

    // Convert binlog_paths to field_infos
    for (const auto& field_binlog : load_info_->binlog_paths()) {
        FieldBinlogInfo binlog_info;
        binlog_info.field_id = field_binlog.fieldid();

        // Process each binlog
        int64_t total_row_count = 0;
        auto binlog_count = field_binlog.binlogs().size();
        binlog_info.entries_nums.reserve(binlog_count);
        binlog_info.insert_files.reserve(binlog_count);
        binlog_info.memory_sizes.reserve(binlog_count);
        for (const auto& binlog : field_binlog.binlogs()) {
            binlog_info.entries_nums.push_back(binlog.entries_num());
            binlog_info.insert_files.push_back(binlog.log_path());
            binlog_info.memory_sizes.push_back(binlog.memory_size());
            total_row_count += binlog.entries_num();
        }
        binlog_info.row_count = total_row_count;

        // Set child field ids
        binlog_info.child_field_ids.reserve(field_binlog.child_fields().size());
        for (const auto& child_field : field_binlog.child_fields()) {
            binlog_info.child_field_ids.push_back(child_field);
        }

        // Add to field_infos map
        field_data_info.field_infos[binlog_info.field_id] =
            std::move(binlog_info);
    }

    // Call LoadFieldData with the converted info
    if (!field_data_info.field_infos.empty()) {
        LoadFieldData(field_data_info, op_ctx);
    }

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::Load()");
    FillAbsentFields();

    // Update resource tracking
    UpdateResourceTracking();

    // Growing V2 loads its files eagerly. Release the expanded paths only
    // after a successful load. clear_log_path() would retain string capacity.
    if (field_data_info.storage_version == STORAGE_V2) {
        for (auto& group : *load_info_->mutable_binlog_paths()) {
            for (auto& log : *group.mutable_binlogs()) {
                if (log.logid() > 0) {
                    log.set_allocated_log_path(nullptr);
                }
            }
        }
    }
}

void
SegmentGrowingImpl::FillAbsentFields() {
    FillAbsentFieldsThrough(insert_record_.row_count());
}

void
SegmentGrowingImpl::FillAbsentFieldsThrough(int64_t row_end) {
    AssertInfo(row_end >= 0,
               "cannot fill growing fields through negative row end {}",
               row_end);
    if (row_end == 0) {
        return;
    }
    auto schema = get_schema_snapshot();
    std::unordered_set<std::string> visited_structs;
    for (auto field_id : schema->get_field_ids()) {
        auto name = GetStructNameForArrayField((*schema)[field_id]);
        if (!name || !visited_structs.insert(*name).second) {
            continue;
        }
        FieldId provider(-1);
        std::shared_ptr<StructElementOffsetsGrowing> offsets;
        for (auto sibling_id : schema->get_field_ids()) {
            if (GetStructNameForArrayField((*schema)[sibling_id]) != name ||
                !insert_record_.is_data_exist(sibling_id)) {
                continue;
            }
            auto* column = insert_record_.get_data_base(sibling_id);
            const bool loaded =
                !column->empty() ||
                (insert_record_.is_valid_data_exist(sibling_id) &&
                 !insert_record_.get_valid_data(sibling_id)->empty());
            if (!loaded) {
                continue;
            }
            provider = sibling_id;
            std::shared_lock lock(struct_element_offsets_map_mutex_);
            auto it = struct_element_offsets_map_.find(sibling_id);
            if (it != struct_element_offsets_map_.end()) {
                offsets = it->second;
            }
            break;
        }
        if (provider.get() < 0 || !offsets) {
            continue;
        }
        auto filled_rows = offsets->GetRowCount();
        if (filled_rows < row_end) {
            const auto rows = row_end;
            constexpr int64_t kLengthBatchRows = 4096;
            std::vector<int64_t> row_ids(
                std::min(kLengthBatchRows, rows - filled_rows));
            std::vector<int32_t> lengths(row_ids.size());
            milvus::OpContext op_ctx;
            for (int64_t begin = filled_rows; begin < rows;
                 begin += kLengthBatchRows) {
                const auto count = std::min(kLengthBatchRows, rows - begin);
                std::iota(row_ids.begin(), row_ids.begin() + count, begin);
                auto data =
                    bulk_subscript(&op_ctx, provider, row_ids.data(), count);
                ExtractArrayLengths(
                    *data, (*schema)[provider], count, lengths.data());
                offsets->Insert(begin, lengths.data(), count);
            }
        }
        std::unique_lock lock(struct_element_offsets_map_mutex_);
        for (auto sibling_id : schema->get_field_ids()) {
            if (GetStructNameForArrayField((*schema)[sibling_id]) == name) {
                struct_representative_fields_.erase(sibling_id);
            }
        }
        struct_representative_fields_.insert(provider);
    }
    for (const auto& [field_id, field_meta] : schema->get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }
        if (schema->is_function_output(field_id)) {
            continue;
        }
        if (IsVectorDataType(field_meta.get_data_type())) {
            // A vector field may be legally absent from the loaded data when
            // it was added after the binlogs were written: a nullable vector,
            // or an element-nullable vector array sub-field of a non-nullable
            // struct. Backfill it so that queries observe null rows instead of
            // an uninitialized column. An empty raw column alone does not mean
            // absent: once a growing interim index owns the raw vectors, the
            // column is reclaimed and later batches skip it, so ask
            // HasFieldData, which also counts validity and index-held rows.
            if (insert_record_.is_data_exist(field_id) &&
                !HasFieldData(field_id)) {
                fill_empty_field(field_meta, row_end);
                EnsureStructElementOffsetsForField(
                    field_meta, row_end, *schema);
            }
            continue;
        }
        // append_data is called according to schema before
        // so we must check data empty here
        if (insert_record_.get_data_base(field_id)->empty()) {
            fill_empty_field(field_meta, row_end);
            EnsureStructElementOffsetsForField(field_meta, row_end, *schema);
        }
    }
}

void
SegmentGrowingImpl::LoadCheckpointWithColumnLoader(
    const SchemaPtr& schema,
    const milvus_storage::api::ColumnGroups& column_groups,
    int64_t num_rows,
    milvus::OpContext* op_ctx) {
    auto loader = milvus_storage::api::ColumnLoader::create(
        std::make_shared<const milvus_storage::api::Manifest>(column_groups),
        schema->ConvertToLoonArrowSchema(/*text_lob_as_binary=*/true),
        segcore_config_.GetColumnLoaderProperties(),
        storage::MakeManifestKeyRetriever(schema->has_encryption_zone()));
    const auto unwrap = [](auto result) {
        if (!result.ok()) {
            throw milvus_storage::ToSegcoreError(result.status());
        }
        return std::move(result).ValueOrDie();
    };
    auto names = unwrap(loader->diff(nullptr)).added;
    std::erase_if(names, [&](const auto& name) {
        return !schema->has_field(schema->ResolveColumnFieldId(name));
    });
    const auto priority =
        cachinglayer::LoadAdmissionController::ResolvePriority(
            op_ctx, ToLoadSchedulingPriority(load_info_->priority()));
    folly::Executor::KeepAlive<> pool;
    if (storage::LoadAsyncReadEnabled()) {
        pool = storage::ResolveLoadExecutor({}, priority, op_ctx->sequence_id);
    } else {
        pool = folly::getKeepAliveToken(
            &ThreadPools::GetExecutor(PriorityForLoad(priority)));
    }
    const auto& token = op_ctx->cancellation_token;
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>> results(
        1);
    try {
        auto columns = unwrap(
            loader->load_async(std::move(names), token).via(pool.copy()).get());
        std::vector<folly::SemiFuture<std::pair<FieldId, FieldDataPtr>>> tasks;
        auto drain = folly::makeGuard([&] { storage::DrainFutures(tasks); });
        for (const auto& [id, column] : columns) {
            if (column.num_rows < num_rows) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Growing field {} has fewer rows than checkpoint "
                          "row count, loaded rows {}, expected rows {}",
                          id,
                          column.num_rows,
                          num_rows);
            }
            const auto field = (*schema)[FieldId(id)];
            auto chunks = unwrap(column.accessor->get_chunk_infos_async(token)
                                     .via(pool.copy())
                                     .get());
            int64_t start = 0;
            for (size_t i = 0; i < chunks->size() && start < num_rows; ++i) {
                const auto& chunk = (*chunks)[i];
                const auto rows =
                    std::min<int64_t>(chunk.number_of_rows, num_rows - start);
                if (!rows) {
                    continue;
                }
                // The accessor reads a whole chunk even for the checkpoint
                // tail. Hold its transient budget through conversion.
                const size_t bytes =
                    chunk.memory_size_available && chunk.avg_memory_size
                        ? chunk.avg_memory_size
                        : storage::LoadFieldDataReadWindowSizeBytes();
                auto lease = folly::coro::blockingWait(admission.AcquireAsync(
                    {bytes, 1}, priority, token, op_ctx->sequence_id));
                tasks.push_back(
                    column.accessor->scan_async(i, std::string{}, token)
                        .via(pool.copy())
                        .thenValue(
                            [field,
                             start,
                             rows,
                             end = static_cast<int64_t>(chunk.global_row_end),
                             unwrap,
                             lease = std::move(lease)](
                                arrow::Result<milvus_storage::api::ScanBatch>&&
                                    result) mutable {
                                auto active = std::move(lease);
                                auto scan = unwrap(std::move(result));
                                if (!scan.batch ||
                                    scan.batch->num_columns() != 1 ||
                                    scan.row_offset != start ||
                                    scan.next_row_offset != end ||
                                    scan.batch->num_rows() != end - start ||
                                    scan.batch->num_rows() < rows) {
                                    ThrowInfo(ErrorCode::DataFormatBroken,
                                              "Incomplete checkpoint batch for "
                                              "growing field {}",
                                              field.get_id().get());
                                }
                                return std::make_pair(
                                    field.get_id(),
                                    CheckpointFieldData(
                                        field, scan.batch->column(0), rows));
                            })
                        .semi());
                start += rows;
            }
        }
        // Collect in submission order before reserving any growing rows.
        for (auto& task : tasks) {
            auto [field, data] = std::move(task).get();
            results.front()[field].push_back(std::move(data));
        }
        CheckCancellation(op_ctx, id_, "Growing checkpoint conversion");
        if (manifest_sizes_complete_ && !columns.empty()) {
            reader_ = columns.begin()->second.reader;
        }
    } catch (const SegcoreError&) {
        throw;
    } catch (...) {
        throw milvus_storage::ToSegcoreError(
            milvus_storage::StatusFromException(std::current_exception()));
    }
    ApplyCheckpointFields(schema, num_rows, results, op_ctx);
}

void
SegmentGrowingImpl::LoadColumnsGroups(std::string manifest_path,
                                      milvus::OpContext* op_ctx) {
    milvus::OpContext fallback_ctx;
    op_ctx = op_ctx ? op_ctx : &fallback_ctx;
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
    LOG_INFO(
        "Loading segment {} field data with manifest {}", id_, manifest_path);
    const auto& storage_properties =
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance();
    auto column_groups = std::move(load_column_groups_);
    if (!column_groups) {
        auto properties = storage_properties.GetProperties(
            {.talon_stage = milvus::storage::kTalonStageManifest});
        auto manifest = GetLoonManifest(manifest_path, properties);
        column_groups = std::make_shared<milvus_storage::api::ColumnGroups>(
            manifest->columnGroups());
    }

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
    // Initialize LOB paths before field data is loaded so TEXT text-match
    // indexes can be built from resolved text instead of raw LOB references.
    InitTextLobPaths(manifest_path);

    const auto schema = get_schema_snapshot();
    const auto num_rows = load_info_->num_of_rows();
    const bool use_loader = segcore_config_.get_use_column_loader() &&
                            load_info_->storageversion() == STORAGE_V3 &&
                            !schema->is_external_collection();
    if (use_loader) {
        LoadCheckpointWithColumnLoader(
            schema, *column_groups, num_rows, op_ctx);
        return;
    }

    auto arrow_schema =
        schema->ConvertToLoonArrowSchema(/*text_lob_as_binary=*/true);
    auto properties = storage_properties.GetProperties(
        {.talon_stage = milvus::storage::kTalonStageLoadOpen});
    reader_ = milvus_storage::api::Reader::create(
        column_groups, arrow_schema, nullptr, properties);
    storage::SetManifestKeyRetriever(*reader_, schema->has_encryption_zone());

    // A column group whose fields were all dropped from the segment schema
    // has an empty read projection; opening it violates the reader contract
    // (ChunkReaderImpl::open rejects a group containing none of the needed
    // columns). Such a group is a legal leftover of drop semantics — skip it
    // and let compaction remove it from the manifest.
    auto schema_snapshot = schema;
    auto group_has_live_field = [&](int64_t group_index) {
        for (const auto& column : column_groups->at(group_index)->columns) {
            // An untranslatable column name is a broken manifest and throws
            // (same contract as the sealed loader).
            auto field_id = schema_snapshot->ResolveColumnFieldId(column);
            if (schema_snapshot->has_field(field_id)) {
                return true;
            }
        }
        return false;
    };

    const bool enable_async_load = storage::LoadAsyncReadEnabled();
    const auto load_priority = load_info_->priority();
    std::vector<folly::SemiFuture<
        std::unordered_map<FieldId, std::vector<FieldDataPtr>>>>
        load_group_futures;
    load_group_futures.reserve(column_groups->size());
    // Group tasks borrow this segment; finish them before propagating any error.
    auto futures_guard = folly::makeGuard(
        [&load_group_futures]() { storage::DrainFutures(load_group_futures); });
    for (int64_t i = 0; i < column_groups->size(); ++i) {
        CheckCancellation(
            op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
        if (!group_has_live_field(i)) {
            LOG_INFO(
                "skip loading column group {} of segment {}: all of its "
                "fields are dropped from the schema",
                i,
                id_);
            continue;
        }
        // Keep each bound executor alive until its group's callbacks finish.
        auto pool = ThreadPools::GetMiddleLoadExecutor(op_ctx, load_priority);
        auto async_pool = enable_async_load ? storage::ResolveLoadExecutor(
                                                  {}, op_ctx, load_priority)
                                            : folly::Executor::KeepAlive<>{};
        auto future =
            folly::via(
                std::move(pool),
                [this,
                 column_groups,
                 properties,
                 i,
                 num_rows,
                 enable_async_load,
                 load_priority,
                 op_ctx,
                 async_pool = std::move(async_pool)] {
                    auto task = LoadColumnGroup(column_groups,
                                                properties,
                                                i,
                                                num_rows,
                                                enable_async_load,
                                                load_priority,
                                                async_pool.copy(),
                                                op_ctx);
                    if (!enable_async_load) {
                        return folly::coro::blockingWait(std::move(task));
                    }
                    // The root coroutine can outlive this callback's bound executor.
                    return folly::coro::blockingWait(
                        folly::coro::co_withExecutor(
                            storage::GetDefaultAsyncLoadExecutor(),
                            std::move(task)));
                })
                .semi();
        load_group_futures.emplace_back(std::move(future));
    }

    std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>
        column_group_results;
    std::vector<std::exception_ptr> load_exceptions;
    for (auto& future : load_group_futures) {
        try {
            column_group_results.emplace_back(std::move(future).get());
        } catch (...) {
            load_exceptions.push_back(std::current_exception());
        }
    }

    // If any exceptions occurred during index loading, handle them
    if (!load_exceptions.empty()) {
        LOG_ERROR("Failed to load {} out of {} indexes for segment {}",
                  load_exceptions.size(),
                  load_group_futures.size(),
                  id_);

        // Rethrow the first exception
        std::rethrow_exception(load_exceptions[0]);
    }

    ApplyCheckpointFields(schema, num_rows, column_group_results, op_ctx);
}

void
SegmentGrowingImpl::ApplyCheckpointFields(
    const SchemaPtr& schema,
    int64_t num_rows,
    const std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>&
        column_group_results,
    milvus::OpContext* op_ctx) {
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
    const auto primary_field_id =
        schema->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(primary_field_id.get() != INVALID_FIELD_ID, "Primary key is -1");
    AssertLoadedFieldRows(
        column_group_results, primary_field_id, num_rows, "primary");
    AssertAllLoadedFieldRows(column_group_results, num_rows);
    if (num_rows > 0) {
        InitializeFunctionOutputIndexes(*schema, [&](FieldId id) {
            return GetLoadedFieldRows(column_group_results, id) >= 0;
        });
    }
    auto timestamp_rows =
        GetLoadedFieldRows(column_group_results, TimestampFieldID);
    auto row_id_rows = GetLoadedFieldRows(column_group_results, RowFieldID);

    auto reserved_offset = PreInsert(num_rows);
    if (timestamp_rows == -1 && num_rows > 0) {
        std::vector<Timestamp> timestamps(num_rows, 0);
        insert_record_.timestamps_.set_data_raw(
            reserved_offset, timestamps.data(), num_rows);
        stats_.mem_size += num_rows * sizeof(Timestamp);
    }
    if (row_id_rows == -1 && num_rows > 0) {
        std::vector<int64_t> row_ids(num_rows);
        std::iota(row_ids.begin(), row_ids.end(), reserved_offset);
        insert_record_.row_ids_.set_data_raw(
            reserved_offset, row_ids.data(), num_rows);
        stats_.mem_size += num_rows * sizeof(int64_t);
    }

    for (auto& column_group_result : column_group_results) {
        CheckCancellation(
            op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
        for (auto& [field_id, field_data] : column_group_result) {
            load_field_data_common(field_id,
                                   reserved_offset,
                                   field_data,
                                   primary_field_id,
                                   num_rows,
                                   FieldDataSource::Manifest);
            // Build geometry cache for GEOMETRY fields
            if (schema->operator[](field_id).get_data_type() ==
                    DataType::GEOMETRY &&
                segcore_config_.get_enable_geometry_cache()) {
                BuildGeometryCacheForLoad(
                    field_id, field_data, reserved_offset);
            }
        }
    }

    // Manifest bytes already include the durable prefix's validity buffers.
    const auto& manifest_sizes = load_info_->field_uncompressed_sizes();
    // A protobuf map's Abseil hash seed can differ across shared libraries.
    const std::unordered_map<int64_t, uint64_t> sizes(manifest_sizes.begin(),
                                                      manifest_sizes.end());
    for (auto field_id : schema->get_field_ids()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }
        const auto it = sizes.find(field_id.get());
        std::optional<CFieldLogicalSize> size;
        if (it != sizes.end()) {
            size = CFieldLogicalSize{it->second, 0};
        }
        RecordFieldLogicalSize(field_id, reserved_offset, num_rows, size);
    }
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
    FillAbsentFieldsThrough(reserved_offset + num_rows);
    CompleteGrowingRawRange(reserved_offset,
                            reserved_offset + num_rows,
                            /*require_index_flush=*/true);
}

folly::coro::Task<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>
SegmentGrowingImpl::LoadColumnGroup(
    const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    int64_t index,
    int64_t row_limit,
    bool enable_async_load,
    proto::common::LoadPriority load_priority,
    folly::Executor::KeepAlive<> load_executor,
    milvus::OpContext* op_ctx) {
    AssertInfo(index < column_groups->size(),
               "load column group index out of range");
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
    auto column_group = column_groups->at(index);
    LOG_INFO("Loading segment {} column group {}", id_, index);

    arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>
        chunk_reader_result;
    if (enable_async_load) {
        chunk_reader_result = co_await reader_->get_chunk_reader_async(index);
    } else {
        chunk_reader_result = reader_->get_chunk_reader(index);
    }
    if (!chunk_reader_result.ok()) {
        auto error =
            milvus_storage::ToSegcoreError(chunk_reader_result.status());
        ThrowInfo(error.get_error_code(),
                  "get chunk reader failed, segment {}, column group index "
                  "{}, error: {}",
                  get_segment_id(),
                  index,
                  error.what());
    }

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
    auto chunk_reader = std::move(chunk_reader_result.ValueOrDie());
    auto schema = get_schema_snapshot();

    AssertInfo(row_limit >= 0,
               "load column group row limit should be non-negative, got {}",
               row_limit);
    auto chunk_rows_result = chunk_reader->get_chunk_rows();
    if (!chunk_rows_result.ok()) {
        auto error = milvus_storage::ToSegcoreError(chunk_rows_result.status());
        ThrowInfo(error.get_error_code(),
                  "get chunk rows failed, segment {}, column group index {}, "
                  "error: {}",
                  get_segment_id(),
                  index,
                  error.what());
    }

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");

    auto chunk_rows = std::move(chunk_rows_result).ValueOrDie();
    std::vector<int64_t> row_groups_to_load;
    row_groups_to_load.reserve(chunk_rows.size());
    auto rows_to_read = int64_t{0};
    for (auto chunk_index = size_t{0};
         chunk_index < chunk_rows.size() && rows_to_read < row_limit;
         ++chunk_index) {
        row_groups_to_load.push_back(static_cast<int64_t>(chunk_index));
        rows_to_read += static_cast<int64_t>(chunk_rows[chunk_index]);
    }
    AssertInfo(rows_to_read >= row_limit,
               "column group {} has fewer rows than checkpoint row count, "
               "loaded rows {}, expected rows {}",
               index,
               rows_to_read,
               row_limit);

    if (row_groups_to_load.empty()) {
        co_return std::unordered_map<FieldId, std::vector<FieldDataPtr>>{};
    }

    const auto window_bytes = static_cast<size_t>(
        enable_async_load ? storage::LoadFieldDataReadWindowSizeBytes()
                          : FieldDataLoadBatchSplitTargetBytes());
    auto sizes_result = chunk_reader->get_chunk_estimated_size();
    if (!sizes_result.ok() && !sizes_result.status().IsNotImplemented()) {
        throw milvus_storage::ToSegcoreError(sizes_result.status());
    }
    std::vector<uint64_t> chunk_bytes =
        sizes_result.ok() ? std::move(sizes_result).ValueOrDie()
                          : std::vector<uint64_t>(chunk_rows.size(), 0);
    AssertInfo(chunk_bytes.size() == chunk_rows.size(),
               "growing chunk size estimates do not match row group count");
    std::vector<CellSpec> cells;
    cells.reserve(row_groups_to_load.size());
    for (const auto chunk_index : row_groups_to_load) {
        // Unknown sizes occupy a full window instead of packing unbounded rows.
        const auto bytes = chunk_bytes[chunk_index] == 0
                               ? window_bytes
                               : chunk_bytes[chunk_index];
        AssertInfo(bytes <= std::numeric_limits<int64_t>::max(),
                   "growing row group size estimate exceeds int64");
        cells.push_back(
            {chunk_index, 0, chunk_index, 1, static_cast<int64_t>(bytes)});
    }
    using FieldDataMap = std::unordered_map<FieldId, FieldDataPtr>;
    std::vector<FieldDataMap> chunk_results(cells.size());
    std::vector<int64_t> rows_per_chunk;
    rows_per_chunk.reserve(cells.size());
    auto remaining_rows = row_limit;
    for (const auto chunk_index : row_groups_to_load) {
        const auto rows =
            std::min<int64_t>(chunk_rows[chunk_index], remaining_rows);
        rows_per_chunk.push_back(rows);
        remaining_rows -= rows;
    }
    // Each callback owns one result slot; checkpoint slicing does not depend on
    // completion order. Retained FieldData is outside the transient Arrow budget.
    auto consume_cell =
        [&schema, &rows_per_chunk, &chunk_results](
            std::span<std::shared_ptr<arrow::RecordBatch>> batches,
            const CellSpec&,
            size_t request_index) {
            const auto& record_batch = batches.front();
            const auto rows_to_load = rows_per_chunk[request_index];
            AssertInfo(
                record_batch->num_rows() >= rows_to_load,
                "growing row group has fewer rows than checkpoint requires");
            auto& fields = chunk_results[request_index];
            for (auto i = 0; i < record_batch->num_columns(); ++i) {
                const auto field_id =
                    FieldId(std::stoll(record_batch->column_name(i)));
                fields.emplace(field_id,
                               CheckpointFieldData((*schema)[field_id],
                                                   record_batch->column(i),
                                                   rows_to_load));
            }
        };
    if (enable_async_load) {
        // Avoid duplicate KeepAlive destruction in a co_await aggregate temporary.
        storagev2translator::AsyncLoadPipelineOptions options;
        options.read_window_bytes = window_bytes;
        options.load_priority = load_priority;
        options.executor = std::move(load_executor);
        co_await storagev2translator::ReadCellsAsync(op_ctx,
                                                     id_,
                                                     std::move(cells),
                                                     std::move(chunk_reader),
                                                     std::move(consume_cell),
                                                     std::move(options));
    } else {
        const auto admission_priority =
            cachinglayer::LoadAdmissionController::ResolvePriority(
                op_ctx, ToLoadSchedulingPriority(load_priority));
        auto& pool =
            ThreadPools::GetExecutor(PriorityForLoad(admission_priority));
        auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
        auto read_batches = PlanCellLoadBatches(std::move(cells), window_bytes);
        std::vector<folly::SemiFuture<folly::Unit>> futures;
        futures.reserve(read_batches.size());
        // Join before destroying the reader and callback's borrowed result slots,
        // including when submission, reading, or conversion throws.
        auto drain = folly::makeGuard([&] { storage::DrainFutures(futures); });
        const auto cancel_token =
            op_ctx ? op_ctx->cancellation_token : folly::CancellationToken{};
        const auto sequence_id = op_ctx ? op_ctx->sequence_id : uint64_t{0};
        for (size_t i = 0; i < read_batches.size(); ++i) {
            CheckCancellation(
                op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
            cachinglayer::LoadAdmissionLease lease;
            try {
                lease = folly::coro::blockingWait(admission.AcquireAsync(
                    {read_batches[i].batch_loading_overhead_bytes, 1},
                    admission_priority,
                    cancel_token,
                    sequence_id));
            } catch (const folly::OperationCancelled&) {
                ThrowInfo(ErrorCode::FollyCancel,
                          "SegmentGrowingImpl::LoadColumnGroup() cancelled for "
                          "segment {}",
                          id_);
            }
            futures.emplace_back(
                folly::via(&pool, [&, i, lease = std::move(lease)]() mutable {
                    // Release at task completion, even if its future stays alive.
                    auto active_lease = std::move(lease);
                    CheckCancellation(
                        op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
                    const auto& read_batch = read_batches[i];
                    std::vector<int64_t> chunk_indices(read_batch.rg_count);
                    std::iota(chunk_indices.begin(),
                              chunk_indices.end(),
                              read_batch.rg_offset);
                    auto batches_result = chunk_reader->get_chunks(
                        chunk_indices, /*parallelism=*/1);
                    if (!batches_result.ok()) {
                        throw milvus_storage::ToSegcoreError(
                            batches_result.status());
                    }
                    auto batches = std::move(batches_result).ValueOrDie();
                    AssertInfo(
                        batches.size() == chunk_indices.size(),
                        "growing chunk reader returned unexpected batch count");
                    for (const auto& cell : read_batch.cells) {
                        CheckCancellation(
                            op_ctx,
                            id_,
                            "SegmentGrowingImpl::LoadColumnGroup()");
                        const auto offset =
                            cell.local_rg_offset - read_batch.rg_offset;
                        auto cell_batches =
                            std::span(batches).subspan(offset, cell.rg_count);
                        consume_cell(cell_batches, cell, cell.cid);
                        for (auto& batch : cell_batches) {
                            batch.reset();
                        }
                    }
                }).semi());
        }
        for (auto& future : futures) {
            std::move(future).get();
        }
    }
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
    std::unordered_map<FieldId, std::vector<FieldDataPtr>> field_data_map;
    for (auto& fields : chunk_results) {
        for (auto& [field_id, chunk] : fields) {
            auto& output = field_data_map[field_id];
            if (output.empty()) {
                output.reserve(chunk_results.size());
            }
            output.push_back(std::move(chunk));
        }
    }

    LOG_INFO("Finished loading segment {} column group {}", id_, index);
    co_return field_data_map;
}

void
SegmentGrowingImpl::fill_empty_field(const FieldMeta& field_meta,
                                     int64_t total_row_num) {
    auto field_id = field_meta.get_id();
    LOG_INFO("start fill empty field {} (data type {}) for growing segment {}",
             field_meta.get_data_type(),
             field_id.get(),
             id_);
    // append meta only needed when schema is old
    // loading old segment with new schema will have meta appended
    if (!insert_record_.is_data_exist(field_id)) {
        insert_record_.append_field_meta(
            field_id, field_meta, size_per_chunk(), mmap_descriptor_);
    }

    // Reopen publishes schema_ LAST, so an owner staging failure after this
    // fill leaves the column already backfilled while the segment still
    // reports the old schema -- the retry re-enters here for the same field.
    // A nullable vector's offset mapping is append-only and order-asserted,
    // so refill only the rows the column does not hold yet. The fill content
    // is uniform (nulls or the field's default value), so the missing suffix
    // is identical to what a full fill would write there. Inserts hold
    // sch_mutex_ shared while Reopen holds it unique, so row_count cannot
    // advance under this fill.
    auto* column = insert_record_.get_data_base(field_id);
    // Only a real mapping knows how much of the column is already filled;
    // NoOpOffsetMapping's counts carry no row information (they are 0 by
    // definition), so a column without one is refilled from 0. That refill is
    // offset-addressed and therefore idempotent, which is what keeps the retry
    // correct -- the suffix optimisation below is what a mapping buys, not
    // what correctness depends on.
    const auto& column_mapping = column->get_offset_mapping();
    int64_t filled =
        column_mapping.IsEnabled() ? column_mapping.GetTotalCount() : 0;
    AssertInfo(filled <= total_row_num,
               "field {} backfill holds {} rows, more than segment row count "
               "{} for growing segment {}",
               field_id.get(),
               filled,
               total_row_num,
               id_);
    if (filled == total_row_num) {
        LOG_INFO(
            "field {} (data type {}) already backfilled for growing segment "
            "{}, skip",
            field_id.get(),
            field_meta.get_data_type(),
            id_);
        return;
    }

    int64_t recorded_end;
    {
        std::lock_guard lock(field_usage_mutex_);
        auto it = field_usage_.find(field_id);
        if (it == field_usage_.end()) {
            FieldLogicalUsage usage;
            const auto manifest_rows = load_info_->num_of_rows();
            if (manifest_rows > 0 && !load_info_->manifest_path().empty()) {
                const bool synthesizable =
                    field_meta.is_nullable() || field_meta.default_value() ||
                    (field_meta.is_element_nullable() &&
                     GetStructNameForArrayField(field_meta).has_value());
                const auto groups = manifest_sizes_complete_ && reader_
                                        ? reader_->get_column_groups()
                                        : nullptr;
                const auto column_name = std::to_string(field_id.get());
                const bool absent =
                    groups &&
                    std::none_of(
                        groups->begin(), groups->end(), [&](const auto& group) {
                            const auto& columns = group->columns;
                            return std::find(columns.begin(),
                                             columns.end(),
                                             column_name) != columns.end();
                        });
                if (synthesizable && absent) {
                    usage.pending.emplace(
                        0,
                        FieldLogicalUsage::Range{manifest_rows,
                                                 CFieldLogicalSize{}});
                    usage.PublishThrough(get_row_count());
                } else {
                    usage.published.size.reset();
                }
            }
            it = field_usage_.emplace(field_id, std::move(usage)).first;
        }
        const auto& usage = it->second;
        recorded_end = usage.published.size
                           ? std::min(usage.RecordedEnd(), total_row_num)
                           : total_row_num;
    }
    // Manifest logical sizes can already cover an absent column. For a
    // variable-length field, track the rows counted in its payload stats.
    // Load owns the segment and Reopen excludes inserts, so this field has
    // only the prefix counted by a previous backfill attempt.
    int64_t stats_end = total_row_num;
    if (IsVariableDataType(field_meta.get_data_type())) {
        std::shared_lock lock(mutex_);
        stats_end = std::min(GetVariableFieldStatsUnlocked(field_id).rows,
                             total_row_num);
    }
    const auto visible_end = std::min(get_row_count(), total_row_num);
    // A retry may rewrite the prefix from zero after more rows arrived.
    // Split at each boundary so only the new suffix contributes to stats.
    int64_t ends[] = {recorded_end, visible_end, stats_end, total_row_num};
    std::sort(std::begin(ends), std::end(ends));
    for (auto end : ends) {
        if (filled < end) {
            FillEmptyFieldRange(field_meta,
                                filled,
                                end,
                                total_row_num,
                                filled >= recorded_end,
                                filled >= stats_end);
            filled = end;
        }
    }
    LOG_INFO("fill empty field {} (data type {}) for growing segment {} done",
             field_meta.get_data_type(),
             field_id.get(),
             id_);
}

void
SegmentGrowingImpl::FillEmptyFieldRange(const FieldMeta& field_meta,
                                        int64_t filled,
                                        int64_t total_row_num,
                                        int64_t backfill_end,
                                        bool record_size,
                                        bool record_stats) {
    const auto field_id = field_meta.get_id();
    auto* column = insert_record_.get_data_base(field_id);
    const auto missing = total_row_num - filled;
    int64_t field_bytes = 0;
    if (field_meta.get_data_type() == DataType::TEXT) {
        auto* spillover = GetTextLobSpillover(field_id);
        AssertInfo(spillover != nullptr,
                   "TEXT field {} has no local spillover",
                   field_id.get());
        std::vector<std::string> refs;
        auto* text_column =
            dynamic_cast<ConcurrentVector<std::string>*>(column);
        AssertInfo(text_column != nullptr,
                   "TEXT field {} must use string storage",
                   field_id.get());

        const bool has_default = field_meta.default_value().has_value();
        AssertInfo(has_default || field_meta.is_nullable(),
                   "new non-nullable TEXT field {} has no default",
                   field_id.get());
        const std::string value =
            has_default ? field_meta.default_value()->string_data()
                        : std::string();
        field_bytes = missing * static_cast<int64_t>(value.size());
        const auto batch_rows = std::min<int64_t>(
            segcore_config_.get_chunk_rows(), kTextLobIndexBuildBatchSize);
        AssertInfo(batch_rows > 0, "TEXT backfill batch size must be positive");
        for (int64_t offset = filled; offset < total_row_num;
             offset += batch_rows) {
            const auto count =
                std::min<int64_t>(batch_rows, total_row_num - offset);
            // Keep both protobuf/default materialization and encoded refs
            // bounded. A long TEXT default must not be copied once per segment
            // before spillover encoding starts.
            auto batch_data = bulk_subscript_not_exist_field(field_meta, count);
            if (insert_record_.is_valid_data_exist(field_id)) {
                insert_record_.get_valid_data(field_id)->set_data_raw(
                    offset, count, batch_data.get(), field_meta);
            }
            refs.clear();
            refs.reserve(static_cast<size_t>(count));
            for (int64_t i = 0; i < count; ++i) {
                refs.push_back(
                    spillover->WriteAndEncode(value.data(), value.size()));
            }
            text_column->set_data_raw(offset, refs.data(), count);
            if (record_size) {
                RecordFieldLogicalSize(
                    field_id,
                    offset,
                    count,
                    CFieldLogicalSize{count * value.size(),
                                      RowValidityBits(field_meta, count)});
            }
        }
    } else {
        std::shared_ptr<StructElementOffsetsGrowing> struct_offsets;
        FieldId struct_provider(-1);
        if (auto name = field_meta.is_element_nullable()
                            ? GetStructNameForArrayField(field_meta)
                            : std::nullopt) {
            auto schema = get_schema_snapshot();
            std::shared_lock lock(struct_element_offsets_map_mutex_);
            for (auto sibling_id : schema->get_field_ids()) {
                if (sibling_id == field_id ||
                    GetStructNameForArrayField((*schema)[sibling_id]) != name) {
                    continue;
                }
                auto it = struct_element_offsets_map_.find(sibling_id);
                if (it != struct_element_offsets_map_.end() &&
                    it->second->GetRowCount() >= backfill_end) {
                    struct_offsets = it->second;
                    struct_provider = sibling_id;
                    break;
                }
            }
        }
        std::unique_ptr<DataArray> data;
        if (struct_offsets) {
            std::vector<int32_t> starts(missing + 1);
            struct_offsets->CopyRowElementStarts(
                filled, missing, starts.data());
            std::vector<int32_t> lengths(missing);
            for (int64_t i = 0; i < missing; ++i) {
                lengths[i] = starts[i + 1] - starts[i];
            }
            std::unique_ptr<bool[]> validity;
            if (field_meta.is_nullable()) {
                AssertInfo(insert_record_.is_valid_data_exist(struct_provider),
                           "struct provider {} has no row validity",
                           struct_provider.get());
                validity = std::make_unique<bool[]>(missing);
                insert_record_.get_valid_data(struct_provider)
                    ->bulk_is_valid_range(filled, missing, validity.get());
            }
            data = CreateNullStructSubFieldDataArray(
                field_meta, lengths.data(), missing, [&](int64_t i) {
                    return !validity || validity[i];
                });
        } else {
            // No sibling holds rows: the growing segment predates the struct.
            // A growing segment created after the struct stores its original
            // sub-fields, and the drop rule keeps one of them in the schema
            // (schemautil.CheckStructKeepsOriginalSubField), so the rows here
            // are null struct rows. Unlike a sealed segment there is no stored
            // field set to check. The column and interim index of a dropped
            // sub-field are not released right away: inserts after the drop
            // no longer write or feed them, and both are freed with the
            // growing segment.
            data = bulk_subscript_not_exist_field(field_meta, missing);
        }
        if (record_stats) {
            field_bytes =
                GetRawDataSizeOfDataArray(data.get(), field_meta, missing);
        }
        FieldLogicalUsage::Ranges measurement;
        if (record_size) {
            measurement.emplace(
                filled,
                FieldLogicalUsage::Range{
                    total_row_num,
                    MeasureInsertField(*data, field_meta, missing)});
        }
        if (insert_record_.is_valid_data_exist(field_id)) {
            // Offset-addressed write: idempotent when `filled` is 0 for a
            // non-mapping column being refilled, unlike the appending overload,
            // which would double the validity length on a Reopen retry.
            //
            // This is one of the two rewrites ThreadSafeValidData's contract
            // permits (see the borrow discussion on the class in
            // ConcurrentVector.h). It is safe only because Reopen holds
            // sch_mutex_ unique and publishes schema_ last, so no reader can
            // name this field yet, let alone hold a get_chunk_data() borrow
            // into it. Anything that changes when Reopen publishes -- or that
            // lets a reader reach a not-yet-published field -- invalidates
            // that argument and this call with it.
            insert_record_.get_valid_data(field_id)->set_data_raw(
                filled, missing, data.get(), field_meta);
        }
        column->set_data_raw(filled, missing, data.get(), field_meta);

        // Backfilled GEOMETRY rows must reach the cache too. Once ANY cache entry
        // exists for a field, the filter path takes the cache branch exclusively
        // (GISFunctionFilterExpr's cache lookup), and a newly added field has no
        // growing R-Tree because Reopen does not rebuild indexing_record_. So if
        // these rows were left out, the first insert would create the cache and
        // write only at its own absolute offsets, leaving [filled, total_row_num)
        // as default-invalid gaps -- every backfilled row would then read as
        // nullptr and be judged non-matching, silently dropping rows that the
        // default geometry should match (or flipping to false positives under a
        // negated predicate), while the same query is correct with the cache
        // disabled.
        //
        // The write is addressed at `filled`, not 0, for the same reason the two
        // column writes above are: `data` holds only the `missing` suffix, so the
        // rows it carries belong at absolute offsets [filled, total_row_num).
        // Passing (0, total_row_num) here would both re-address the suffix onto
        // the already-filled prefix and read total_row_num rows out of a payload
        // that only has `missing` of them.
        if (field_meta.get_data_type() == DataType::GEOMETRY &&
            segcore_config_.get_enable_geometry_cache() && missing > 0) {
            BuildGeometryCacheForInsert(field_id, data.get(), filled, missing);
        }
        if (!measurement.empty()) {
            std::lock_guard lock(field_usage_mutex_);
            auto& usage = field_usage_.at(field_id);
            if (usage.published.size && filled >= usage.published.end) {
                usage.pending.merge(measurement);
                usage.PublishThrough(get_row_count());
            }
        }
    }
    if (record_stats) {
        // NULL rows count toward the average even when their payload is empty.
        set_field_avg_size(field_meta, missing, field_bytes);
        stats_.mem_size += field_bytes;
    }
}

void
SegmentGrowingImpl::EnsureStructElementOffsetsForField(
    const FieldMeta& field_meta, int64_t row_count) {
    auto schema = get_schema_snapshot();
    EnsureStructElementOffsetsForField(field_meta, row_count, *schema);
}

void
SegmentGrowingImpl::EnsureStructElementOffsetsForField(
    const FieldMeta& field_meta, int64_t row_count, const Schema& schema) {
    auto struct_name = GetStructNameForArrayField(field_meta);
    if (!struct_name.has_value()) {
        return;
    }

    std::unique_lock lock(struct_element_offsets_map_mutex_);

    std::shared_ptr<StructElementOffsetsGrowing> struct_element_offsets;
    FieldId representative = field_meta.get_id();
    bool first_child = true;
    for (auto field_id : schema.get_field_ids()) {
        auto existing_struct_name =
            GetStructNameForArrayField(schema[field_id]);
        if (existing_struct_name != struct_name) {
            continue;
        }
        if (first_child) {
            representative = field_id;
            first_child = false;
        }
        auto it = struct_element_offsets_map_.find(field_id);
        if (it != struct_element_offsets_map_.end()) {
            struct_element_offsets = it->second;
            break;
        }
    }

    if (!struct_element_offsets) {
        struct_element_offsets =
            std::make_shared<StructElementOffsetsGrowing>();
        struct_representative_fields_.insert(representative);
    }

    auto current_row_count = struct_element_offsets->GetRowCount();
    AssertInfo(current_row_count <= row_count,
               "struct element offsets row count {} exceeds segment row count "
               "{} for field {}",
               current_row_count,
               row_count,
               field_meta.get_id().get());
    if (current_row_count < row_count) {
        auto missing_row_count = row_count - current_row_count;
        std::vector<int32_t> empty_lengths(missing_row_count, 0);
        struct_element_offsets->Insert(
            current_row_count, empty_lengths.data(), missing_row_count);
    }

    struct_element_offsets_map_[field_meta.get_id()] = struct_element_offsets;
}

void
SegmentGrowingImpl::BuildGeometryCacheForInsert(FieldId field_id,
                                                const DataArray* data_array,
                                                int64_t reserved_offset,
                                                int64_t num_rows) {
    // Rows are written at their reserved ABSOLUTE offsets
    // (SimpleGeometryCache::AppendDataAt), matching how readers address the
    // cache (GetByOffset) and how the R-Tree index path's AddGeometry
    // works. This makes the write idempotent: a batch retried after a
    // mid-batch retriable failure (e.g. a transient GEOS allocation throw)
    // addresses its own slots instead of re-appending after the partial
    // prefix and shifting every later row to the wrong offset (the slots it
    // already published are simply skipped -- first writer wins). It also
    // removes the old tail-append ORDERING DEPENDENCY on strictly serialized,
    // in-order Insert() batches.
    try {
        // Get geometry cache for this segment+field
        auto geometry_cache =
            milvus::exec::SimpleGeometryCacheManager::Instance()
                .GetOrCreateCache(
                    segment_instance_uid(), get_segment_id(), field_id);

        // Process geometry data from DataArray
        const auto& geometry_data = data_array->scalars().geometry_data();
        const auto& valid_data = GetFieldDataRowValidData(*data_array);

        AssertInfo(geometry_data.data_size() == num_rows,
                   "geometry payload size {} must match cache append size {}",
                   geometry_data.data_size(),
                   num_rows);
        AssertInfo(valid_data.empty() || valid_data.size() == num_rows,
                   "geometry valid_data size {} must be empty or match cache "
                   "append size {}",
                   valid_data.size(),
                   num_rows);

        for (int64_t i = 0; i < num_rows; ++i) {
            bool is_valid = valid_data.empty() || valid_data[i];
            if (is_valid) {
                // Valid geometry data
                const auto& wkb_data = geometry_data.data(i);
                geometry_cache->AppendDataAt(
                    reserved_offset + i, wkb_data.data(), wkb_data.size());
            } else {
                // Null/invalid geometry
                geometry_cache->AppendDataAt(reserved_offset + i, nullptr, 0);
            }
        }

        LOG_INFO(
            "Successfully appended {} geometries to cache for growing "
            "segment "
            "{} field {}",
            num_rows,
            get_segment_id(),
            field_id.get());

    } catch (const SegcoreError&) {
        // Already typed (e.g. a retriable MemAllocateFailed from a transient
        // GEOS allocation failure) -- rethrow as-is; re-wrapping would collapse
        // the code into a non-retriable UnexpectedError.
        throw;
    } catch (const std::bad_alloc&) {
        // Container/std allocation OOM (e.g. the cache's geometries_.resize)
        // is the same transient resource failure as a GEOS allocation failure
        // and must stay retriable -- the generic handler below would collapse
        // it into a non-retriable UnexpectedError.
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "out of memory building geometry cache for growing segment "
                  "{} field {} insert",
                  get_segment_id(),
                  field_id.get());
    } catch (const std::exception& e) {
        ThrowInfo(UnexpectedError,
                  "Failed to build geometry cache for growing segment {} field "
                  "{} insert: {}",
                  get_segment_id(),
                  field_id.get(),
                  e.what());
    }
}

void
SegmentGrowingImpl::BuildGeometryCacheForLoad(
    FieldId field_id,
    const std::vector<FieldDataPtr>& field_data,
    int64_t reserved_offset) {
    try {
        // Get geometry cache for this segment+field
        auto geometry_cache =
            milvus::exec::SimpleGeometryCacheManager::Instance()
                .GetOrCreateCache(
                    segment_instance_uid(), get_segment_id(), field_id);

        // Process each field data chunk, writing rows at their reserved
        // absolute offsets so a retried load lands on the same slots (see
        // BuildGeometryCacheForInsert).
        int64_t absolute_offset = reserved_offset;
        for (const auto& data : field_data) {
            auto num_rows = data->get_num_rows();

            for (int64_t i = 0; i < num_rows; ++i, ++absolute_offset) {
                if (data->is_valid(i)) {
                    // Valid geometry data
                    auto wkb_data =
                        static_cast<const std::string*>(data->RawValue(i));
                    geometry_cache->AppendDataAt(
                        absolute_offset, wkb_data->data(), wkb_data->size());
                } else {
                    // Null/invalid geometry
                    geometry_cache->AppendDataAt(absolute_offset, nullptr, 0);
                }
            }
        }

        size_t total_rows = 0;
        for (const auto& data : field_data) {
            total_rows += data->get_num_rows();
        }

        LOG_INFO(
            "Successfully loaded {} geometries to cache for growing "
            "segment {} "
            "field {}",
            total_rows,
            get_segment_id(),
            field_id.get());

    } catch (const SegcoreError&) {
        // Already typed -- rethrow as-is to keep the code (see the insert-path
        // catch above).
        throw;
    } catch (const std::bad_alloc&) {
        // Container/std allocation OOM stays retriable (see the insert-path
        // catch above).
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "out of memory building geometry cache for growing segment "
                  "{} field {} load",
                  get_segment_id(),
                  field_id.get());
    } catch (const std::exception& e) {
        ThrowInfo(UnexpectedError,
                  "Failed to build geometry cache for growing segment {} field "
                  "{} load: {}",
                  get_segment_id(),
                  field_id.get(),
                  e.what());
    }
}

SegmentGrowingImpl::ValidResult
SegmentGrowingImpl::FilterVectorValidOffsets(milvus::OpContext* op_ctx,
                                             FieldId field_id,
                                             const int64_t* seg_offsets,
                                             int64_t count) const {
    AssertInfo(count >= 0, "Vector offset count must be nonnegative");
    ValidResult result;
    result.valid_data = std::make_unique<bool[]>(count);
    result.valid_logical_offsets.reserve(count);

    // Insert/Load maintain this bitmap even after a raw-owning index takes
    // over and the raw chunks are reclaimed. Filtering must not depend on
    // index state or change the coordinate space of the offsets it returns.
    const auto valid_data = insert_record_.get_valid_data(field_id);
    valid_data->bulk_is_valid(seg_offsets, count, result.valid_data.get());
    for (int64_t i = 0; i < count; ++i) {
        if (result.valid_data[i]) {
            result.valid_logical_offsets.push_back(seg_offsets[i]);
        }
    }
    result.valid_count = result.valid_logical_offsets.size();
    return result;
}

}  // namespace milvus::segcore
