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

#include "segcore/Utils.h"
#include "segcore/default_fs.h"

#include <cxxabi.h>
#include <folly/ExceptionWrapper.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <exception>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <variant>
#include <vector>

#include "cachinglayer/Manager.h"
#include "cachinglayer/Translator.h"
#include "common/Channel.h"
#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/FieldMeta.h"
#include "common/JsonCastFunction.h"
#include "common/JsonCastType.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "folly/FBVector.h"
#include "glog/logging.h"
#include "google/protobuf/descriptor.h"
#include "index/IndexTypeAdapter.h"
#include "index/Families.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/ParamUtils.h"
#include "index/Utils.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "knowhere/sparse_utils.h"
#include "log/Log.h"
#include "milvus-storage/filesystem/fs.h"
#include "nlohmann/json.hpp"
#include "pb/schema.pb.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/SegmentInterface.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/Types.h"
#include "segcore/indexing/SealedIndexLoader.h"
#include "storage/ChunkManager.h"
#include "storage/DataCodec.h"
#include "storage/FileManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::segcore {

namespace {

void
InitEmptyVectorArrayRow(proto::schema::VectorField* row,
                        DataType element_type) {
    switch (element_type) {
        case DataType::VECTOR_FLOAT: {
            row->mutable_float_vector();
            break;
        }
        case DataType::VECTOR_BINARY: {
            row->mutable_binary_vector();
            break;
        }
        case DataType::VECTOR_FLOAT16: {
            row->mutable_float16_vector();
            break;
        }
        case DataType::VECTOR_BFLOAT16: {
            row->mutable_bfloat16_vector();
            break;
        }
        case DataType::VECTOR_INT8: {
            row->mutable_int8_vector();
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      "unsupported ArrayOfVector element type {}",
                      element_type);
        }
    }
}

// Keep the existing ARRAY resource-estimation contract: count leaf payload,
// but not protobuf wire bytes or container metadata.
int64_t
GetArrayLeafRawDataSize(
    const google::protobuf::RepeatedPtrField<ScalarFieldProto>& rows,
    DataType element_type,
    bool native_width = false) {
    int64_t result = 0;
    switch (element_type) {
        case DataType::BOOL:
            for (const auto& row : rows) {
                result += row.bool_data().data_size() * sizeof(bool);
            }
            break;
        case DataType::INT8:
            for (const auto& row : rows) {
                result += row.int_data().data_size() *
                          (native_width ? sizeof(int8_t) : sizeof(int));
            }
            break;
        case DataType::INT16:
            for (const auto& row : rows) {
                result += row.int_data().data_size() *
                          (native_width ? sizeof(int16_t) : sizeof(int));
            }
            break;
        case DataType::INT32:
            for (const auto& row : rows) {
                result += row.int_data().data_size() * sizeof(int);
            }
            break;
        case DataType::INT64:
            for (const auto& row : rows) {
                result += row.long_data().data_size() * sizeof(int64_t);
            }
            break;
        case DataType::FLOAT:
            for (const auto& row : rows) {
                result += row.float_data().data_size() * sizeof(float);
            }
            break;
        case DataType::DOUBLE:
            for (const auto& row : rows) {
                result += row.double_data().data_size() * sizeof(double);
            }
            break;
        case DataType::TIMESTAMPTZ:
            for (const auto& row : rows) {
                result += row.timestamptz_data().data_size() * sizeof(int64_t);
            }
            break;
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::TEXT:
            for (const auto& row : rows) {
                for (const auto& value : row.string_data().data()) {
                    result += value.size();
                }
            }
            break;
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported element type {} for array",
                      element_type);
    }
    return result;
}

int64_t
GetNestedArrayRawDataSize(
    const google::protobuf::RepeatedPtrField<ScalarFieldProto>& rows,
    const proto::schema::TypeSchema& type_schema) {
    const auto offsets_size = (rows.size() + 1) * sizeof(ArrayOffset);
    int64_t result = static_cast<int64_t>(offsets_size);
    const auto& element_schema = type_schema.array_element();
    if (element_schema.has_leaf_type()) {
        return result + GetArrayLeafRawDataSize(
                            rows,
                            static_cast<DataType>(element_schema.leaf_type()),
                            true);
    }

    for (const auto& row : rows) {
        if (row.data_case() != ScalarFieldProto::DATA_NOT_SET) {
            result += GetNestedArrayRawDataSize(row.array_data().data(),
                                                element_schema);
        }
    }
    return result;
}

}  // namespace

void
// Takes a non-const DataArray& because VARCHAR strings are moved (not copied)
// into the PkType variant vector. Callers must ensure the DataArray is
// discarded after this call — the VARCHAR fields will be in a moved-from state.
ParsePksFromFieldData(std::vector<PkType>& pks, DataArray& data) {
    auto data_type = static_cast<DataType>(data.type());
    switch (data_type) {
        case DataType::INT64: {
            auto source_data = reinterpret_cast<const int64_t*>(
                data.scalars().long_data().data().data());
            std::copy_n(source_data, pks.size(), pks.data());
            break;
        }
        case DataType::VARCHAR: {
            auto* src_data =
                data.mutable_scalars()->mutable_string_data()->mutable_data();
            for (size_t i = 0; i < pks.size(); i++) {
                pks[i] = std::move(*src_data->Mutable(i));
            }
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported PK {}", data_type));
        }
    }
}

void
ParsePksFromFieldData(DataType data_type,
                      std::vector<PkType>& pks,
                      const std::vector<FieldDataPtr>& datas) {
    int64_t offset = 0;

    for (auto& field_data : datas) {
        AssertInfo(data_type == field_data->get_data_type(),
                   "inconsistent data type when parse pk from field data");
        int64_t row_count = field_data->get_num_rows();
        switch (data_type) {
            case DataType::INT64: {
                std::copy_n(static_cast<const int64_t*>(field_data->Data()),
                            row_count,
                            pks.data() + offset);
                break;
            }
            case DataType::VARCHAR: {
                std::copy_n(static_cast<const std::string*>(field_data->Data()),
                            row_count,
                            pks.data() + offset);
                break;
            }
            default: {
                ThrowInfo(DataTypeInvalid,
                          fmt::format("unsupported PK {}", data_type));
            }
        }
        offset += row_count;
    }
}

void
ParsePksFromIDs(std::vector<PkType>& pks,
                DataType data_type,
                const IdArray& data) {
    switch (data_type) {
        case DataType::INT64: {
            auto source_data =
                reinterpret_cast<const int64_t*>(data.int_id().data().data());
            std::copy_n(source_data, pks.size(), pks.data());
            break;
        }
        case DataType::VARCHAR: {
            auto& source_data = data.str_id().data();
            std::copy(source_data.begin(), source_data.end(), pks.begin());
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported PK {}", data_type));
        }
    }
}

std::optional<PkType>
LookupSegmentPk(const SegmentInternalInterface& segment,
                FieldId pk_field_id,
                int64_t offset,
                milvus::OpContext* op_context,
                SearchResult& search_result) {
    if (offset < 0) {
        return std::nullopt;
    }
    CheckCancellation(op_context,
                      segment.get_segment_id(),
                      pk_field_id.get(),
                      "SearchIteratorV2TiePk");
    milvus::OpContext local_ctx;
    local_ctx.runtime_load_priority = milvus::proto::common::LoadPriority::HIGH;
    if (op_context != nullptr) {
        local_ctx.cancellation_token = op_context->cancellation_token;
        local_ctx.runtime_load_priority =
            op_context->runtime_load_priority.value_or(
                milvus::proto::common::LoadPriority::HIGH);
    }
    auto field_data =
        segment.bulk_subscript(&local_ctx, pk_field_id, &offset, 1);
    const auto cold_bytes = local_ctx.storage_usage.scanned_cold_bytes.load();
    const auto total_bytes = local_ctx.storage_usage.scanned_total_bytes.load();
    if (op_context != nullptr) {
        op_context->storage_usage.scanned_cold_bytes.fetch_add(cold_bytes);
        op_context->storage_usage.scanned_total_bytes.fetch_add(total_bytes);
    }
    search_result.search_storage_cost_.scanned_remote_bytes += cold_bytes;
    search_result.search_storage_cost_.scanned_total_bytes += total_bytes;
    if (field_data == nullptr) {
        return std::nullopt;
    }
    std::vector<PkType> pks(1);
    ParsePksFromFieldData(pks, *field_data);
    return pks[0];
}

int64_t
GetSizeOfIdArray(const IdArray& data) {
    if (data.has_int_id()) {
        return data.int_id().data_size();
    }

    if (data.has_str_id()) {
        return data.str_id().data_size();
    }

    ThrowInfo(DataTypeInvalid,
              fmt::format("unsupported id {}", data.descriptor()->name()));
}

int64_t
GetRawDataSizeOfDataArray(const DataArray* data,
                          const FieldMeta& field_meta,
                          int64_t num_rows) {
    int64_t result = 0;
    auto data_type = field_meta.get_data_type();
    if (!IsVariableDataType(data_type)) {
        result = field_meta.get_sizeof() * num_rows;
    } else {
        switch (data_type) {
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT: {
                auto& string_data = FIELD_DATA(data, string);
                for (auto& str : string_data) {
                    result += str.size();
                }
                break;
            }
            case DataType::JSON: {
                auto& json_data = FIELD_DATA(data, json);
                for (auto& json_bytes : json_data) {
                    result += json_bytes.size();
                }
                break;
            }
            case DataType::GEOMETRY: {
                auto& geometry_data = FIELD_DATA(data, geometry);
                for (auto& geometry_bytes : geometry_data) {
                    result += geometry_bytes.size();
                }
                break;
            }
            case DataType::ARRAY: {
                auto& array_data = FIELD_DATA(data, array);
                if (field_meta.is_nested_array()) {
                    result += GetNestedArrayRawDataSize(
                        array_data, field_meta.get_array_type_schema());
                } else {
                    result += GetArrayLeafRawDataSize(
                        array_data,
                        field_meta.get_element_type(),
                        field_meta.is_native_list_array());
                }
                break;
            }
            case DataType::VECTOR_SPARSE_U32_F32: {
                // TODO(SPARSE, size)
                result += data->vectors().sparse_float_vector().ByteSizeLong();
                break;
            }
            case DataType::VECTOR_ARRAY: {
                auto& obj = data->vectors().vector_array().data();
                switch (field_meta.get_element_type()) {
                    case DataType::VECTOR_FLOAT: {
                        for (auto& e : obj) {
                            result += e.float_vector().ByteSizeLong();
                        }
                        break;
                    }
                    case DataType::VECTOR_FLOAT16: {
                        for (auto& e : obj) {
                            result += e.float16_vector().size();
                        }
                        break;
                    }
                    case DataType::VECTOR_BFLOAT16: {
                        for (auto& e : obj) {
                            result += e.bfloat16_vector().size();
                        }
                        break;
                    }
                    case DataType::VECTOR_INT8: {
                        for (auto& e : obj) {
                            result += e.int8_vector().size();
                        }
                        break;
                    }
                    case DataType::VECTOR_BINARY: {
                        for (auto& e : obj) {
                            result += e.binary_vector().size();
                        }
                        break;
                    }
                    default: {
                        ThrowInfo(NotImplemented,
                                  fmt::format("not implemented vector type {}",
                                              field_meta.get_element_type()));
                    }
                }
                break;
            }
            default: {
                ThrowInfo(
                    DataTypeInvalid,
                    fmt::format("unsupported variable datatype {}", data_type));
            }
        }
    }

    return result;
}

// Note: this is temporary solution.
// modify bulk script implement to make process more clear

std::unique_ptr<DataArray>
CreateEmptyScalarDataArray(int64_t count, const FieldMeta& field_meta) {
    auto data_type = field_meta.get_data_type();
    auto data_array = std::make_unique<DataArray>();
    data_array->set_field_id(field_meta.get_id().get());
    data_array->set_type(static_cast<milvus::proto::schema::DataType>(
        field_meta.get_data_type()));

    auto scalar_array = data_array->mutable_scalars();
    SetUpScalarFieldData(
        scalar_array, data_type, field_meta.get_element_type(), count);
    if (field_meta.is_nullable()) {
        scalar_array->mutable_valid_data()->Resize(count, false);
    }
    return data_array;
}

std::unique_ptr<DataArray>
CreateNullStructSubFieldDataArray(
    const FieldMeta& field_meta,
    const int32_t* lengths,
    int64_t count,
    const std::function<bool(int64_t)>& row_valid) {
    AssertInfo(field_meta.is_native_list_array(),
               "struct sub-field {} must be a native list",
               field_meta.get_id().get());
    // Rows are dense and match what reading a stored column of this sub-field
    // returns (ColumnarArrayChunk::output_data, VectorArray::output_data,
    // CreateEmptyVectorDataArray): every row has an entry, a null struct row
    // is an empty placeholder whose row validity is false, and a valid row
    // holds lengths[i] null elements.
    auto result = std::make_unique<DataArray>();
    result->set_field_id(field_meta.get_id().get());
    result->set_type(
        static_cast<proto::schema::DataType>(field_meta.get_data_type()));
    auto check_row = [&](int64_t i, bool valid) {
        AssertInfo(
            lengths[i] >= 0, "struct sub-field row {} has negative length", i);
        AssertInfo(field_meta.is_nullable() || valid,
                   "non-nullable struct sub-field has null row {}",
                   i);
        AssertInfo(valid || lengths[i] == 0,
                   "null struct row {} has {} elements",
                   i,
                   lengths[i]);
    };
    if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
        auto* vectors = result->mutable_vectors();
        vectors->set_dim(field_meta.get_dim());
        auto* rows = vectors->mutable_vector_array();
        rows->set_dim(field_meta.get_dim());
        rows->set_element_type(static_cast<proto::schema::DataType>(
            field_meta.get_element_type()));
        rows->mutable_data()->Reserve(count);
        for (int64_t i = 0; i < count; ++i) {
            const bool valid = row_valid(i);
            check_row(i, valid);
            if (field_meta.is_nullable()) {
                vectors->add_valid_data(valid);
            }
            // A null element has no physical vector, so every row is an
            // empty typed payload; a valid row carries its logical length in
            // valid_data.
            auto* row = rows->add_data();
            row->set_dim(field_meta.get_dim());
            InitEmptyVectorArrayRow(row, field_meta.get_element_type());
            if (valid) {
                row->mutable_valid_data()->Resize(lengths[i], false);
            }
        }
    } else {
        auto* scalars = result->mutable_scalars();
        auto* rows = scalars->mutable_array_data();
        rows->set_element_type(static_cast<proto::schema::DataType>(
            field_meta.get_element_type()));
        rows->mutable_data()->Reserve(count);
        for (int64_t i = 0; i < count; ++i) {
            const bool valid = row_valid(i);
            check_row(i, valid);
            if (field_meta.is_nullable()) {
                scalars->add_valid_data(valid);
            }
            // A null struct row stays an unset ScalarField.
            auto* row = rows->add_data();
            if (!valid) {
                continue;
            }
            if (field_meta.is_nested_array()) {
                // A null inner Array is an empty ScalarField of the leaf type.
                auto leaf_type =
                    static_cast<DataType>(field_meta.get_array_type_schema()
                                              .array_element()
                                              .array_element()
                                              .leaf_type());
                auto* inner_arrays = row->mutable_array_data();
                inner_arrays->set_element_type(
                    static_cast<proto::schema::DataType>(leaf_type));
                inner_arrays->mutable_data()->Reserve(lengths[i]);
                for (int32_t j = 0; j < lengths[i]; ++j) {
                    auto* inner = inner_arrays->add_data();
                    SetUpScalarFieldData(inner, leaf_type, leaf_type, 0);
                }
            } else {
                // A null scalar element is a zero value.
                auto* typed_row = row;
                SetUpScalarFieldData(typed_row,
                                     field_meta.get_element_type(),
                                     field_meta.get_element_type(),
                                     lengths[i]);
            }
            row->mutable_valid_data()->Resize(lengths[i], false);
        }
    }
    return result;
}

void
CreateScalarDataArray(DataArray& data_array,
                      int64_t count,
                      DataType data_type,
                      DataType element_type,
                      bool nullable) {
    data_array.set_type(
        static_cast<milvus::proto::schema::DataType>(data_type));
    auto scalar_array = data_array.mutable_scalars();
    SetUpScalarFieldData(scalar_array, data_type, element_type, count);
    if (nullable) {
        scalar_array->mutable_valid_data()->Resize(count, false);
    }
}

void
SetUpScalarFieldData(milvus::proto::schema::ScalarField*& scalar_array,
                     DataType data_type,
                     DataType element_type,
                     int64_t count) {
    switch (data_type) {
        case DataType::BOOL: {
            auto obj = scalar_array->mutable_bool_data();
            obj->mutable_data()->Resize(count, false);
            break;
        }
        case DataType::INT8: {
            auto obj = scalar_array->mutable_int_data();
            obj->mutable_data()->Resize(count, 0);
            break;
        }
        case DataType::INT16: {
            auto obj = scalar_array->mutable_int_data();
            obj->mutable_data()->Resize(count, 0);
            break;
        }
        case DataType::INT32: {
            auto obj = scalar_array->mutable_int_data();
            obj->mutable_data()->Resize(count, 0);
            break;
        }
        case DataType::INT64: {
            auto obj = scalar_array->mutable_long_data();
            obj->mutable_data()->Resize(count, 0);
            break;
        }
        case DataType::FLOAT: {
            auto obj = scalar_array->mutable_float_data();
            obj->mutable_data()->Resize(count, 0);
            break;
        }
        case DataType::DOUBLE: {
            auto obj = scalar_array->mutable_double_data();
            obj->mutable_data()->Resize(count, 0);
            break;
        }
        case DataType::TIMESTAMPTZ: {
            auto obj = scalar_array->mutable_timestamptz_data();
            obj->mutable_data()->Resize(count, 0);
            break;
        }
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::TEXT: {
            auto obj = scalar_array->mutable_string_data();
            obj->mutable_data()->Reserve(count);
            for (auto i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = std::string();
            }
            break;
        }
        case DataType::JSON: {
            auto obj = scalar_array->mutable_json_data();
            obj->mutable_data()->Reserve(count);
            for (int i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = std::string();
            }
            break;
        }
        case DataType::GEOMETRY: {
            auto obj = scalar_array->mutable_geometry_data();
            obj->mutable_data()->Reserve(count);
            for (int i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = std::string();
            }
            break;
        }
        case DataType::ARRAY: {
            auto obj = scalar_array->mutable_array_data();
            obj->mutable_data()->Reserve(count);
            obj->set_element_type(
                static_cast<milvus::proto::schema::DataType>(element_type));
            for (int i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = proto::schema::ScalarField();
            }
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported datatype {}", data_type));
        }
    }
}

std::unique_ptr<DataArray>
CreateEmptyVectorDataArray(int64_t count, const FieldMeta& field_meta) {
    auto data_type = field_meta.get_data_type();
    auto data_array = std::make_unique<DataArray>();
    data_array->set_field_id(field_meta.get_id().get());
    data_array->set_type(static_cast<milvus::proto::schema::DataType>(
        field_meta.get_data_type()));

    auto vector_array = data_array->mutable_vectors();
    auto dim = 0;
    if (data_type != DataType::VECTOR_SPARSE_U32_F32) {
        dim = field_meta.get_dim();
        vector_array->set_dim(dim);
    }
    switch (data_type) {
        case DataType::VECTOR_FLOAT: {
            auto length = count * dim;
            auto obj = vector_array->mutable_float_vector();
            obj->mutable_data()->Resize(length, 0);
            break;
        }
        case DataType::VECTOR_BINARY: {
            AssertInfo(dim % 8 == 0,
                       "Binary vector field dimension is not a multiple of 8");
            auto num_bytes = count * dim / 8;
            auto obj = vector_array->mutable_binary_vector();
            obj->resize(num_bytes);
            break;
        }
        case DataType::VECTOR_FLOAT16: {
            auto length = count * dim;
            auto obj = vector_array->mutable_float16_vector();
            obj->resize(length * sizeof(float16));
            break;
        }
        case DataType::VECTOR_BFLOAT16: {
            auto length = count * dim;
            auto obj = vector_array->mutable_bfloat16_vector();
            obj->resize(length * sizeof(bfloat16));
            break;
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            vector_array->mutable_sparse_float_vector();
            break;
        }
        case DataType::VECTOR_INT8: {
            auto length = count * dim;
            auto obj = vector_array->mutable_int8_vector();
            obj->resize(length);
            break;
        }
        case DataType::VECTOR_ARRAY: {
            auto obj = vector_array->mutable_vector_array();
            obj->set_dim(dim);
            obj->set_element_type(static_cast<milvus::proto::schema::DataType>(
                field_meta.get_element_type()));
            obj->mutable_data()->Reserve(count);
            for (int i = 0; i < count; i++) {
                auto* row = obj->mutable_data()->Add();
                row->set_dim(dim);
                InitEmptyVectorArrayRow(row, field_meta.get_element_type());
            }
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported datatype {}", data_type));
        }
    }
    return data_array;
}

std::unique_ptr<DataArray>
CreateEmptyVectorDataArray(int64_t count,
                           int64_t valid_count,
                           const void* valid_data,
                           const FieldMeta& field_meta) {
    int64_t data_count = (field_meta.is_nullable() && valid_data != nullptr &&
                          field_meta.get_data_type() != DataType::VECTOR_ARRAY)
                             ? valid_count
                             : count;
    auto data_array = CreateEmptyVectorDataArray(data_count, field_meta);
    if (field_meta.is_nullable() && valid_data != nullptr) {
        auto obj = MutableFieldDataRowValidData(data_array.get());
        auto valid_data_bool = reinterpret_cast<const bool*>(valid_data);
        obj->Add(valid_data_bool, valid_data_bool + count);
    }
    return data_array;
}

std::unique_ptr<DataArray>
CreateScalarDataArrayFrom(const void* data_raw,
                          const void* valid_data,
                          int64_t count,
                          const FieldMeta& field_meta) {
    auto data_type = field_meta.get_data_type();
    auto data_array = std::make_unique<DataArray>();
    data_array->set_field_id(field_meta.get_id().get());
    data_array->set_type(static_cast<milvus::proto::schema::DataType>(
        field_meta.get_data_type()));
    auto scalar_array = data_array->mutable_scalars();
    if (field_meta.is_nullable() && valid_data != nullptr) {
        auto valid_data_ = reinterpret_cast<const bool*>(valid_data);
        auto obj = scalar_array->mutable_valid_data();
        obj->Add(valid_data_, valid_data_ + count);
    } else {
        FixedVector<bool> always_valid(count, true);
        auto obj = scalar_array->mutable_valid_data();
        obj->Add(reinterpret_cast<const bool*>(always_valid.data()),
                 reinterpret_cast<const bool*>(always_valid.data()) + count);
    }
    switch (data_type) {
        case DataType::BOOL: {
            auto data = reinterpret_cast<const bool*>(data_raw);
            auto obj = scalar_array->mutable_bool_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::INT8: {
            auto data = reinterpret_cast<const int8_t*>(data_raw);
            auto obj = scalar_array->mutable_int_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::INT16: {
            auto data = reinterpret_cast<const int16_t*>(data_raw);
            auto obj = scalar_array->mutable_int_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::INT32: {
            auto data = reinterpret_cast<const int32_t*>(data_raw);
            auto obj = scalar_array->mutable_int_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::INT64: {
            auto data = reinterpret_cast<const int64_t*>(data_raw);
            auto obj = scalar_array->mutable_long_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::FLOAT: {
            auto data = reinterpret_cast<const float*>(data_raw);
            auto obj = scalar_array->mutable_float_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::DOUBLE: {
            auto data = reinterpret_cast<const double*>(data_raw);
            auto obj = scalar_array->mutable_double_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::TIMESTAMPTZ: {
            auto data = reinterpret_cast<const int64_t*>(data_raw);
            auto obj = scalar_array->mutable_timestamptz_data();
            obj->mutable_data()->Add(data, data + count);
            break;
        }
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT: {
            auto data = reinterpret_cast<const std::string*>(data_raw);
            auto obj = scalar_array->mutable_string_data();
            for (auto i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = data[i];
            }
            break;
        }
        case DataType::JSON: {
            auto data = reinterpret_cast<const std::string*>(data_raw);
            auto obj = scalar_array->mutable_json_data();
            for (auto i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = data[i];
            }
            break;
        }
        case DataType::GEOMETRY: {
            auto data = reinterpret_cast<const std::string*>(data_raw);
            auto obj = scalar_array->mutable_geometry_data();
            for (auto i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) =
                    std::string(data[i].data(), data[i].size());
            }
            break;
        }
        case DataType::ARRAY: {
            auto data = reinterpret_cast<const ScalarFieldProto*>(data_raw);
            auto obj = scalar_array->mutable_array_data();
            obj->set_element_type(static_cast<milvus::proto::schema::DataType>(
                field_meta.get_element_type()));
            for (auto i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = data[i];
            }
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported datatype {}", data_type));
        }
    }

    return data_array;
}

std::unique_ptr<DataArray>
CreateVectorDataArrayFrom(const void* data_raw,
                          int64_t count,
                          const FieldMeta& field_meta) {
    auto data_type = field_meta.get_data_type();
    auto data_array = std::make_unique<DataArray>();
    data_array->set_field_id(field_meta.get_id().get());
    data_array->set_type(static_cast<milvus::proto::schema::DataType>(
        field_meta.get_data_type()));

    auto vector_array = data_array->mutable_vectors();
    auto dim = 0;
    if (!IsSparseFloatVectorDataType(data_type)) {
        dim = field_meta.get_dim();
        vector_array->set_dim(dim);
    }
    switch (data_type) {
        case DataType::VECTOR_FLOAT: {
            auto length = count * dim;
            auto data = reinterpret_cast<const float*>(data_raw);
            auto obj = vector_array->mutable_float_vector();
            obj->mutable_data()->Add(data, data + length);
            break;
        }
        case DataType::VECTOR_BINARY: {
            AssertInfo(dim % 8 == 0,
                       "Binary vector field dimension is not a multiple of 8");
            auto num_bytes = count * dim / 8;
            auto data = reinterpret_cast<const char*>(data_raw);
            auto obj = vector_array->mutable_binary_vector();
            obj->assign(data, num_bytes);
            break;
        }
        case DataType::VECTOR_FLOAT16: {
            auto length = count * dim;
            auto data = reinterpret_cast<const char*>(data_raw);
            auto obj = vector_array->mutable_float16_vector();
            obj->assign(data, length * sizeof(float16));
            break;
        }
        case DataType::VECTOR_BFLOAT16: {
            auto length = count * dim;
            auto data = reinterpret_cast<const char*>(data_raw);
            auto obj = vector_array->mutable_bfloat16_vector();
            obj->assign(data, length * sizeof(bfloat16));
            break;
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            SparseRowsToProto(
                [&](size_t i) {
                    return reinterpret_cast<const knowhere::sparse::SparseRow<
                               SparseValueType>*>(data_raw) +
                           i;
                },
                count,
                vector_array->mutable_sparse_float_vector());
            vector_array->set_dim(vector_array->sparse_float_vector().dim());
            break;
        }
        case DataType::VECTOR_INT8: {
            auto length = count * dim;
            auto data = reinterpret_cast<const char*>(data_raw);
            auto obj = vector_array->mutable_int8_vector();
            obj->assign(data, length * sizeof(int8));
            break;
        }
        case DataType::VECTOR_ARRAY: {
            auto data = reinterpret_cast<const VectorFieldProto*>(data_raw);
            auto vector_type = field_meta.get_element_type();
            auto obj = vector_array->mutable_vector_array();
            obj->set_dim(dim);

            // Set element type based on vector type
            switch (vector_type) {
                case DataType::VECTOR_FLOAT:
                    obj->set_element_type(
                        milvus::proto::schema::DataType::FloatVector);
                    break;
                case DataType::VECTOR_FLOAT16:
                    obj->set_element_type(
                        milvus::proto::schema::DataType::Float16Vector);
                    break;
                case DataType::VECTOR_BFLOAT16:
                    obj->set_element_type(
                        milvus::proto::schema::DataType::BFloat16Vector);
                    break;
                case DataType::VECTOR_BINARY:
                    obj->set_element_type(
                        milvus::proto::schema::DataType::BinaryVector);
                    break;
                case DataType::VECTOR_INT8:
                    obj->set_element_type(
                        milvus::proto::schema::DataType::Int8Vector);
                    break;
                default:
                    ThrowInfo(NotImplemented,
                              fmt::format("not implemented vector type {}",
                                          vector_type));
            }

            // Add all vector data
            for (auto i = 0; i < count; i++) {
                *(obj->mutable_data()->Add()) = data[i];
            }
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported datatype {}", data_type));
        }
    }
    return data_array;
}

std::unique_ptr<DataArray>
CreateVectorDataArrayFrom(const void* data_raw,
                          const void* valid_data,
                          int64_t count,
                          int64_t valid_count,
                          const FieldMeta& field_meta) {
    if (field_meta.get_data_type() == DataType::VECTOR_ARRAY &&
        field_meta.is_nullable() && valid_data != nullptr) {
        auto data_array = CreateEmptyVectorDataArray(
            count, valid_count, valid_data, field_meta);
        auto dst = data_array->mutable_vectors()
                       ->mutable_vector_array()
                       ->mutable_data();
        auto src = reinterpret_cast<const VectorFieldProto*>(data_raw);
        auto valid_data_bool = reinterpret_cast<const bool*>(valid_data);
        int64_t src_offset = 0;
        for (int64_t i = 0; i < count; ++i) {
            if (valid_data_bool[i]) {
                dst->at(i) = src[src_offset++];
            }
        }
        return data_array;
    }

    auto data_array =
        CreateVectorDataArrayFrom(data_raw, valid_count, field_meta);
    if (field_meta.is_nullable() && valid_data != nullptr) {
        auto obj = MutableFieldDataRowValidData(data_array.get());
        auto valid_data_bool = reinterpret_cast<const bool*>(valid_data);
        obj->Add(valid_data_bool, valid_data_bool + count);
    }
    return data_array;
}

std::unique_ptr<DataArray>
CreateDataArrayFrom(const void* data_raw,
                    const void* valid_data,
                    int64_t count,
                    const FieldMeta& field_meta) {
    auto data_type = field_meta.get_data_type();

    if (!IsVectorDataType(data_type) && data_type != DataType::VECTOR_ARRAY) {
        return CreateScalarDataArrayFrom(
            data_raw, valid_data, count, field_meta);
    }

    auto data_array = CreateVectorDataArrayFrom(data_raw, count, field_meta);
    if (field_meta.get_data_type() == DataType::VECTOR_ARRAY &&
        field_meta.is_nullable() && valid_data != nullptr) {
        auto obj = MutableFieldDataRowValidData(data_array.get());
        auto valid_data_bool = reinterpret_cast<const bool*>(valid_data);
        obj->Add(valid_data_bool, valid_data_bool + count);
    }
    return data_array;
}

// TODO remove merge dataArray, instead fill target entity when get data slice
//
// IMPORTANT: This function uses std::move to transfer string/bytes data from
// the per-segment output_fields_data_ (accessed via MergeBase) into the merged
// DataArray. This is safe because each per-segment DataArray is discarded after
// MergeDataArray completes — callers must not read the per-segment
// output_fields_data_ again after this point. Each offset within a segment must
// be referenced at most once in merge_bases, so no element is moved twice.
// If this invariant changes, the std::move calls below must be revisited.
std::unique_ptr<DataArray>
MergeDataArray(std::vector<MergeBase>& merge_bases,
               const FieldMeta& field_meta) {
    auto data_type = field_meta.get_data_type();
    // Initialize vector metadata even if all selected rows are null. Later
    // shard reduction can use this column as its output-field template.
    auto data_array = field_meta.is_vector()
                          ? CreateEmptyVectorDataArray(0, field_meta)
                          : std::make_unique<DataArray>();
    data_array->set_field_id(field_meta.get_id().get());
    auto nullable = field_meta.is_nullable();
    data_array->set_type(static_cast<milvus::proto::schema::DataType>(
        field_meta.get_data_type()));
    if (!field_meta.is_vector()) {
        data_array->mutable_scalars();
    }
    auto* dst_valid_data =
        nullable ? MutableFieldDataRowValidData(data_array.get()) : nullptr;

    for (auto& merge_base : merge_bases) {
        auto src_field_data = merge_base.get_field_data(field_meta.get_id());
        auto src_offset = merge_base.getOffset();
        AssertInfo(data_type == DataType(src_field_data->type()),
                   "merge field data type not consistent");
        if (field_meta.is_vector()) {
            bool is_valid = true;
            if (nullable) {
                const auto& data = GetFieldDataRowValidData(*src_field_data);
                is_valid = data[src_offset];
                *(dst_valid_data->Add()) = is_valid;
            }

            if (!is_valid) {
                if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
                    auto vector_array = data_array->mutable_vectors();
                    auto dim = field_meta.get_dim();
                    vector_array->set_dim(dim);
                    auto obj = vector_array->mutable_vector_array();
                    obj->set_dim(dim);
                    obj->set_element_type(
                        proto::schema::DataType(field_meta.get_element_type()));
                    auto* row = obj->mutable_data()->Add();
                    row->set_dim(dim);
                    InitEmptyVectorArrayRow(row, field_meta.get_element_type());
                }
                continue;
            }

            int64_t physical_offset =
                field_meta.get_data_type() == DataType::VECTOR_ARRAY
                    ? src_offset
                    : merge_base.getValidDataOffset(field_meta.get_id());

            auto vector_array = data_array->mutable_vectors();
            auto dim = 0;
            if (!IsSparseFloatVectorDataType(data_type)) {
                dim = field_meta.get_dim();
                vector_array->set_dim(dim);
            }
            if (field_meta.get_data_type() == DataType::VECTOR_FLOAT) {
                auto data = VEC_FIELD_DATA(src_field_data, float).data();
                auto obj = vector_array->mutable_float_vector();
                obj->mutable_data()->Add(data + physical_offset * dim,
                                         data + (physical_offset + 1) * dim);
            } else if (field_meta.get_data_type() == DataType::VECTOR_FLOAT16) {
                auto data = VEC_FIELD_DATA(src_field_data, float16);
                auto obj = vector_array->mutable_float16_vector();
                obj->append(data + physical_offset * dim * sizeof(float16),
                            dim * sizeof(float16));
            } else if (field_meta.get_data_type() ==
                       DataType::VECTOR_BFLOAT16) {
                auto data = VEC_FIELD_DATA(src_field_data, bfloat16);
                auto obj = vector_array->mutable_bfloat16_vector();
                obj->append(data + physical_offset * dim * sizeof(bfloat16),
                            dim * sizeof(bfloat16));
            } else if (field_meta.get_data_type() == DataType::VECTOR_BINARY) {
                AssertInfo(
                    dim % 8 == 0,
                    "Binary vector field dimension is not a multiple of 8");
                auto num_bytes = dim / 8;
                auto data = VEC_FIELD_DATA(src_field_data, binary);
                auto obj = vector_array->mutable_binary_vector();
                obj->append(data + physical_offset * num_bytes, num_bytes);
            } else if (field_meta.get_data_type() ==
                       DataType::VECTOR_SPARSE_U32_F32) {
                auto* mutable_src_vec = src_field_data->mutable_vectors()
                                            ->mutable_sparse_float_vector();
                auto dst = vector_array->mutable_sparse_float_vector();
                if (mutable_src_vec->dim() > dst->dim()) {
                    dst->set_dim(mutable_src_vec->dim());
                }
                vector_array->set_dim(dst->dim());
                *(dst->mutable_contents()->Add()) =
                    std::move(*mutable_src_vec->mutable_contents()->Mutable(
                        physical_offset));
            } else if (field_meta.get_data_type() == DataType::VECTOR_INT8) {
                auto data = VEC_FIELD_DATA(src_field_data, int8);
                auto obj = vector_array->mutable_int8_vector();
                obj->append(data + physical_offset * dim * sizeof(int8),
                            dim * sizeof(int8));
            } else if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
                auto& data = src_field_data->vectors().vector_array();
                auto obj = vector_array->mutable_vector_array();
                obj->set_dim(dim);
                obj->set_element_type(
                    proto::schema::DataType(field_meta.get_element_type()));
                *(obj->mutable_data()->Add()) = data.data(physical_offset);
            } else {
                ThrowInfo(DataTypeInvalid,
                          fmt::format("unsupported datatype {}", data_type));
            }
            continue;
        }

        if (nullable) {
            const auto& data = GetFieldDataRowValidData(*src_field_data);
            *(dst_valid_data->Add()) = data[src_offset];
        }

        auto scalar_array = data_array->mutable_scalars();
        switch (data_type) {
            case DataType::BOOL: {
                auto data = FIELD_DATA(src_field_data, bool).data();
                auto obj = scalar_array->mutable_bool_data();
                *(obj->mutable_data()->Add()) = data[src_offset];
                break;
            }
            case DataType::INT8:
            case DataType::INT16:
            case DataType::INT32: {
                auto data = FIELD_DATA(src_field_data, int).data();
                auto obj = scalar_array->mutable_int_data();
                *(obj->mutable_data()->Add()) = data[src_offset];
                break;
            }
            case DataType::INT64: {
                auto data = FIELD_DATA(src_field_data, long).data();
                auto obj = scalar_array->mutable_long_data();
                *(obj->mutable_data()->Add()) = data[src_offset];
                break;
            }
            case DataType::FLOAT: {
                auto data = FIELD_DATA(src_field_data, float).data();
                auto obj = scalar_array->mutable_float_data();
                *(obj->mutable_data()->Add()) = data[src_offset];
                break;
            }
            case DataType::DOUBLE: {
                auto data = FIELD_DATA(src_field_data, double).data();
                auto obj = scalar_array->mutable_double_data();
                *(obj->mutable_data()->Add()) = data[src_offset];
                break;
            }
            case DataType::TIMESTAMPTZ: {
                auto data = FIELD_DATA(src_field_data, timestamptz)
                                .data();  //Here is a marco
                auto obj = scalar_array->mutable_timestamptz_data();
                *(obj->mutable_data()->Add()) = data[src_offset];
                break;
            }
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT: {
                auto* mutable_src = src_field_data->mutable_scalars()
                                        ->mutable_string_data()
                                        ->mutable_data();
                auto obj = scalar_array->mutable_string_data();
                *(obj->mutable_data()->Add()) =
                    std::move(*mutable_src->Mutable(src_offset));
                break;
            }
            case DataType::JSON: {
                auto* mutable_src = src_field_data->mutable_scalars()
                                        ->mutable_json_data()
                                        ->mutable_data();
                auto obj = scalar_array->mutable_json_data();
                *(obj->mutable_data()->Add()) =
                    std::move(*mutable_src->Mutable(src_offset));
                break;
            }
            case DataType::GEOMETRY: {
                auto* mutable_src = src_field_data->mutable_scalars()
                                        ->mutable_geometry_data()
                                        ->mutable_data();
                auto obj = scalar_array->mutable_geometry_data();
                *(obj->mutable_data()->Add()) =
                    std::move(*mutable_src->Mutable(src_offset));
                break;
            }
            case DataType::ARRAY: {
                auto obj = scalar_array->mutable_array_data();
                obj->set_element_type(
                    proto::schema::DataType(field_meta.get_element_type()));
                auto* mutable_src = src_field_data->mutable_scalars()
                                        ->mutable_array_data()
                                        ->mutable_data();
                *(obj->mutable_data()->Add()) =
                    std::move(*mutable_src->Mutable(src_offset));
                break;
            }
            default: {
                ThrowInfo(DataTypeInvalid,
                          fmt::format("unsupported datatype {}", data_type));
            }
        }
    }
    return data_array;
}

std::unique_ptr<DataArray>
ReverseDataFromIndex(const index::IIndexReaderBase* index,
                     const int64_t* seg_offsets,
                     int64_t count,
                     const FieldMeta& field_meta) {
    auto data_type = field_meta.get_data_type();
    auto data_array = std::make_unique<DataArray>();
    data_array->set_field_id(field_meta.get_id().get());
    data_array->set_type(static_cast<milvus::proto::schema::DataType>(
        field_meta.get_data_type()));
    auto nullable = field_meta.is_nullable();
    std::vector<bool> valid_data;
    if (nullable) {
        valid_data.resize(count);
    }

    auto gather = [&]<typename Input,
                      typename Output = index::owned_t<Input>>() {
        auto* reader =
            dynamic_cast<const index::IScalarValueReader<Input>*>(index);
        AssertInfo(reader != nullptr,
                   "index reader for field {} does not support value lookup",
                   field_meta.get_id().get());
        std::vector<Output> values(count);
        reader->Gather(
            seg_offsets, count, [&](int64_t i, const Input* value, bool valid) {
                if (nullable) {
                    valid_data[i] = valid;
                }
                if (valid) {
                    AssertInfo(value != nullptr,
                               "index reader returned a null value for valid "
                               "row {}",
                               i);
                    values[i] = *value;
                }
            });
        return values;
    };

    auto scalar_array = data_array->mutable_scalars();
    switch (data_type) {
        case DataType::BOOL: {
            auto raw_data = gather.operator()<bool>();
            auto obj = scalar_array->mutable_bool_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT8: {
            auto raw_data = gather.operator()<int8_t>();
            auto obj = scalar_array->mutable_int_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT16: {
            auto raw_data = gather.operator()<int16_t>();
            auto obj = scalar_array->mutable_int_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT32: {
            auto raw_data = gather.operator()<int32_t>();
            auto obj = scalar_array->mutable_int_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT64: {
            auto raw_data = gather.operator()<int64_t>();
            auto obj = scalar_array->mutable_long_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::FLOAT: {
            auto raw_data = gather.operator()<float>();
            auto obj = scalar_array->mutable_float_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::DOUBLE: {
            auto raw_data = gather.operator()<double>();
            auto obj = scalar_array->mutable_double_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::TIMESTAMPTZ: {
            auto raw_data = gather.operator()<int64_t>();
            auto obj = scalar_array->mutable_timestamptz_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::VARCHAR: {
            auto raw_data = gather.operator()<std::string_view>();
            auto obj = scalar_array->mutable_string_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::GEOMETRY: {
            auto raw_data = gather.operator()<std::string_view>();
            auto obj = scalar_array->mutable_geometry_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported datatype {}", data_type));
        }
    }

    if (nullable) {
        *(MutableFieldDataRowValidData(data_array.get())) = {valid_data.begin(),
                                                             valid_data.end()};
    }

    return data_array;
}

// init segcore storage config first, and create default remote chunk manager
// segcore use default remote chunk manager to load data from minio/s3
void
LoadArrowReaderFromRemote(const std::vector<std::string>& remote_files,
                          std::shared_ptr<ArrowReaderChannel> channel,
                          milvus::proto::common::LoadPriority priority) {
    try {
        auto rcm = storage::RemoteChunkManagerSingleton::GetInstance()
                       .GetRemoteChunkManager();

        auto codec_futures = storage::GetObjectData(
            rcm.get(), remote_files, milvus::PriorityForLoad(priority), false);
        storage::ProcessFuturesInOrder(
            codec_futures, [&](std::unique_ptr<storage::DataCodec> codec) {
                channel->push(codec->GetReader());
            });
        channel->close();
    } catch (std::exception& e) {
        LOG_INFO("failed to load data from remote: {}", e.what());
        channel->close(std::current_exception());
    }
}

void
LoadFieldDatasFromRemote(const std::vector<std::string>& remote_files,
                         FieldDataChannelPtr channel,
                         milvus::proto::common::LoadPriority priority,
                         std::optional<proto::schema::TypeSchema> array_type) {
    try {
        auto rcm = storage::RemoteChunkManagerSingleton::GetInstance()
                       .GetRemoteChunkManager();
        auto codec_futures =
            storage::GetObjectData(rcm.get(),
                                   remote_files,
                                   milvus::PriorityForLoad(priority),
                                   true,
                                   std::move(array_type));
        storage::ProcessFuturesInOrder(
            codec_futures, [&](std::unique_ptr<storage::DataCodec> codec) {
                channel->push(codec->GetFieldData());
            });
        channel->close();
    } catch (std::exception& e) {
        LOG_INFO("failed to load data from remote: {}", e.what());
        channel->close(std::current_exception());
    }
}
int64_t
upper_bound(const ConcurrentVector<Timestamp>& timestamps,
            int64_t first,
            int64_t last,
            Timestamp value) {
    int64_t mid;
    while (first < last) {
        mid = first + (last - first) / 2;
        if (value >= timestamps[mid]) {
            first = mid + 1;
        } else {
            last = mid;
        }
    }
    return first;
}

// Get the cache warmup policy for the given content type.
// If warmup_policy is not empty, parse it and return the corresponding policy.
// If warmup_policy is empty, fall back to the global config.
CacheWarmupPolicy
getCacheWarmupPolicy(const std::string& warmup_policy,
                     bool is_vector,
                     bool is_index,
                     bool in_load_list) {
    // if field not in load list(hint), disable warmup
    if (!in_load_list) {
        return CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    }

    // If user specified a warmup policy, use it
    if (!warmup_policy.empty()) {
        if (warmup_policy == "disable") {
            return CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        } else if (warmup_policy == "sync") {
            return CacheWarmupPolicy::CacheWarmupPolicy_Sync;
        } else if (warmup_policy == "async") {
            return CacheWarmupPolicy::CacheWarmupPolicy_Async;
        }
        // Unknown policy string, should not happen, been checked by milvus proxy side
        AssertInfo(false, "Unknown warmup policy '{}'", warmup_policy);
    }

    // Fall back to global config
    auto& manager = milvus::cachinglayer::Manager::GetInstance();
    if (is_index) {
        return is_vector ? manager.getVectorIndexCacheWarmupPolicy()
                         : manager.getScalarIndexCacheWarmupPolicy();
    } else {
        return is_vector ? manager.getVectorFieldCacheWarmupPolicy()
                         : manager.getScalarFieldCacheWarmupPolicy();
    }
}

milvus::cachinglayer::CellDataType
getCellDataType(bool is_vector, bool is_index) {
    if (is_index) {
        return is_vector ? milvus::cachinglayer::CellDataType::VECTOR_INDEX
                         : milvus::cachinglayer::CellDataType::SCALAR_INDEX;
    } else {
        return is_vector ? milvus::cachinglayer::CellDataType::VECTOR_FIELD
                         : milvus::cachinglayer::CellDataType::SCALAR_FIELD;
    }
}

bool
CanLazyCreateSealedIndexSlot(const LoadIndexInfo& load_index_info) {
    if (!SegcoreConfig::default_config().get_lazy_index_slot_enabled() ||
        load_index_info.field_id < START_USER_FIELDID) {
        return false;
    }
    const auto type = load_index_info.index_params.find(index::INDEX_TYPE);
    if (type == load_index_info.index_params.end()) {
        return false;
    }
    const bool is_vector = IsVectorDataType(load_index_info.field_type);
    return getCacheWarmupPolicy(load_index_info.warmup_policy,
                                is_vector,
                                /*is_index=*/true) ==
           CacheWarmupPolicy::CacheWarmupPolicy_Disable;
}

namespace {

struct AdaptedScalarParams {
    index::AdaptedIndexType adapted;
    bool is_nested{false};
};

AdaptedScalarParams
AdaptScalarIndexParams(const LoadIndexInfo& info,
                       const std::string& index_type,
                       Config config) {
    const auto elem_type =
        info.element_type != DataType::NONE
            ? info.element_type
            : static_cast<DataType>(info.schema.element_type());
    config[milvus::index::INDEX_FILES] = info.index_files;
    // Old persisted index_params need not contain a nested flag. The legacy
    // factory derived the coordinate domain from the schema field name, so do
    // the same at this boundary and pass one normalized config downstream.
    const auto nested =
        milvus::index::ReadNestedConfigParam(config, "sealed index load")
            .value_or(milvus::IsStructSubField(info.schema.name()));
    auto adapted = milvus::index::AdaptIndexType({
        .index_type = index_type,
        .field_type = info.field_type,
        .element_type = elem_type,
        .index_engine_version =
            static_cast<IndexVersion>(info.index_engine_version),
        .params = std::move(config),
        .is_nested = nested,
        .is_text_match = false,
    });
    // Persisted index_params never carry nullability, and an artifact without a
    // validity sidecar rebuilds validity from its postings only when the field
    // is nullable. Typed JSON projections are nullable unless cast to ARRAY_*.
    bool nullable = info.schema.nullable();
    if (info.field_type == DataType::JSON) {
        if (const auto it = adapted.params.find(JSON_CAST_TYPE);
            it != adapted.params.end() && it->is_string()) {
            const auto cast = JsonCastType::FromString(it->get<std::string>());
            if (cast.data_type() != JsonCastType::DataType::ARRAY) {
                nullable = true;
            }
        }
    }
    adapted.params["nullable"] = nullable;
    return AdaptedScalarParams{std::move(adapted), nested};
}

Config
ValidateAndParseIndexConfig(const LoadIndexInfo& load_index_info) {
    auto& index_params = load_index_info.index_params;
    auto field_type = load_index_info.field_type;

    auto config =
        milvus::index::ParseConfigFromIndexParams(load_index_info.index_params);
    auto load_priority_str = config[milvus::LOAD_PRIORITY].get<std::string>();
    auto priority_for_load = milvus::PriorityForLoad(load_priority_str);
    config[milvus::LOAD_PRIORITY] = priority_for_load;
    config[milvus::index::INDEX_FILES] = load_index_info.index_files;

    LOG_INFO(
        "[collection={}][segment={}][field={}][enable_mmap={}][load_"
        "priority={}] load index {}, "
        "mmap_dir_path={}",
        load_index_info.collection_id,
        load_index_info.segment_id,
        load_index_info.field_id,
        load_index_info.enable_mmap,
        load_priority_str,
        load_index_info.index_id,
        load_index_info.mmap_dir_path);
    // get index type
    if (!(index_params.find("index_type") != index_params.end())) {
        ThrowInfo(ErrorCode::DataFormatBroken, "index type is empty");
    }
    const auto& index_type = index_params.at("index_type");

    // get metric type
    if (milvus::IsVectorDataType(field_type)) {
        if (!(index_params.find("metric_type") != index_params.end())) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "metric type is empty for vector index");
        }
        // Element nullability decides the domain of a VECTOR_ARRAY index's
        // persisted validity; index_params do not carry it.
        if (field_type == DataType::VECTOR_ARRAY) {
            config[milvus::index::ELEMENT_NULLABLE] =
                load_index_info.schema.element_nullable();
        }
    }

    if (index_type == milvus::index::NGRAM_INDEX_TYPE) {
        if (!(index_params.find(milvus::index::MIN_GRAM) !=
              index_params.end())) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "min_gram is empty for ngram index");
        }
        if (!(index_params.find(milvus::index::MAX_GRAM) !=
              index_params.end())) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "max_gram is empty for ngram index");
        }
    }

    if (!milvus::IsVectorDataType(field_type)) {
        config = AdaptScalarIndexParams(
                     load_index_info, index_type, std::move(config))
                     .adapted.params;
    }
    return config;
}

ScalarIndexRuntimeParams
ParseScalarIndexRuntimeParams(std::string_view family,
                              const LoadIndexInfo& info) {
    ScalarIndexRuntimeParams params;
    if (family == index::families::kNgram) {
        if (const auto it = info.index_params.find(index::MIN_GRAM);
            it != info.index_params.end() && !it->second.empty()) {
            const auto parsed = index::TryParseInt64Value(it->second);
            if (!parsed.has_value() || *parsed < 0) {
                ThrowInfo(DataFormatBroken,
                          "invalid min_gram '{}' for index {}",
                          it->second,
                          info.index_id);
            }
            params.ngram.min_gram = static_cast<size_t>(*parsed);
        }
    }
    return params;
}

}  // namespace

void
PrepareLazySealedIndexSlot(LoadIndexInfo& load_index_info) {
    // Validate load parameters without inspecting the artifact or deriving its
    // reader contract. HYBRID's concrete family is resolved on first use.
    (void)ValidateAndParseIndexConfig(load_index_info);
    AssertInfo(GetDefaultArrowFileSystem() != nullptr,
               "arrow file system is nullptr");
    load_index_info.index_family.clear();
    load_index_info.index_value_type = DataType::NONE;
    load_index_info.index_caps = {};
    auto metadata = std::make_shared<LoadIndexInfo>(load_index_info);
    // The decision and policy belong to this generation, even after a config refresh.
    metadata->warmup_policy = "disable";
    load_index_info.index = nullptr;
    load_index_info.lazy_index_factory =
        [metadata = std::move(metadata)](milvus::OpContext* op_ctx) {
            CheckCancellation(op_ctx,
                              metadata->segment_id,
                              metadata->field_id,
                              "CreateSealedIndexCacheSlot");
            // Keep each attempt private: cancellation must not retain a half-created slot.
            auto attempt = *metadata;
            milvus::tracer::TraceContext trace_ctx{};
            LoadIndexData(trace_ctx, &attempt, op_ctx);
            CheckCancellation(op_ctx,
                              metadata->segment_id,
                              metadata->field_id,
                              "CreateSealedIndexCacheSlot");
            return IndexInventory::ResolvedData{std::move(attempt.index_family),
                                                attempt.index_value_type,
                                                attempt.index_caps,
                                                std::move(attempt.index)};
        };
}

SealedIndexRegistration
MakeSealedIndexRegistration(const LoadIndexInfo& info) {
    const auto type = info.index_params.find(index::INDEX_TYPE);
    const auto elem_type =
        info.element_type != DataType::NONE
            ? info.element_type
            : static_cast<DataType>(info.schema.element_type());

    std::optional<AdaptedScalarParams> adapted;
    if (info.index_family.empty() && !IsVectorDataType(info.field_type) &&
        type != info.index_params.end() &&
        (info.field_type != DataType::ARRAY || elem_type != DataType::NONE)) {
        adapted.emplace(AdaptScalarIndexParams(
            info,
            type->second,
            index::ParseConfigFromIndexParams(info.index_params)));
    }

    IndexRegistration registration{IndexKey{
        FieldId(info.field_id), IndexIdentity::PreBuiltIndex(info.index_id)}};
    const std::string_view family =
        !info.index_family.empty()
            ? std::string_view(info.index_family)
            : (adapted.has_value() ? std::string_view(adapted->adapted.family)
                                   : std::string_view{});
    const bool is_ngram = family == index::families::kNgram;
    if (info.field_type == DataType::JSON) {
        const auto path = info.index_params.find(JSON_PATH);
        const auto cast = info.index_params.find(JSON_CAST_TYPE);
        AssertInfo(
            path != info.index_params.end() && cast != info.index_params.end(),
            "loaded JSON index for field {} lacks normalized path or "
            "cast metadata",
            info.field_id);
        const auto cast_type = JsonCastType::FromString(cast->second);
        registration.json_path = path->second;
        registration.json_cast_type = index::RuntimeJsonCastType(
            is_ngram ? index::NGRAM_INDEX_TYPE : "", cast_type);
        if (!is_ngram &&
            cast_type.data_type() == JsonCastType::DataType::DOUBLE) {
            if (const auto fn_it = info.index_params.find(JSON_CAST_FUNCTION);
                fn_it != info.index_params.end()) {
                registration.has_json_cast_function =
                    JsonCastFunction::FromString(fn_it->second).match<double>();
            }
        }
    }
    registration.kind = IsVectorDataType(info.field_type) ? IndexKind::Vector
                        : is_ngram                        ? IndexKind::Ngram
                                                          : IndexKind::Scalar;
    registration.params = ParseScalarIndexRuntimeParams(family, info);

    // Typed JSON projections determine caps.json_paths from persisted artifact
    // completeness metadata at load time; leave static_capability unset for them
    // so ResolveCapability never exposes half-derived caps while
    // CapabilityResolveOption still keeps unrelated JSON paths cold.
    const bool is_json_projection = info.field_type == DataType::JSON;
    // Nested StructArray scalar indexes may be skipped at load time when
    // carrying incompatible legacy 2.6 row-domain metadata; leave
    // static_capability unset so ResolveCapability resolves and skips them.
    std::optional<StaticIndexCapability> static_capability;
    if (adapted.has_value() &&
        adapted->adapted.family != index::families::kHybrid &&
        !is_json_projection && !adapted->is_nested) {
        if (const auto loader_entry = index::LoaderRegistry::Instance().Lookup(
                adapted->adapted.family);
            static_cast<bool>(loader_entry)) {
            static_capability = StaticIndexCapability{
                .family = std::move(adapted->adapted.family),
                .value_type = adapted->adapted.value_type,
                .caps = loader_entry.derive_caps(adapted->adapted.params),
            };
        }
    }
    return SealedIndexRegistration{std::move(registration),
                                   std::move(static_capability)};
}

IndexCapabilityEntry
MakeSealedIndexCapability(const LoadIndexInfo& info) {
    AssertInfo(!info.index_family.empty(),
               "loaded index for field {} has no resolved family",
               info.field_id);
    auto registration = MakeSealedIndexRegistration(info).registration;
    IndexCapabilityEntry meta{registration.key};
    meta.json_path = std::move(registration.json_path);
    meta.json_cast_type = registration.json_cast_type;
    meta.family = info.index_family;
    meta.value_type = info.index_value_type;
    meta.caps = info.index_caps;
    meta.params = registration.params;
    meta.has_json_cast_function = registration.has_json_cast_function;
    return meta;
}

void
LoadIndexData(milvus::tracer::TraceContext& ctx,
              milvus::segcore::LoadIndexInfo* load_index_info,
              milvus::OpContext* op_ctx) {
    auto config = ValidateAndParseIndexConfig(*load_index_info);
    // init file manager
    milvus::storage::FieldDataMeta field_meta{load_index_info->collection_id,
                                              load_index_info->partition_id,
                                              load_index_info->segment_id,
                                              load_index_info->field_id,
                                              load_index_info->schema};
    milvus::storage::IndexMeta index_meta{load_index_info->segment_id,
                                          load_index_info->field_id,
                                          load_index_info->index_build_id,
                                          load_index_info->index_version};
    index_meta.index_store_path_version =
        load_index_info->index_store_path_version;
    if (!load_index_info->index_files.empty()) {
        const auto& file = load_index_info->index_files.front();
        index_meta.index_file_prefix = file.substr(0, file.rfind('/'));
    }

    auto remote_chunk_manager =
        milvus::storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager();
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    AssertInfo(fs != nullptr, "arrow file system is nullptr");
    milvus::storage::FileManagerContext file_manager_context(
        field_meta, index_meta, remote_chunk_manager, fs);
    file_manager_context.set_for_loading_index(true);

    // Each index owns the cache for its storage.
    auto loader = std::make_unique<milvus::segcore::SealedIndexLoader>(
        load_index_info, ctx, file_manager_context, config, op_ctx);
    if (loader->IsSkipped()) {
        load_index_info->skipped = true;
        load_index_info->index_family.clear();
        load_index_info->index_value_type = DataType::NONE;
        load_index_info->index_caps = {};
        load_index_info->index = nullptr;
        return;
    }
    load_index_info->skipped = false;
    load_index_info->index_family = loader->Family();
    load_index_info->index_value_type = loader->ValueType();
    load_index_info->index_caps = loader->Caps();

    load_index_info->index = loader->CreateIndex(op_ctx);
}

FieldDataPtr
bulk_script_field_data(milvus::OpContext* op_ctx,
                       FieldId fieldId,
                       DataType dataType,
                       const int64_t* seg_offsets,
                       int64_t count,
                       const segcore::SegmentInternalInterface* segment,
                       TargetBitmap& valid_view,
                       bool small_int_raw_type) {
    FieldDataPtr ret = nullptr;
    switch (dataType) {
        case milvus::DataType::BOOL: {
            FixedVector<bool> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view);
            ret = std::make_shared<FieldDataImpl<bool, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::INT8: {
            FixedVector<int8_t> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view,
                                    small_int_raw_type);
            ret = std::make_shared<FieldDataImpl<int8_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::INT16: {
            FixedVector<int16_t> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view,
                                    small_int_raw_type);
            ret = std::make_shared<FieldDataImpl<int16_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::INT32: {
            FixedVector<int32_t> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view);
            ret = std::make_shared<FieldDataImpl<int32_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::TIMESTAMPTZ:
        case milvus::DataType::INT64: {
            FixedVector<int64_t> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view);
            ret = std::make_shared<FieldDataImpl<int64_t, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::FLOAT: {
            FixedVector<float> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view);
            ret = std::make_shared<FieldDataImpl<float, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::DOUBLE: {
            FixedVector<double> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view);
            ret = std::make_shared<FieldDataImpl<double, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        case milvus::DataType::STRING:
        case milvus::DataType::VARCHAR:
        case milvus::DataType::TEXT: {
            FixedVector<std::string> vec(count);
            segment->bulk_subscript(op_ctx,
                                    fieldId,
                                    dataType,
                                    seg_offsets,
                                    count,
                                    vec.data(),
                                    valid_view);
            ret = std::make_shared<FieldDataImpl<std::string, true>>(
                1, dataType, false, std::move(vec));
            break;
        }
        default: {
            // The only caller is ProjectNode. dataType comes from the
            // internally constructed projection schema, so reaching an
            // unsupported type here is an execution capability / plan
            // contract failure, not invalid caller data.
            ThrowInfo(UnexpectedError,
                      fmt::format("unsupported data type {}", dataType));
        }
    }

    return ret;
}

// sortEqualScoresOneNQ sorts an equal-score run within [nq_begin, nq_end) by
// PK ASC, using in-place cyclic permutation. Handles optional element_indices_
// and composite_group_by_values_ fields.
static void
sortEqualScoresOneNQ(size_t nq_begin,
                     size_t nq_end,
                     SearchResult* search_result) {
    if (nq_end - nq_begin <= 1)
        return;

    std::vector<size_t> indices;
    size_t start = nq_begin;
    while (start < nq_end) {
        size_t end = start + 1;
        // Only identical scores can share a PK-sorted run. Grouping merely
        // close scores would detach PKs/offsets from their original scores.
        while (end < nq_end && search_result->distances_[end] ==
                                   search_result->distances_[start]) {
            ++end;
        }

        if (end - start > 1) {
            indices.resize(end - start);
            std::iota(indices.begin(), indices.end(), 0);

            std::sort(indices.begin(),
                      indices.end(),
                      [&search_result, start](size_t i, size_t j) {
                          return search_result->primary_keys_[start + i] <
                                 search_result->primary_keys_[start + j];
                      });

            const bool has_element_level =
                search_result->element_level_ &&
                !search_result->element_indices_.empty();
            const bool has_group_by = search_result->HasGroupBy();

            // In-place cyclic permutation over the equal-score run.
            for (size_t i = 0; i < indices.size();) {
                size_t target = indices[i];
                if (target == i) {
                    ++i;
                    continue;
                }

                PkType temp_pk =
                    std::move(search_result->primary_keys_[start + i]);
                int64_t temp_offset = search_result->seg_offsets_[start + i];
                int32_t temp_elem_idx =
                    has_element_level
                        ? search_result->element_indices_[start + i]
                        : -1;
                CompositeGroupKey temp_group_by_val;
                if (has_group_by) {
                    temp_group_by_val =
                        std::move(search_result->composite_group_by_values_
                                      .value()[start + i]);
                }

                size_t curr = i;
                while (indices[curr] != i) {
                    size_t next = indices[curr];
                    search_result->primary_keys_[start + curr] =
                        std::move(search_result->primary_keys_[start + next]);
                    search_result->seg_offsets_[start + curr] =
                        search_result->seg_offsets_[start + next];
                    if (has_element_level) {
                        search_result->element_indices_[start + curr] =
                            search_result->element_indices_[start + next];
                    }
                    if (has_group_by) {
                        search_result->composite_group_by_values_
                            .value()[start + curr] =
                            std::move(search_result->composite_group_by_values_
                                          .value()[start + next]);
                    }
                    indices[curr] = curr;
                    curr = next;
                }

                search_result->primary_keys_[start + curr] = std::move(temp_pk);
                search_result->seg_offsets_[start + curr] = temp_offset;
                if (has_element_level) {
                    search_result->element_indices_[start + curr] =
                        temp_elem_idx;
                }
                if (has_group_by) {
                    search_result->composite_group_by_values_
                        .value()[start + curr] = std::move(temp_group_by_val);
                }
                indices[curr] = curr;
            }
        }

        start = end;
    }
}

void
SortEqualScoresByPks(SearchResult* search_result) {
    for (int64_t i = 0; i < search_result->total_nq_; i++) {
        auto nq_begin = search_result->topk_per_nq_prefix_sum_[i];
        auto nq_end = search_result->topk_per_nq_prefix_sum_[i + 1];
        sortEqualScoresOneNQ(nq_begin, nq_end, search_result);
    }
}

}  // namespace milvus::segcore
