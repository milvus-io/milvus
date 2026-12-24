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
#include <yaml-cpp/yaml.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <exception>
#include <filesystem>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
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
#include "common/JsonCastType.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "folly/FBVector.h"
#include "glog/logging.h"
#include "google/protobuf/descriptor.h"
#include "index/Index.h"
#include "index/IndexFactory.h"
#include "index/IndexInfo.h"
#include "index/Meta.h"
#include "index/ScalarIndex.h"
#include "index/Utils.h"
#include "knowhere/sparse_utils.h"
#include "log/Log.h"
#include "milvus-storage/filesystem/fs.h"
#include "nlohmann/json.hpp"
#include "pb/schema.pb.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentInterface.h"
#include "segcore/Types.h"
#include "segcore/storagev1translator/SealedIndexTranslator.h"
#include "storage/ChunkManager.h"
#include "storage/DataCodec.h"
#include "storage/FileManager.h"
#include "storage/IndexEntryReader.h"
#include "storage/LoadSequence.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::segcore {

namespace {

const std::string*
FindFileByBasename(const std::vector<std::string>& files,
                   std::string_view basename) {
    for (const auto& f : files) {
        if (std::filesystem::path(f).filename().string() == basename) {
            return &f;
        }
    }
    return nullptr;
}

bool
ValidateIndexForLoad(
    const milvus::segcore::LoadIndexInfo* load_index_info,
    const milvus::index::CreateIndexInfo& index_info,
    const Config& config,
    const milvus::storage::FileManagerContext& file_manager_context) {
    if (milvus::IsVectorDataType(load_index_info->field_type)) {
        return true;
    }

    const bool nested =
        milvus::IsStructSubField(load_index_info->schema.name());
    if (nested && milvus::index::GetValueFromConfig<bool>(
                      config, milvus::index::LEGACY_ROW_DOMAIN_KEY)
                      .value_or(false)) {
        return false;
    }

    // Validate the file list before lazy slot creation or legacy nested
    // metadata inspection. V3 always uses one packed file.
    const auto& index_files = load_index_info->index_files;
    const auto scalar_version = index_info.scalar_index_engine_version;
    if (scalar_version >= 3 && index_files.size() != 1) {
        ThrowInfo(DataFormatBroken,
                  "packed scalar index {} for field {} in segment {} requires "
                  "exactly one file, got {}",
                  load_index_info->index_id,
                  load_index_info->field_id,
                  load_index_info->segment_id,
                  index_files.size());
    }
    if (!nested) {
        return true;
    }

    if (scalar_version >= 3) {
        milvus::storage::MemFileManagerImpl file_manager(file_manager_context);
        auto input = file_manager.OpenInputStream(index_files[0]);
        AssertInfo(input != nullptr,
                   "failed to open packed scalar index file: {}",
                   index_files[0]);
        auto reader = milvus::storage::IndexEntryReader::Open(
            input,
            input->Size(),
            file_manager_context.fieldDataMeta.collection_id);
        AssertInfo(
            reader != nullptr,
            "failed to open IndexEntryReader for packed scalar index: {}",
            index_files[0]);

        auto physical_type = milvus::index::ScalarIndexType::NONE;
        if (index_info.index_type == milvus::index::HYBRID_INDEX_TYPE) {
            physical_type =
                milvus::index::IndexFactory::ResolveHybridPackedIndexType(
                    *reader, index_files)
                    .value_or(milvus::index::ScalarIndexType::NONE);
        } else if (index_info.index_type == milvus::index::BITMAP_INDEX_TYPE) {
            physical_type = milvus::index::ScalarIndexType::BITMAP;
        } else if (index_info.index_type == milvus::index::ASCENDING_SORT) {
            physical_type = milvus::index::ScalarIndexType::STLSORT;
        } else if (index_info.index_type ==
                   milvus::index::INVERTED_INDEX_TYPE) {
            physical_type = milvus::index::ScalarIndexType::INVERTED;
        }

        if (physical_type == milvus::index::ScalarIndexType::BITMAP ||
            physical_type == milvus::index::ScalarIndexType::STLSORT) {
            return reader->HasMeta("is_nested") &&
                   reader->GetMeta<bool>("is_nested");
        }
        if (physical_type == milvus::index::ScalarIndexType::INVERTED) {
            if (reader->HasMeta("is_nested")) {
                return reader->GetMeta<bool>("is_nested");
            }
            // V3 packed INVERTED without `is_nested` comes from 3.0.0~3.0.6
            // (already element-domain); 2.6 stepping-stone writes
            // `is_nested = false`, and pre-stepping-stone 2.6 indexes carry
            // `legacy_row_domain = true`.
            return true;
        }
        return true;
    }

    if (index_files.empty() ||
        file_manager_context.chunkManagerPtr == nullptr) {
        return true;
    }

    milvus::storage::MemFileManagerImpl file_manager(file_manager_context);
    auto load_priority =
        milvus::index::GetValueFromConfig<milvus::proto::common::LoadPriority>(
            config, milvus::LOAD_PRIORITY)
            .value_or(milvus::proto::common::LoadPriority::HIGH);

    auto load_single_entry = [&](const std::string& remote_path,
                                 const std::string& entry_name) {
        auto index_datas = file_manager.LoadIndexToMemory(
            std::vector<std::string>{remote_path}, load_priority);
        knowhere::BinarySet binary_set;
        milvus::index::AssembleIndexDatas(index_datas, binary_set);
        return binary_set.GetByName(entry_name);
    };

    auto physical_type = milvus::index::ScalarIndexType::NONE;
    if (index_info.index_type == milvus::index::HYBRID_INDEX_TYPE) {
        physical_type =
            milvus::index::IndexFactory::ResolveHybridInternalIndexType(
                index_files, file_manager_context)
                .value_or(milvus::index::ScalarIndexType::NONE);
    } else if (index_info.index_type == milvus::index::BITMAP_INDEX_TYPE) {
        physical_type = milvus::index::ScalarIndexType::BITMAP;
    } else if (index_info.index_type == milvus::index::ASCENDING_SORT) {
        physical_type = milvus::index::ScalarIndexType::STLSORT;
    } else if (index_info.index_type == milvus::index::INVERTED_INDEX_TYPE) {
        physical_type = milvus::index::ScalarIndexType::INVERTED;
    }

    if (physical_type == milvus::index::ScalarIndexType::BITMAP) {
        const auto* meta_file =
            FindFileByBasename(index_files, milvus::index::BITMAP_INDEX_META);
        if (meta_file == nullptr) {
            return false;
        }
        auto buf =
            load_single_entry(*meta_file, milvus::index::BITMAP_INDEX_META);
        if (buf == nullptr) {
            return false;
        }
        const std::string text(reinterpret_cast<const char*>(buf->data.get()),
                               buf->size);
        try {
            const auto j = nlohmann::json::parse(text);
            return j.contains("is_nested_index") &&
                   j.at("is_nested_index").get<bool>();
        } catch (const nlohmann::json::parse_error&) {
            try {
                const auto node = YAML::Load(text);
                const auto nested_node = node["is_nested_index"];
                return nested_node && nested_node.as<bool>();
            } catch (const YAML::Exception& error) {
                ThrowInfo(DataFormatBroken,
                          "invalid bitmap V1/V2 metadata: {}",
                          error.what());
            }
        } catch (const nlohmann::json::exception& error) {
            ThrowInfo(DataFormatBroken,
                      "invalid bitmap V1/V2 metadata: {}",
                      error.what());
        }
    }

    if (physical_type == milvus::index::ScalarIndexType::STLSORT) {
        const auto* nested_file =
            FindFileByBasename(index_files, "is_nested_index");
        if (nested_file == nullptr) {
            return false;
        }
        auto buf = load_single_entry(*nested_file, "is_nested_index");
        if (buf == nullptr || buf->size != sizeof(bool)) {
            ThrowInfo(DataFormatBroken,
                      "invalid sorted legacy nested metadata size: {}",
                      buf != nullptr ? buf->size : 0);
        }
        bool nested_flag = false;
        std::memcpy(&nested_flag, buf->data.get(), sizeof(bool));
        return nested_flag;
    }

    if (physical_type == milvus::index::ScalarIndexType::INVERTED) {
        return scalar_version >= 4;
    }

    return true;
}

}  // namespace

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
    if (field_meta.is_vector()) {
        data_array->mutable_vectors();
    } else {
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

// TODO: split scalar IndexBase with knowhere::Index
std::unique_ptr<DataArray>
ReverseDataFromIndex(const index::IndexBase* index,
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

    auto scalar_array = data_array->mutable_scalars();
    switch (data_type) {
        case DataType::BOOL: {
            using IndexType = index::ScalarIndex<bool>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<bool> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_bool_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT8: {
            using IndexType = index::ScalarIndex<int8_t>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<int8_t> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_int_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT16: {
            using IndexType = index::ScalarIndex<int16_t>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<int16_t> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_int_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT32: {
            using IndexType = index::ScalarIndex<int32_t>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<int32_t> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_int_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::INT64: {
            using IndexType = index::ScalarIndex<int64_t>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<int64_t> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_long_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::FLOAT: {
            using IndexType = index::ScalarIndex<float>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<float> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_float_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::DOUBLE: {
            using IndexType = index::ScalarIndex<double>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<double> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_double_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::TIMESTAMPTZ: {
            using IndexType = index::ScalarIndex<int64_t>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<int64_t> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_timestamptz_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::VARCHAR: {
            using IndexType = index::ScalarIndex<std::string>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<std::string> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
            auto obj = scalar_array->mutable_string_data();
            *(obj->mutable_data()) = {raw_data.begin(), raw_data.end()};
            break;
        }
        case DataType::GEOMETRY: {
            using IndexType = index::ScalarIndex<std::string>;
            auto ptr = dynamic_cast<const IndexType*>(index);
            std::vector<std::string> raw_data(count);
            for (int64_t i = 0; i < count; ++i) {
                auto raw = ptr->Reverse_Lookup(seg_offsets[i]);
                // if has no value, means nullable must be true, no need to check nullable again here
                if (!raw.has_value()) {
                    valid_data[i] = false;
                    continue;
                }
                if (nullable) {
                    valid_data[i] = true;
                }
                raw_data[i] = raw.value();
            }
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
                         std::optional<proto::schema::TypeSchema> array_type,
                         folly::CancellationToken cancel_token) {
    try {
        if (cancel_token.isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel,
                      "LoadFieldDatasFromRemote cancelled");
        }
        auto rcm = storage::RemoteChunkManagerSingleton::GetInstance()
                       .GetRemoteChunkManager();
        auto codec_futures =
            storage::GetObjectData(rcm.get(),
                                   remote_files,
                                   milvus::PriorityForLoad(priority),
                                   true,
                                   std::move(array_type),
                                   cancel_token);
        storage::ProcessFuturesInOrder(
            codec_futures, [&](std::unique_ptr<storage::DataCodec> codec) {
                if (cancel_token.isCancellationRequested()) {
                    ThrowInfo(ErrorCode::FollyCancel,
                              "LoadFieldDatasFromRemote cancelled");
                }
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
CanLazyCreateSealedIndexSlot(int64_t field_id,
                             const std::string& warmup_policy,
                             bool is_vector) {
    return SegcoreConfig::default_config().get_lazy_index_slot_enabled() &&
           field_id >= START_USER_FIELDID &&
           getCacheWarmupPolicy(warmup_policy, is_vector, /*is_index=*/true) ==
               CacheWarmupPolicy::CacheWarmupPolicy_Disable;
}

namespace {

struct PreparedIndex {
    index::CreateIndexInfo index_info;
    Config config;
    storage::FileManagerContext file_manager_context;

    index::CacheIndexBasePtr
    CreateSlot(const LoadIndexInfo& info,
               milvus::tracer::TraceContext ctx,
               OpContext* op_ctx) {
        config[index::INDEX_FILES] = info.index_files;
        std::unique_ptr<cachinglayer::Translator<index::IndexBase>> translator =
            std::make_unique<storagev1translator::SealedIndexTranslator>(
                std::move(index_info),
                &info,
                ctx,
                std::move(file_manager_context),
                std::move(config),
                op_ctx);
        return cachinglayer::Manager::GetInstance().CreateCacheSlot(
            std::move(translator), op_ctx);
    }
};

PreparedIndex
PrepareIndex(const LoadIndexInfo* load_index_info) {
    auto& index_params = load_index_info->index_params;
    auto field_type = load_index_info->field_type;
    auto engine_version = load_index_info->index_engine_version;

    milvus::index::CreateIndexInfo index_info;
    index_info.field_type = load_index_info->field_type;
    index_info.field_name = load_index_info->schema.name();
    index_info.index_engine_version = engine_version;

    auto config = milvus::index::ParseConfigFromIndexParams(
        load_index_info->index_params);
    auto load_priority_str = config[milvus::LOAD_PRIORITY].get<std::string>();
    auto priority_for_load = milvus::PriorityForLoad(load_priority_str);
    config[milvus::LOAD_PRIORITY] = priority_for_load;

    // Config should have value for milvus::index::SCALAR_INDEX_ENGINE_VERSION for production calling chain.
    // Use value_or(1) for unit test without setting this value
    index_info.scalar_index_engine_version =
        milvus::index::GetValueFromConfig<int32_t>(
            config, milvus::index::SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1);

    index_info.tantivy_index_version =
        milvus::index::GetValueFromConfig<int32_t>(
            config, milvus::index::TANTIVY_INDEX_VERSION)
            .value_or(milvus::index::TANTIVY_INDEX_LATEST_VERSION);

    // get index type
    AssertInfo(index_params.find("index_type") != index_params.end(),
               "index type is empty");
    index_info.index_type = index_params.at("index_type");

    // get metric type
    if (milvus::IsVectorDataType(field_type)) {
        AssertInfo(index_params.find("metric_type") != index_params.end(),
                   "metric type is empty for vector index");
        index_info.metric_type = index_params.at("metric_type");
        // Element nullability decides the domain of persisted VECTOR_ARRAY
        // validity; index_params do not carry it.
        if (field_type == DataType::VECTOR_ARRAY) {
            config[milvus::index::ELEMENT_NULLABLE] =
                load_index_info->schema.element_nullable();
        }
    } else if (field_type == DataType::ARRAY) {
        config[milvus::index::ELEMENT_NULLABLE] =
            load_index_info->schema.element_nullable();
    }

    if (index_info.index_type == milvus::index::NGRAM_INDEX_TYPE) {
        AssertInfo(
            index_params.find(milvus::index::MIN_GRAM) != index_params.end(),
            "min_gram is empty for ngram index");
        AssertInfo(
            index_params.find(milvus::index::MAX_GRAM) != index_params.end(),
            "max_gram is empty for ngram index");

        // get min_gram and max_gram and convert to uintptr_t
        milvus::index::NgramParams ngram_params{};
        ngram_params.loading_index = true;
        ngram_params.min_gram =
            std::stoul(milvus::index::GetValueFromConfig<std::string>(
                           config, milvus::index::MIN_GRAM)
                           .value());
        ngram_params.max_gram =
            std::stoul(milvus::index::GetValueFromConfig<std::string>(
                           config, milvus::index::MAX_GRAM)
                           .value());
        index_info.ngram_params = std::make_optional(ngram_params);
    }

    if (index_info.index_type == milvus::index::FMINDEX_INDEX_TYPE) {
        milvus::index::FMIndexParams fmindex_params{};
        // Load-time query behavior must come from the persisted FM blob. In
        // particular, sa_sample_rate is part of the blob format and is validated
        // by LoadView/Deserialize; reparsing an external index param here creates
        // a second source of truth and can fail an otherwise valid load on stale
        // metadata. The constructor defaults are build-only placeholders.
        index_info.fmindex_params = std::make_optional(fmindex_params);
    }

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

    if (load_index_info->field_type == milvus::DataType::JSON) {
        index_info.json_cast_type = milvus::JsonCastType::FromString(
            config.at(JSON_CAST_TYPE).get<std::string>());
        index_info.json_path = config.at(JSON_PATH).get<std::string>();
    }
    auto remote_chunk_manager =
        milvus::storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager();
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    AssertInfo(fs != nullptr, "arrow file system is nullptr");
    milvus::storage::FileManagerContext file_manager_context(
        field_meta, index_meta, remote_chunk_manager, fs);
    file_manager_context.set_for_loading_index(true);

    return {std::move(index_info),
            std::move(config),
            std::move(file_manager_context)};
}

}  // namespace

index::CacheIndexBasePtr
CreateLazySealedIndexSlot(const LoadIndexInfo& info, OpContext* op_ctx) {
    // HYBRID metadata reads can submit work before get_cells binds the query.
    storage::ScopedLoadSequence load_sequence(op_ctx);
    return PrepareIndex(&info).CreateSlot(info, {}, op_ctx);
}

void
LoadIndexData(milvus::tracer::TraceContext& ctx,
              milvus::segcore::LoadIndexInfo* load_index_info,
              milvus::OpContext* op_ctx) {
    auto prepared = PrepareIndex(load_index_info);
    LOG_INFO(
        "[collection={}][segment={}][field={}][enable_mmap={}][load_"
        "priority={}] load index {}, "
        "mmap_dir_path={}",
        load_index_info->collection_id,
        load_index_info->segment_id,
        load_index_info->field_id,
        load_index_info->enable_mmap,
        load_index_info->index_params.at(milvus::LOAD_PRIORITY),
        load_index_info->index_id,
        load_index_info->mmap_dir_path);
    const auto& [index_info, config, file_manager_context] = prepared;
    // Legacy nested index compatibility affects publication, so even a cold
    // index must pass this check before the column can be skipped.
    if (!ValidateIndexForLoad(
            load_index_info, index_info, config, file_manager_context)) {
        LOG_WARN(
            "skip incompatible legacy nested scalar index: collection={}, "
            "segment={}, field={}, index_id={}, index_type={}, "
            "scalar_version={}",
            load_index_info->collection_id,
            load_index_info->segment_id,
            load_index_info->field_id,
            load_index_info->index_id,
            index_info.index_type,
            index_info.scalar_index_engine_version);
        load_index_info->skipped = true;
        load_index_info->cache_index = nullptr;
        return;
    }
    load_index_info->skipped = false;

    load_index_info->use_lazy_slot = CanLazyCreateSealedIndexSlot(
        load_index_info->field_id,
        load_index_info->warmup_policy,
        IsVectorDataType(load_index_info->field_type));
    if (load_index_info->use_lazy_slot) {
        load_index_info->cache_index.reset();
        return;
    }
    load_index_info->cache_index =
        prepared.CreateSlot(*load_index_info, ctx, op_ctx);
}

FieldDataPtr
bulk_script_field_data(
    milvus::OpContext* op_ctx,
    FieldId fieldId,
    DataType dataType,
    const int64_t* seg_offsets,
    int64_t count,
    const segcore::SegmentInternalInterface* segment,
    TargetBitmap& valid_view,
    const std::shared_ptr<const SegmentReadSnapshot>& read_snapshot) {
    return BulkSubscriptWithSnapshot(segment,
                                     read_snapshot,
                                     op_ctx,
                                     fieldId,
                                     dataType,
                                     seg_offsets,
                                     count,
                                     valid_view);
}

// sortEqualScoresOneNQ sorts an equal-score run within [nq_begin, nq_end) by
// PK ASC (and element_index ASC when element_level_ is set), using in-place
// cyclic permutation. Handles optional element_indices_ and
// composite_group_by_values_ fields.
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

            const bool has_element_level =
                search_result->element_level_ &&
                !search_result->element_indices_.empty();
            const bool has_group_by = search_result->HasGroupBy();

            std::sort(
                indices.begin(),
                indices.end(),
                [&search_result, start, has_element_level](size_t i, size_t j) {
                    const auto& pk_i = search_result->primary_keys_[start + i];
                    const auto& pk_j = search_result->primary_keys_[start + j];
                    if (pk_i != pk_j) {
                        return pk_i < pk_j;
                    }
                    if (has_element_level) {
                        return search_result->element_indices_[start + i] <
                               search_result->element_indices_[start + j];
                    }
                    return false;
                });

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
