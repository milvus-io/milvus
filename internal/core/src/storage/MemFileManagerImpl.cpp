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

#include "storage/MemFileManagerImpl.h"

#include <atomic>
#include <exception>
#include <future>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>

#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/FieldDataInterface.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "glog/logging.h"
#include "index/Utils.h"
#include "knowhere/binaryset.h"
#include "log/Log.h"
#include "milvus-storage/filesystem/fs.h"
#include "nlohmann/json.hpp"
#include "pb/schema.pb.h"
#include "storage/ChunkManager.h"
#include "storage/DataCodec.h"
#include "storage/FileManager.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::storage {

MemFileManagerImpl::MemFileManagerImpl(
    const FileManagerContext& fileManagerContext)
    : FileManagerImpl(fileManagerContext.fieldDataMeta,
                      fileManagerContext.indexMeta) {
    rcm_ = fileManagerContext.chunkManagerPtr;
    fs_ = fileManagerContext.fs;
    loon_ffi_properties_ = fileManagerContext.loon_ffi_properties;
    plugin_context_ = fileManagerContext.plugin_context;
    stats_base_path_ = fileManagerContext.stats_base_path;
    storage_column_mappings_ = fileManagerContext.storage_column_mappings;
    struct_text_source_ = fileManagerContext.struct_text_source;
}

bool
MemFileManagerImpl::AddFile(const std::string& filename /* unused */) noexcept {
    return false;
}

bool
MemFileManagerImpl::AddBinarySet(const BinarySet& binary_set,
                                 const std::string& prefix) {
    std::vector<const uint8_t*> data_slices;
    std::vector<int64_t> slice_sizes;
    std::vector<std::string> slice_names;

    auto AddBatchIndexFiles = [&]() {
        auto res = PutIndexData(rcm_.get(),
                                data_slices,
                                slice_sizes,
                                slice_names,
                                field_meta_,
                                index_meta_,
                                plugin_context_);
        for (auto& [file, size] : res) {
            remote_paths_to_size_[file] = size;
        }
    };

    int64_t batch_size = 0;
    for (const auto& iter : binary_set.binary_map_) {
        if (batch_size >= DEFAULT_FIELD_MAX_MEMORY_LIMIT) {
            AddBatchIndexFiles();
            data_slices.clear();
            slice_sizes.clear();
            slice_names.clear();
            batch_size = 0;
        }

        data_slices.emplace_back(iter.second->data.get());
        slice_sizes.emplace_back(iter.second->size);
        slice_names.emplace_back(prefix + "/" + iter.first);
        batch_size += iter.second->size;
        added_total_mem_size_ += iter.second->size;
    }

    if (data_slices.size() > 0) {
        AddBatchIndexFiles();
    }

    return true;
}

bool
MemFileManagerImpl::AddFileMeta(const FileMeta& file_meta) {
    return true;
}

bool
MemFileManagerImpl::AddFile(const BinarySet& binary_set) {
    return AddBinarySet(binary_set, GetRemoteIndexObjectPrefix());
}

bool
MemFileManagerImpl::AddTextLog(const BinarySet& binary_set) {
    return AddBinarySet(binary_set, GetRemoteTextLogPrefix());
}

bool
MemFileManagerImpl::LoadFile(const std::string& filename) noexcept {
    return true;
}

std::map<std::string, std::unique_ptr<DataCodec>>
MemFileManagerImpl::LoadIndexToMemory(
    const std::vector<std::string>& remote_files,
    milvus::proto::common::LoadPriority priority,
    const folly::CancellationToken& token) {
    std::map<std::string, std::unique_ptr<DataCodec>> file_to_index_data;
    auto parallel_degree =
        static_cast<uint64_t>(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);
    std::vector<std::string> batch_files;

    auto LoadBatchIndexFiles = [&]() {
        auto index_datas = GetObjectData(rcm_.get(),
                                         batch_files,
                                         milvus::PriorityForLoad(priority),
                                         /*is_field_data=*/true,
                                         /*array_type=*/std::nullopt,
                                         token);
        size_t idx = 0;
        storage::ProcessFuturesInOrder(
            index_datas, [&](std::unique_ptr<DataCodec> codec) {
                auto file_name = batch_files[idx].substr(
                    batch_files[idx].find_last_of('/') + 1);
                file_to_index_data[file_name] = std::move(codec);
                ++idx;
            });
    };

    for (auto& file : remote_files) {
        if (batch_files.size() >= parallel_degree) {
            LoadBatchIndexFiles();
            batch_files.clear();
        }
        batch_files.emplace_back(file);
    }

    if (batch_files.size() > 0) {
        LoadBatchIndexFiles();
    }

    AssertInfo(file_to_index_data.size() == remote_files.size(),
               "inconsistent file num and index data num!");
    return file_to_index_data;
}

std::vector<FieldDataPtr>
MemFileManagerImpl::CacheRawDataToMemory(const Config& config) {
    std::vector<FieldDataPtr> batches;
    IterateRawData(config, [&](FieldDataPtr data) {
        batches.emplace_back(std::move(data));
    });
    return batches;
}

void
MemFileManagerImpl::IterateRawData(
    const Config& config, const std::function<void(FieldDataPtr)>& consume) {
    // Native-list arrays with element_nullable need the typed Arrow list
    // decoder so element validity reaches text and scalar index builders.
    // Ordinary non-nullable array indexes use the existing row decoder.
    std::optional<proto::schema::TypeSchema> array_type;
    const auto& field = field_meta_.field_schema;
    if (field.data_type() == proto::schema::DataType::Array &&
        field.element_nullable()) {
        if (!IsStructSubField(field.name())) {
            ThrowInfo(Unsupported,
                      "cannot index top-level element-nullable ARRAY field {}",
                      field.name());
        }
        array_type = FieldMeta::ParseFrom(field).get_array_type_schema();
    }
    auto storage_version =
        index::GetValueFromConfig<int64_t>(config, STORAGE_VERSION_KEY)
            .value_or(0);
    const bool packed =
        storage_version == STORAGE_V2 || storage_version == STORAGE_V3;
    if (packed) {
        IteratePacked(config, array_type, consume);
    } else {
        IterateBinlogs(config, array_type, consume);
    }
}

int64_t
MemFileManagerImpl::CountMissingStructTextElements(const Config& config) {
    AssertInfo(struct_text_source_.has_value(),
               "struct text shape source is missing");
    const auto& field = field_meta_.field_schema;
    const auto field_meta = FieldMeta::ParseFrom(field);
    AssertInfo(field_meta.is_struct_varchar(),
               "struct text shape source requires VarChar child");
    const auto expected_rows =
        index::GetValueFromConfig<int64_t>(config, INDEX_NUM_ROWS_KEY)
            .value_or(0);
    AssertInfo(expected_rows >= 0, "negative struct text row count");

    const auto& source = *struct_text_source_;
    AssertInfo(!(source.sibling_field_schema.has_value() &&
                 !source.candidate_sibling_schemas.empty()),
               "struct text source cannot set both explicit sibling and "
               "candidate siblings");
    auto storage_version =
        index::GetValueFromConfig<int64_t>(config, STORAGE_VERSION_KEY)
            .value_or(0);
    const bool packed =
        storage_version == STORAGE_V2 || storage_version == STORAGE_V3;
    auto manifest_path =
        index::GetValueFromConfig<std::string>(config, SEGMENT_MANIFEST_KEY)
            .value_or("");

    std::optional<proto::schema::FieldSchema> resolved_sibling;
    if (source.sibling_field_schema.has_value()) {
        resolved_sibling = source.sibling_field_schema;
    } else if (!manifest_path.empty()) {
        resolved_sibling = storage::SelectPresentManifestField(
            manifest_path,
            loon_ffi_properties_,
            source.candidate_sibling_schemas,
            storage_column_mappings_);
    } else {
        AssertInfo(source.candidate_sibling_schemas.empty(),
                   "candidate struct text siblings require a manifest source");
    }
    if (!resolved_sibling.has_value()) {
        return 0;
    }

    const auto& sibling_schema = *resolved_sibling;
    const auto sibling_meta = FieldMeta::ParseFrom(sibling_schema);
    AssertInfo(
        GetStructNameForArrayField(sibling_meta) ==
                GetStructNameForArrayField(field_meta) &&
            sibling_schema.fieldid() != field.fieldid(),
        "struct text shape source is not a different child of the same struct");
    auto sibling_field = field_meta_;
    sibling_field.field_id = sibling_schema.fieldid();
    sibling_field.field_schema = sibling_schema;
    FileManagerContext context(sibling_field, index_meta_, rcm_, fs_);
    context.loon_ffi_properties = loon_ffi_properties_;
    context.plugin_context = plugin_context_;
    context.storage_column_mappings = storage_column_mappings_;
    MemFileManagerImpl sibling(context);
    auto sibling_config = config;
    sibling_config[INSERT_FILES_KEY] = source.sibling_insert_files;
    sibling_config[DATA_TYPE_KEY] = sibling_meta.get_data_type();
    sibling_config[ELEMENT_TYPE_KEY] = sibling_meta.get_element_type();
    sibling_config[DIM_KEY] = IsVectorDataType(sibling_meta.get_data_type())
                                  ? sibling_meta.get_dim()
                                  : 1;
    std::optional<proto::schema::TypeSchema> sibling_array_type;
    if (sibling_meta.get_data_type() == DataType::ARRAY &&
        sibling_meta.is_native_list_array()) {
        sibling_array_type = sibling_meta.get_array_type_schema();
    }
    int64_t decoded_rows = 0;
    int64_t total_elements = 0;
    auto count = [&](FieldDataPtr batch) {
        if (batch->Length() >
            static_cast<size_t>(expected_rows - decoded_rows)) {
            ThrowInfo(DataFormatBroken,
                      "struct text shape source decoded too many rows");
        }
        decoded_rows += batch->Length();
        total_elements +=
            storage::CountMissingStructTextElements(field_meta, batch);
    };
    if (packed) {
        sibling.IteratePacked(sibling_config, sibling_array_type, count);
    } else {
        sibling.IterateBinlogs(sibling_config, sibling_array_type, count);
    }
    if (decoded_rows != expected_rows) {
        ThrowInfo(DataFormatBroken,
                  "struct text shape source field {} decoded {} of {} rows",
                  sibling_schema.fieldid(),
                  decoded_rows,
                  expected_rows);
    }
    return total_elements;
}

static MissingFieldPolicy
IndexMissingFieldPolicy(const proto::schema::FieldSchema& field,
                        const Config& config) {
    if (field.data_type() == proto::schema::DataType::Array &&
        field.element_nullable() && IsStructSubField(field.name()) &&
        !index::GetValueFromConfig<bool>(config, "is_text_match")
             .value_or(false)) {
        return MissingFieldPolicy::SkipIndex;
    }
    return MissingFieldPolicy::ReturnEmpty;
}

void
MemFileManagerImpl::IterateBinlogs(
    const Config& config,
    const std::optional<proto::schema::TypeSchema>& array_type,
    const std::function<void(FieldDataPtr)>& consume) {
    auto insert_files = index::GetValueFromConfig<std::vector<std::string>>(
        config, INSERT_FILES_KEY);
    AssertInfo(insert_files.has_value(),
               "insert file paths is empty when build index");
    const auto& field = field_meta_.field_schema;
    if (insert_files->empty() && IndexMissingFieldPolicy(field, config) ==
                                     MissingFieldPolicy::SkipIndex) {
        ThrowInfo(DataIsEmpty, "field {} has no insert files", field.fieldid());
    }
    auto& remote_files = insert_files.value();
    SortBinlogPaths(remote_files);
    const auto bytes = config.value(INDEX_READ_BATCH_BYTES_KEY,
                                    int64_t{DEFAULT_FIELD_MAX_MEMORY_LIMIT});
    const auto parallel_degree = std::max<int64_t>(1, bytes / FILE_SLICE_SIZE);
    std::vector<std::string> batch_files;
    size_t count = 0;
    auto FetchRawData = [&]() {
        auto raw_datas = GetObjectData(rcm_.get(),
                                       batch_files,
                                       ThreadPoolPriority::HIGH,
                                       true,
                                       array_type);
        storage::ProcessFuturesInOrder(raw_datas,
                                       [&](std::unique_ptr<DataCodec> codec) {
                                           consume(codec->GetFieldData());
                                           ++count;
                                       });
    };

    for (auto& file : remote_files) {
        if (batch_files.size() >= parallel_degree) {
            FetchRawData();
            batch_files.clear();
        }
        batch_files.emplace_back(file);
    }
    if (batch_files.size() > 0) {
        FetchRawData();
    }

    AssertInfo(count == remote_files.size(),
               "inconsistent file num and raw data num!");
}

void
MemFileManagerImpl::IteratePacked(
    const Config& config,
    const std::optional<proto::schema::TypeSchema>& array_type,
    const std::function<void(FieldDataPtr)>& consume) {
    auto data_type = index::GetValueFromConfig<DataType>(config, DATA_TYPE_KEY);
    AssertInfo(data_type.has_value(),
               "[StorageV2] data type is empty when build index");
    auto element_type =
        index::GetValueFromConfig<DataType>(config, ELEMENT_TYPE_KEY);
    AssertInfo(element_type.has_value(),
               "[StorageV2] element type is empty when build index");
    auto dim = index::GetValueFromConfig<int64_t>(config, DIM_KEY).value_or(0);
    auto segment_insert_files =
        index::GetValueFromConfig<std::vector<std::vector<std::string>>>(
            config, SEGMENT_INSERT_FILES_KEY);
    auto manifest =
        index::GetValueFromConfig<std::string>(config, SEGMENT_MANIFEST_KEY);
    AssertInfo(segment_insert_files.has_value() || manifest.has_value(),
               "[StorageV2] insert file paths and manifest for storage v2 is "
               "empty when build index");
    const auto& field = field_meta_.field_schema;
    const bool is_text_match =
        index::GetValueFromConfig<bool>(config, "is_text_match")
            .value_or(false);
    const auto missing_policy = IndexMissingFieldPolicy(field, config);
    // use manifest file for storage v2
    auto manifest_path_str = manifest.value_or("");
    if (manifest_path_str != "") {
        AssertInfo(loon_ffi_properties_ != nullptr,
                   "[StorageV2] loon ffi properties is null when build index "
                   "with manifest");
        auto storage_column_mapping =
            GetStorageColumnMapping(field_meta_.field_id);
        auto is_external_field =
            storage_column_mapping.has_value()
                ? storage_column_mapping->is_external_column
                : !field_meta_.field_schema.external_field().empty();
        if (data_type.value() == DataType::TEXT && !is_external_field &&
            is_text_match) {
            auto batches = GetTextFieldDatasFromManifest(
                manifest_path_str, loon_ffi_properties_, field_meta_);
            for (auto& batch : batches) {
                consume(std::move(batch));
            }
            return;
        }
        IterateFieldDataFromManifest(manifest_path_str,
                                     loon_ffi_properties_,
                                     field_meta_,
                                     data_type,
                                     dim,
                                     element_type,
                                     storage_column_mapping,
                                     consume,
                                     0,
                                     0,
                                     0,
                                     array_type,
                                     missing_policy);
        return;
    }

    IterateFieldDataFromStorageV2(
        *segment_insert_files,
        field_meta_.field_id,
        *data_type,
        *element_type,
        dim,
        fs_,
        consume,
        config.value(INDEX_READ_BATCH_BYTES_KEY,
                     int64_t{DEFAULT_FIELD_MAX_MEMORY_LIMIT}),
        array_type,
        missing_policy);
}

template <DataType T>
std::vector<std::vector<uint32_t>>
GetOptFieldIvfDataImpl(const std::vector<FieldDataPtr>& field_datas,
                       std::optional<std::span<const bool>> vector_validity) {
    if (field_datas.empty()) {
        return {};
    }
    using FieldDataT = DataTypeNativeOrVoid<T>;
    std::unordered_map<FieldDataT, std::vector<uint32_t>> mp;
    // Scalar rows use segment offsets. Knowhere groups index the compact vector tensor.
    size_t logical_row = 0;
    size_t physical_row = 0;
    for (const auto& field_data : field_datas) {
        const auto rows = field_data->get_num_rows();
        if (vector_validity && rows > vector_validity->size() - logical_row) {
            ThrowInfo(DataFormatBroken,
                      "partition key exceeds the vector row count");
        }
        for (size_t i = 0; i < rows; ++i, ++logical_row) {
            if (vector_validity && !(*vector_validity)[logical_row]) {
                continue;
            }
            if (physical_row > std::numeric_limits<uint32_t>::max()) {
                ThrowInfo(Unsupported,
                          "partition key vector ID exceeds uint32");
            }
            auto val =
                *reinterpret_cast<const FieldDataT*>(field_data->RawValue(i));
            mp[val].push_back(static_cast<uint32_t>(physical_row++));
        }
    }
    if (vector_validity && logical_row != vector_validity->size()) {
        ThrowInfo(DataFormatBroken,
                  "partition key has {} rows, expected {}",
                  logical_row,
                  vector_validity->size());
    }

    // opt field data is not used if there is only one value
    if (mp.size() <= 1) {
        return {};
    }
    std::vector<std::vector<uint32_t>> scalar_info;
    scalar_info.reserve(mp.size());
    for (auto& [field_id, tup] : mp) {
        scalar_info.emplace_back(std::move(tup));
    }
    LOG_INFO("Get opt fields with {} categories", scalar_info.size());
    return scalar_info;
}

std::vector<std::vector<uint32_t>>
GetOptFieldIvfData(const DataType& dt,
                   const std::vector<FieldDataPtr>& field_datas,
                   std::optional<std::span<const bool>> vector_validity) {
    switch (dt) {
        case DataType::BOOL:
            return GetOptFieldIvfDataImpl<DataType::BOOL>(field_datas,
                                                          vector_validity);
        case DataType::INT8:
            return GetOptFieldIvfDataImpl<DataType::INT8>(field_datas,
                                                          vector_validity);
        case DataType::INT16:
            return GetOptFieldIvfDataImpl<DataType::INT16>(field_datas,
                                                           vector_validity);
        case DataType::INT32:
            return GetOptFieldIvfDataImpl<DataType::INT32>(field_datas,
                                                           vector_validity);
        case DataType::TIMESTAMPTZ:
            return GetOptFieldIvfDataImpl<DataType::TIMESTAMPTZ>(
                field_datas, vector_validity);
        case DataType::INT64:
            return GetOptFieldIvfDataImpl<DataType::INT64>(field_datas,
                                                           vector_validity);
        case DataType::FLOAT:
            return GetOptFieldIvfDataImpl<DataType::FLOAT>(field_datas,
                                                           vector_validity);
        case DataType::DOUBLE:
            return GetOptFieldIvfDataImpl<DataType::DOUBLE>(field_datas,
                                                            vector_validity);
        case DataType::STRING:
            return GetOptFieldIvfDataImpl<DataType::STRING>(field_datas,
                                                            vector_validity);
        case DataType::VARCHAR:
            return GetOptFieldIvfDataImpl<DataType::VARCHAR>(field_datas,
                                                             vector_validity);
        default:
            LOG_WARN("Unsupported data type in optional scalar field: ", dt);
            return {};
    }
    return {};
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::CacheOptFieldToMemory(
    const Config& config,
    std::optional<std::span<const bool>> vector_validity) {
    auto storage_version =
        index::GetValueFromConfig<int64_t>(config, STORAGE_VERSION_KEY)
            .value_or(0);
    if (storage_version == STORAGE_V3) {
        return cache_opt_field_memory_v3(config, vector_validity);
    }
    if (storage_version == STORAGE_V2) {
        return cache_opt_field_memory_v2(config, vector_validity);
    }
    return cache_opt_field_memory(config, vector_validity);
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::cache_opt_field_memory(
    const Config& config,
    std::optional<std::span<const bool>> vector_validity) {
    std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>> res;
    auto opt_fields =
        index::GetValueFromConfig<OptFieldT>(config, VEC_OPT_FIELDS);
    if (!opt_fields.has_value()) {
        return res;
    }
    auto& fields_map = opt_fields.value();
    auto num_of_fields = fields_map.size();
    if (0 == num_of_fields) {
        return {};
    } else if (num_of_fields > 1) {
        ThrowInfo(
            ErrorCode::NotImplemented,
            "vector index build with multiple fields is not supported yet");
    }

    for (auto& [field_id, tup] : fields_map) {
        const auto& field_type = std::get<1>(tup);
        auto& field_paths = std::get<3>(tup);
        if (0 == field_paths.size()) {
            LOG_WARN("optional field {} has no data", field_id);
            return {};
        }

        SortByPath(field_paths);
        std::vector<FieldDataPtr> field_datas =
            FetchFieldData(rcm_.get(), field_paths);
        res[field_id] =
            GetOptFieldIvfData(field_type, field_datas, vector_validity);
    }
    return res;
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::cache_opt_field_memory_v2(
    const Config& config,
    std::optional<std::span<const bool>> vector_validity) {
    auto opt_fields =
        index::GetValueFromConfig<OptFieldT>(config, VEC_OPT_FIELDS);
    if (!opt_fields.has_value()) {
        return {};
    }
    auto& fields_map = opt_fields.value();
    auto num_of_fields = fields_map.size();
    if (0 == num_of_fields) {
        return {};
    } else if (num_of_fields > 1) {
        ThrowInfo(
            ErrorCode::NotImplemented,
            "vector index build with multiple fields is not supported yet");
    }

    auto segment_insert_files =
        index::GetValueFromConfig<std::vector<std::vector<std::string>>>(
            config, SEGMENT_INSERT_FILES_KEY);
    AssertInfo(segment_insert_files.has_value(),
               "insert file paths for storage v2 is empty when build index");
    auto& remote_files = segment_insert_files.value();
    for (auto& files : remote_files) {
        SortByPath(files);
    }

    std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>> res;
    for (auto& [field_id, tup] : fields_map) {
        const auto& field_type = std::get<1>(tup);
        const auto& element_type = std::get<2>(tup);

        auto field_datas = GetFieldDatasFromStorageV2(
            remote_files, field_id, field_type, element_type, 1, fs_);

        res[field_id] =
            GetOptFieldIvfData(field_type, field_datas, vector_validity);
    }
    return res;
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::cache_opt_field_memory_v3(
    const Config& config,
    std::optional<std::span<const bool>> vector_validity) {
    auto opt_fields =
        index::GetValueFromConfig<OptFieldT>(config, VEC_OPT_FIELDS);
    if (!opt_fields.has_value()) {
        return {};
    }
    auto& fields_map = opt_fields.value();
    auto num_of_fields = fields_map.size();
    if (0 == num_of_fields) {
        return {};
    } else if (num_of_fields > 1) {
        ThrowInfo(
            ErrorCode::NotImplemented,
            "vector index build with multiple fields is not supported yet");
    }

    auto manifest =
        index::GetValueFromConfig<std::string>(config, SEGMENT_MANIFEST_KEY);
    AssertInfo(manifest.has_value() && manifest.value() != "",
               "[StorageV3] manifest path is empty when build index");
    auto manifest_path_str = manifest.value();
    AssertInfo(loon_ffi_properties_ != nullptr,
               "[StorageV3] loon ffi properties is null when build index "
               "with manifest");

    std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>> res;
    for (auto& [field_id, tup] : fields_map) {
        const auto& field_type = std::get<1>(tup);
        const auto& element_type = std::get<2>(tup);

        // compose field schema for optional field
        proto::schema::FieldSchema field_schema;
        field_schema.set_fieldid(field_id);
        field_schema.set_nullable(true);  // use always nullable
        milvus::storage::FieldDataMeta field_meta{field_meta_.collection_id,
                                                  field_meta_.partition_id,
                                                  field_meta_.segment_id,
                                                  field_id,
                                                  field_schema};
        auto field_datas =
            GetFieldDatasFromManifest(manifest_path_str,
                                      loon_ffi_properties_,
                                      field_meta,
                                      field_type,
                                      1,  // scalar field
                                      element_type,
                                      GetStorageColumnMapping(field_id));

        res[field_id] =
            GetOptFieldIvfData(field_type, field_datas, vector_validity);
    }
    return res;
}

std::optional<bool>
MemFileManagerImpl::IsExisted(const std::string& filename) noexcept {
    // TODO: implement this interface
    return false;
}

bool
MemFileManagerImpl::RemoveFile(const std::string& filename) noexcept {
    // TODO: implement this interface
    return false;
}

}  // namespace milvus::storage
