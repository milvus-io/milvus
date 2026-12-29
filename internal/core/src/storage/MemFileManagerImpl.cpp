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
#include <folly/futures/Future.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>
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
#include "common/FieldDataInterface.h"
#include "common/Types.h"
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
#include "storage/LegacyIndexFileIO.h"
#include "storage/ThreadPools.h"
#include "storage/LoadScheduling.h"
#include "storage/ForegroundReadWindow.h"
#include "storage/EntryStreamUtils.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::storage {

MemFileManagerImpl::MemFileManagerImpl(
    const FileManagerContext& fileManagerContext)
    : FileManagerImpl(fileManagerContext.fieldDataMeta,
                      fileManagerContext.indexMeta,
                      fileManagerContext.use_async_load) {
    rcm_ = fileManagerContext.chunkManagerPtr;
    fs_ = fileManagerContext.fs;
    loon_ffi_properties_ = fileManagerContext.loon_ffi_properties;
    plugin_context_ = fileManagerContext.plugin_context;
    stats_base_path_ = fileManagerContext.stats_base_path;
    storage_column_mappings_ = fileManagerContext.storage_column_mappings;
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
    const std::vector<std::string>& files,
    milvus::proto::common::LoadPriority priority,
    folly::CancellationToken token) {
    return folly::coro::blockingWait(LoadIndexToMemoryAsync(
        files, ToLoadSchedulingPriority(priority), token));
}

folly::coro::Task<std::map<std::string, std::unique_ptr<DataCodec>>>
MemFileManagerImpl::LoadIndexToMemoryAsync(
    const std::vector<std::string>& files,
    LoadSchedulingPriority scheduling_priority,
    folly::CancellationToken token) {
    const auto priority = scheduling_priority == LoadSchedulingPriority::Low
                              ? proto::common::LoadPriority::LOW
                              : proto::common::LoadPriority::HIGH;
    const auto caller_token =
        co_await folly::coro::co_current_cancellation_token;
    token = folly::cancellation_token_merge(token, caller_token);
    std::map<std::string, std::unique_ptr<DataCodec>> result;
    const auto parallel_degree =
        std::max<size_t>(1,
                         DEFAULT_FIELD_MAX_MEMORY_LIMIT /
                             std::max<int64_t>(1, FILE_SLICE_SIZE.load()));
    ForegroundReadWindow window(scheduling_priority);
    auto read_foreground = [&](size_t index,
                               ForegroundReadWindow::Permit permit)
        -> folly::coro::Task<std::unique_ptr<DataCodec>> {
        auto release = std::move(permit).Start();
        co_return co_await ReadLegacyIndexFileAsync(
            *rcm_, files[index], priority, token);
    };
    auto worker = BindLoadWorker(PriorityForLoad(scheduling_priority),
                                 scheduling_priority);
    for (size_t begin = 0; begin < files.size();) {
        const auto count = std::min(parallel_degree, files.size() - begin);
        std::vector<folly::SemiFuture<std::unique_ptr<DataCodec>>> futures;
        futures.reserve(count);
        std::exception_ptr error;
        try {
            for (size_t i = 0; i < count; ++i) {
                if (window.Enabled() && !(co_await window.Acquire())) {
                    break;
                }
                ThrowIfCancelled(token, "legacy index download");
                auto read =
                    window.Enabled()
                        ? read_foreground(begin + i, window.TakePermit())
                        : ReadLegacyIndexFileAsync(
                              *rcm_, files[begin + i], priority, token);
                futures.push_back(
                    folly::coro::co_withExecutor(worker.copy(), std::move(read))
                        .start());
            }
        } catch (...) {
            error = std::current_exception();
        }
        for (size_t i = 0; i < futures.size(); ++i) {
            auto read = co_await folly::coro::co_awaitTry(
                folly::coro::co_withCancellation(folly::CancellationToken{},
                                                 std::move(futures[i])));
            if (read.hasException()) {
                if (!error)
                    error = read.exception().to_exception_ptr();
            } else if (!error) {
                try {
                    const auto& path = files[begin + i];
                    result[path.substr(path.find_last_of('/') + 1)] =
                        std::move(read).value();
                } catch (...) {
                    error = std::current_exception();
                }
            }
        }
        if (error)
            std::rethrow_exception(error);
        begin += count;
    }
    if (result.size() != files.size()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "inconsistent file num and index data num!");
    }
    co_return result;
}

std::vector<FieldDataPtr>
MemFileManagerImpl::CacheRawDataToMemory(const Config& config) {
    auto storage_version =
        index::GetValueFromConfig<int64_t>(config, STORAGE_VERSION_KEY)
            .value_or(0);
    if (storage_version == STORAGE_V2 || storage_version == STORAGE_V3) {
        return cache_raw_data_to_memory_storage_v2(config);
    }
    return cache_raw_data_to_memory_internal(config);
}

std::vector<FieldDataPtr>
MemFileManagerImpl::cache_raw_data_to_memory_internal(const Config& config) {
    auto insert_files = index::GetValueFromConfig<std::vector<std::string>>(
        config, INSERT_FILES_KEY);
    AssertInfo(insert_files.has_value(),
               "insert file paths is empty when build index");
    auto& remote_files = insert_files.value();
    SortByPath(remote_files);

    auto parallel_degree =
        uint64_t(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);
    std::vector<std::string> batch_files;
    std::vector<FieldDataPtr> field_datas;

    auto FetchRawData = [&]() {
        auto raw_datas = GetObjectData(rcm_.get(), batch_files);
        storage::ProcessFuturesInOrder(
            raw_datas, [&](std::unique_ptr<DataCodec> codec) {
                field_datas.emplace_back(codec->GetFieldData());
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

    if (!(field_datas.size() == remote_files.size())) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "inconsistent file num and raw data num!");
    }
    return field_datas;
}

std::vector<FieldDataPtr>
MemFileManagerImpl::cache_raw_data_to_memory_storage_v2(const Config& config) {
    auto data_type = index::GetValueFromConfig<DataType>(config, DATA_TYPE_KEY);
    AssertInfo(data_type.has_value(),
               "[StorageV2] data type is empty when build index");
    auto element_type =
        index::GetValueFromConfig<DataType>(config, ELEMENT_TYPE_KEY);
    AssertInfo(element_type.has_value(),
               "[StorageV2] element type is empty when build index");
    auto dim = index::GetValueFromConfig<int64_t>(config, DIM_KEY).value_or(0);
    auto max_rows =
        index::GetValueFromConfig<int64_t>(config, NUM_ROWS_KEY).value_or(0);
    auto offset =
        index::GetValueFromConfig<int64_t>(config, OFFSET_KEY).value_or(0);
    // max_rows and offset are read as signed values but the storage-v2 /
    // manifest readers below take size_t. Validate the pagination range
    // BEFORE the implicit signed->unsigned conversion at the call sites:
    //   - A negative value would wrap to a huge size_t, turning a malformed
    //     parameter into a full-column read (or an out-of-range manifest row
    //     index) instead of a clean rejection.
    //   - Both readers treat max_rows == 0 as "read the whole column" and
    //     ignore offset, so `offset > 0 && max_rows == 0` would silently drop
    //     the requested offset and read everything. Reject it rather than
    //     honoring a request the readers cannot express.
    // num_rows / offset are not API-caller input: they are produced by the
    // index-build code that assembles this config (a Milvus-internal caller,
    // not the end user), so a bad value is a Milvus bug and is reported as
    // UnexpectedError (System), the same class as the sibling
    // data-type / element-type checks above. InvalidParameter would cross
    // the cgo boundary as an InputError and pin the failure on the user's
    // request, which is the classification this file must not make for a
    // value the user never supplied.
    if (max_rows < 0) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "[StorageV2] num_rows must be non-negative, got: {}",
                  max_rows);
    }
    if (offset < 0) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "[StorageV2] offset must be non-negative, got: {}",
                  offset);
    }
    if (offset > 0 && max_rows == 0) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "[StorageV2] offset ({}) requires a positive num_rows; "
                  "num_rows == 0 selects a full-column read and ignores "
                  "offset",
                  offset);
    }
    auto segment_insert_files =
        index::GetValueFromConfig<std::vector<std::vector<std::string>>>(
            config, SEGMENT_INSERT_FILES_KEY);
    auto manifest =
        index::GetValueFromConfig<std::string>(config, SEGMENT_MANIFEST_KEY);
    AssertInfo(segment_insert_files.has_value() || manifest.has_value(),
               "[StorageV2] insert file paths and manifest for storage v2 is "
               "empty when build index");
    // use manifest file for storage v2
    auto manifest_path_str = manifest.value_or("");
    if (manifest_path_str != "") {
        AssertInfo(loon_ffi_properties_ != nullptr,
                   "[StorageV2] loon ffi properties is null when build index "
                   "with manifest");
        auto storage_column_mapping =
            GetStorageColumnMapping(field_meta_.field_id);
        auto is_text_match =
            index::GetValueFromConfig<bool>(config, "is_text_match")
                .value_or(false);
        auto is_external_field =
            storage_column_mapping.has_value()
                ? storage_column_mapping->is_external_column
                : !field_meta_.field_schema.external_field().empty();
        if (data_type.value() == DataType::TEXT && !is_external_field &&
            is_text_match) {
            return GetTextFieldDatasFromManifest(
                manifest_path_str, loon_ffi_properties_, field_meta_);
        }
        return GetFieldDatasFromManifest(manifest_path_str,
                                         loon_ffi_properties_,
                                         field_meta_,
                                         data_type,
                                         dim,
                                         element_type,
                                         max_rows,
                                         offset,
                                         storage_column_mapping);
    }

    auto& remote_files = segment_insert_files.value();
    auto field_datas = GetFieldDatasFromStorageV2(remote_files,
                                                  field_meta_.field_id,
                                                  data_type.value(),
                                                  element_type.value(),
                                                  dim,
                                                  fs_,
                                                  max_rows,
                                                  offset);
    // field data list could differ for storage v2 group list
    return field_datas;
}

template <DataType T>
std::vector<std::vector<uint32_t>>
GetOptFieldIvfDataImpl(const std::vector<FieldDataPtr>& field_datas) {
    using FieldDataT = DataTypeNativeOrVoid<T>;
    std::unordered_map<FieldDataT, std::vector<uint32_t>> mp;
    uint32_t offset = 0;
    for (const auto& field_data : field_datas) {
        for (int64_t i = 0; i < field_data->get_num_rows(); ++i) {
            auto val =
                *reinterpret_cast<const FieldDataT*>(field_data->RawValue(i));
            mp[val].push_back(offset++);
        }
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
                   const std::vector<FieldDataPtr>& field_datas) {
    switch (dt) {
        case DataType::BOOL:
            return GetOptFieldIvfDataImpl<DataType::BOOL>(field_datas);
        case DataType::INT8:
            return GetOptFieldIvfDataImpl<DataType::INT8>(field_datas);
        case DataType::INT16:
            return GetOptFieldIvfDataImpl<DataType::INT16>(field_datas);
        case DataType::INT32:
            return GetOptFieldIvfDataImpl<DataType::INT32>(field_datas);
        case DataType::TIMESTAMPTZ:
            return GetOptFieldIvfDataImpl<DataType::TIMESTAMPTZ>(field_datas);
        case DataType::INT64:
            return GetOptFieldIvfDataImpl<DataType::INT64>(field_datas);
        case DataType::FLOAT:
            return GetOptFieldIvfDataImpl<DataType::FLOAT>(field_datas);
        case DataType::DOUBLE:
            return GetOptFieldIvfDataImpl<DataType::DOUBLE>(field_datas);
        case DataType::STRING:
            return GetOptFieldIvfDataImpl<DataType::STRING>(field_datas);
        case DataType::VARCHAR:
            return GetOptFieldIvfDataImpl<DataType::VARCHAR>(field_datas);
        default:
            LOG_WARN("Unsupported data type in optional scalar field: ", dt);
            return {};
    }
    return {};
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::CacheOptFieldToMemory(const Config& config) {
    auto storage_version =
        index::GetValueFromConfig<int64_t>(config, STORAGE_VERSION_KEY)
            .value_or(0);
    if (storage_version == STORAGE_V3) {
        return cache_opt_field_memory_v3(config);
    }
    if (storage_version == STORAGE_V2) {
        return cache_opt_field_memory_v2(config);
    }
    return cache_opt_field_memory(config);
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::cache_opt_field_memory(const Config& config) {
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
        res[field_id] = GetOptFieldIvfData(field_type, field_datas);
    }
    return res;
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::cache_opt_field_memory_v2(const Config& config) {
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

    std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>> res;
    for (auto& [field_id, tup] : fields_map) {
        const auto& field_type = std::get<1>(tup);
        const auto& element_type = std::get<2>(tup);

        auto field_datas = GetFieldDatasFromStorageV2(
            remote_files, field_id, field_type, element_type, 1, fs_);

        res[field_id] = GetOptFieldIvfData(field_type, field_datas);
    }
    return res;
}

std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>
MemFileManagerImpl::cache_opt_field_memory_v3(const Config& config) {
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
                                      0,
                                      0,
                                      GetStorageColumnMapping(field_id));

        res[field_id] = GetOptFieldIvfData(field_type, field_datas);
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
