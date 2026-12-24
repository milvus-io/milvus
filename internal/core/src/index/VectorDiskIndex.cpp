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

#include "index/VectorDiskIndex.h"

#include <math.h>
#include <string.h>
#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iosfwd>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>

#include "common/Consts.h"
#include "common/FastMem.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/RangeSearchHelper.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "filemanager/FileManager.h"
#include "fmt/core.h"
#include "glog/logging.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/VectorIndexValidDataUtils.h"
#include "knowhere/emb_list_utils.h"
#include "knowhere/binaryset.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/dataset.h"
#include "knowhere/index/index_factory.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "opentelemetry/trace/span.h"
#include "opentelemetry/trace/tracer.h"
#include "pb/common.pb.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::index {

#define kSearchListMaxValue1 200    // used if tok <= 20
#define kSearchListMaxValue2 65535  // used for topk > 20
#define kPrepareDim 100
#define kPrepareRows 1

namespace {

constexpr const char* EMPTY_EMB_LIST_OFFSET_KEY = "empty_emb_list_offsets";

struct EmptyEmbListState {
    int64_t dim = 0;
    std::vector<size_t> offsets;
};

class DiskEmptyVectorIterator : public knowhere::IndexNode::iterator {
 public:
    knowhere::expected<std::pair<int64_t, float>>
    Next() noexcept override {
        return knowhere::expected<std::pair<int64_t, float>>::Err(
            knowhere::Status::knowhere_inner_error,
            "empty vector iterator has no next result");
    }

    knowhere::expected<bool>
    HasNext() noexcept override {
        return false;
    }
};

template <typename LocalChunkManagerPtr>
void
WriteDiskEmptyEmbListOffsets(const LocalChunkManagerPtr& local_chunk_manager,
                             const std::string& empty_offsets_path,
                             int64_t dim,
                             const std::vector<size_t>& offsets) {
    AssertInfo(dim > 0, "empty emb_list dim is invalid");
    AssertInfo(!offsets.empty() && offsets.front() == 0,
               "empty emb_list offsets are invalid");
    AssertInfo(offsets.back() == 0,
               "empty emb_list offsets must have no flattened vectors");

    if (!local_chunk_manager->Exist(empty_offsets_path)) {
        local_chunk_manager->CreateFile(empty_offsets_path);
    }

    auto count = static_cast<uint64_t>(offsets.size());
    int64_t write_pos = 0;
    local_chunk_manager->Write(
        empty_offsets_path, write_pos, &dim, sizeof(int64_t));
    write_pos += sizeof(int64_t);
    local_chunk_manager->Write(
        empty_offsets_path, write_pos, &count, sizeof(uint64_t));
    write_pos += sizeof(uint64_t);
    local_chunk_manager->Write(empty_offsets_path,
                               write_pos,
                               const_cast<size_t*>(offsets.data()),
                               offsets.size() * sizeof(size_t));
}

template <typename LocalChunkManagerPtr>
std::optional<EmptyEmbListState>
ReadDiskEmptyEmbListOffsets(const LocalChunkManagerPtr& local_chunk_manager,
                            const std::string& empty_offsets_path) {
    if (!local_chunk_manager->Exist(empty_offsets_path)) {
        return std::nullopt;
    }

    auto file_size = local_chunk_manager->Size(empty_offsets_path);
    AssertInfo(file_size >= sizeof(int64_t) + sizeof(uint64_t),
               "empty emb_list offsets file is too small");

    int64_t read_pos = 0;
    int64_t dim = 0;
    local_chunk_manager->Read(
        empty_offsets_path, read_pos, &dim, sizeof(int64_t));
    read_pos += sizeof(int64_t);

    uint64_t wire_count = 0;
    local_chunk_manager->Read(
        empty_offsets_path, read_pos, &wire_count, sizeof(uint64_t));
    read_pos += sizeof(uint64_t);

    auto count = FromValidDataCount(wire_count);
    AssertInfo(count > 0, "empty emb_list offsets count is invalid");
    AssertInfo(file_size >= read_pos + count * sizeof(size_t),
               "empty emb_list offsets payload is too small");

    std::vector<size_t> offsets(count);
    local_chunk_manager->Read(
        empty_offsets_path, read_pos, offsets.data(), count * sizeof(size_t));
    AssertInfo(offsets.front() == 0, "empty emb_list offsets must start at 0");
    AssertInfo(offsets.back() == 0,
               "empty emb_list offsets must have no flattened vectors");
    return EmptyEmbListState{dim, std::move(offsets)};
}

size_t
GetEmbListNumOffsets(const DatasetPtr& dataset,
                     const size_t* offsets,
                     size_t total_vectors) {
    AssertInfo(total_vectors > 0,
               "embedding list offset count requires non-empty vectors");
    auto num_queries = dataset->Get<int64_t>(knowhere::meta::NQ);
    AssertInfo(num_queries > 0, "embedding list build query count is missing");
    AssertInfo(offsets[num_queries] == total_vectors,
               "embedding list build offsets are inconsistent with "
               "flattened rows: nq={}, terminal_offset={}, rows={}",
               num_queries,
               offsets[num_queries],
               total_vectors);
    return static_cast<size_t>(num_queries) + 1;
}

template <typename LocalChunkManagerPtr>
OwnedValidData
ReadDiskValidData(const LocalChunkManagerPtr& local_chunk_manager,
                  const std::string& valid_data_path) {
    OwnedValidData valid_data;
    if (!local_chunk_manager->Exist(valid_data_path)) {
        return valid_data;
    }

    valid_data.found = true;
    auto file_size = local_chunk_manager->Size(valid_data_path);
    AssertInfo(file_size >= sizeof(uint64_t),
               "nullable vector disk valid_data file is too small");
    uint64_t wire_count = 0;
    local_chunk_manager->Read(
        valid_data_path, 0, &wire_count, sizeof(uint64_t));
    valid_data.count = FromValidDataCount(wire_count);
    valid_data.bitmap.resize(GetValidDataBitmapSize(valid_data.count));
    AssertInfo(file_size >= sizeof(uint64_t) + valid_data.bitmap.size(),
               "nullable vector disk valid_data bitmap file is too small");
    if (!valid_data.bitmap.empty()) {
        local_chunk_manager->Read(valid_data_path,
                                  sizeof(uint64_t),
                                  valid_data.bitmap.data(),
                                  valid_data.bitmap.size());
    }
    return valid_data;
}

void
ApplyDiskAnnBuildThreadConfig(const IndexType& index_type,
                              knowhere::Json& build_config) {
    if (index_type != knowhere::IndexEnum::INDEX_DISKANN) {
        return;
    }

    auto num_threads = GetValueFromConfig<std::string>(
        build_config, DISK_ANN_BUILD_THREAD_NUM);
    AssertInfo(num_threads.has_value(),
               "param {} is empty",
               DISK_ANN_BUILD_THREAD_NUM);
    build_config[DISK_ANN_THREADS_NUM] = std::atoi(num_threads.value().c_str());
}

template <typename LocalChunkManagerPtr>
void
WriteDiskValidData(const LocalChunkManagerPtr& local_chunk_manager,
                   const std::string& valid_data_path,
                   const knowhere::Index<knowhere::IndexNode>& index) {
    auto validity = ExportValidData(index);
    AssertInfo(validity.has_value(), "nullable validity is missing");
    auto wire_count = validity->logical_row_count;
    auto& packed_data = validity->packed_bits;
    if (!local_chunk_manager->Exist(valid_data_path)) {
        local_chunk_manager->CreateFile(valid_data_path);
    }
    local_chunk_manager->Write(
        valid_data_path, 0, &wire_count, sizeof(uint64_t));
    if (!packed_data.empty()) {
        local_chunk_manager->Write(valid_data_path,
                                   sizeof(uint64_t),
                                   packed_data.data(),
                                   packed_data.size());
    }
}

}  // namespace

template <typename T>
VectorDiskAnnIndex<T>::VectorDiskAnnIndex(
    DataType elem_type,
    const IndexType& index_type,
    const MetricType& metric_type,
    const IndexVersion& version,
    const storage::FileManagerContext& file_manager_context)
    : VectorIndex(index_type, metric_type),
      build_context_(file_manager_context),
      elem_type_(elem_type) {
    CheckMetricTypeSupport<T>(metric_type);
    file_manager_ =
        std::make_shared<storage::DiskFileManagerImpl>(file_manager_context);
    AssertInfo(file_manager_ != nullptr, "create file manager failed!");
    auto local_chunk_manager =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_index_path_prefix = file_manager_->GetLocalIndexObjectPrefix();

    // As we have guarded dup-load in QueryNode,
    // this assertion failed only if the Milvus rebooted in the same pod,
    // need to remove these files then re-load the segment
    if (local_chunk_manager->Exist(local_index_path_prefix)) {
        local_chunk_manager->RemoveDir(local_index_path_prefix);
    }
    CheckCompatible(version);
    local_chunk_manager->CreateDir(local_index_path_prefix);
    auto diskann_index_pack =
        knowhere::Pack(std::shared_ptr<milvus::FileManager>(file_manager_));
    auto get_index_obj = knowhere::IndexFactory::Instance().Create<T>(
        GetIndexType(), version, diskann_index_pack);
    if (get_index_obj.has_value()) {
        index_ = get_index_obj.value();
    } else {
        auto err = get_index_obj.error();
        if (err == knowhere::Status::invalid_index_error) {
            ThrowInfo(ErrorCode::Unsupported, get_index_obj.what());
        }
        ThrowInfo(ErrorCode::KnowhereError, get_index_obj.what());
    }
}

template <typename T>
void
VectorDiskAnnIndex<T>::Load(const BinarySet& binary_set /* not used */,
                            const Config& config) {
    Load(milvus::tracer::TraceContext{}, config);
}

template <typename T>
void
VectorDiskAnnIndex<T>::Load(milvus::tracer::TraceContext ctx,
                            const Config& config) {
    knowhere::Json load_config = update_load_json(config);

    // start read file span with active scope
    {
        auto read_file_span =
            milvus::tracer::StartSpan("SegCoreReadDiskIndexFile", &ctx);
        opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>
            read_file_nostd_span(read_file_span);
        auto read_scope =
            opentelemetry::trace::Tracer::WithActiveSpan(read_file_nostd_span);
        auto index_files =
            GetValueFromConfig<std::vector<std::string>>(config, "index_files");
        AssertInfo(index_files.has_value(),
                   "index file paths is empty when load disk ann index data");
        auto load_priority =
            GetValueFromConfig<milvus::proto::common::LoadPriority>(
                config, milvus::LOAD_PRIORITY)
                .value_or(milvus::proto::common::LoadPriority::HIGH);
        const bool empty_index = std::any_of(
            index_files->begin(), index_files->end(), [](const auto& file) {
                return GetIndexFileName(file).starts_with(
                    std::string(EMPTY_EMB_LIST_OFFSET_KEY) + "_");
            });
        // Even streaming backends need the local empty-index marker before
        // deciding whether any backend payload should be loaded.
        auto cache_files = GetCacheFilesForDiskIndexLoad(
            index_files.value(), index_.LoadIndexWithStream() && !empty_index);
        if (!cache_files.empty()) {
            file_manager_->CacheIndexToDisk(cache_files, load_priority);
        }
        read_file_span->End();
    }

    auto local_chunk_manager =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_index_path_prefix = file_manager_->GetLocalIndexObjectPrefix();

    auto valid_data_path = local_index_path_prefix + "/" + VALID_DATA_KEY;
    auto disk_valid_data =
        ReadDiskValidData(local_chunk_manager, valid_data_path);
    const bool element_nullable =
        GetValueFromConfig<bool>(config, ELEMENT_NULLABLE).value_or(false);
    // Preserve logical-element validity for element-nullable fields. Other
    // VECTOR_ARRAY validity describes rows, which #54899 restores over the
    // vector count when loading an old element-level index.
    const auto load_options = MakeNullableLoadInput(
        disk_valid_data.View(),
        load_config,
        local_index_path_prefix,
        elem_type_ != DataType::NONE && !element_nullable);
    const auto full_bytes = disk_valid_data.count / 8;
    const auto tail_bits = disk_valid_data.count % 8;
    const bool all_null_nullable =
        disk_valid_data.found &&
        std::none_of(disk_valid_data.bitmap.begin(),
                     disk_valid_data.bitmap.begin() + full_bytes,
                     [](uint8_t byte) { return byte != 0; }) &&
        (tail_bits == 0 ||
         (disk_valid_data.bitmap[full_bytes] & ((1U << tail_bits) - 1)) == 0);
    auto empty_emb_list_state = ReadDiskEmptyEmbListOffsets(
        local_chunk_manager,
        local_index_path_prefix + "/" + EMPTY_EMB_LIST_OFFSET_KEY);
    if (!all_null_nullable && !empty_emb_list_state.has_value()) {
        // start engine load index span
        auto span_load_engine =
            milvus::tracer::StartSpan("SegCoreEngineLoadDiskIndex", &ctx);
        opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>
            nostd_span_load_engine(span_load_engine);
        auto engine_scope = opentelemetry::trace::Tracer::WithActiveSpan(
            nostd_span_load_engine);
        auto stat = index_.Deserialize(
            knowhere::BinarySet(), load_config, load_options);
        if (stat != knowhere::Status::success)
            ThrowInfo(ErrorCode::UnexpectedError,
                      "failed to Deserialize index, {}",
                      KnowhereStatusString(stat));
        span_load_engine->End();
        SetDim(index_.Dim());
    } else if constexpr (std::is_same_v<T, knowhere::sparse_u32_f32>) {
        SetDim(ResolveDatasetOrConfigDim<T>(
            nullptr, load_config, "load all-null sparse disk index"));
    } else {
        auto dim = GetValueFromConfig<int64_t>(load_config, DIM_KEY);
        if (dim.has_value()) {
            SetDim(dim.value());
        }
    }
    if (empty_emb_list_state.has_value()) {
        SetDim(empty_emb_list_state->dim);
        empty_emb_list_offsets_ = std::move(empty_emb_list_state->offsets);
    }
    if (all_null_nullable || empty_emb_list_state.has_value()) {
        ImportValidData(index_, load_options);
        NormalizeEmptyEmbListOffsets(empty_emb_list_offsets_);
    }
}

template <typename T>
IndexStatsPtr
VectorDiskAnnIndex<T>::Upload(const Config& config) {
    if (below_min_effective_rows_) {
        return IndexStats::New(0, {});
    }
    BinarySet ret;
    if (!IsAllNullNullable(index_) && !IsEmptyEmbListIndex()) {
        auto stat = index_.Serialize(ret);
        if (stat != knowhere::Status::success) {
            ThrowInfo(ErrorCode::UnexpectedError,
                      "failed to serialize index, {}",
                      KnowhereStatusString(stat));
        }
    }
    file_manager_->UploadBufferedFiles();
    const auto& remote_paths_to_size =
        file_manager_->GetRemotePathsToFileSize();
    return IndexStats::NewFromSizeMap(file_manager_->GetAddedTotalFileSize(),
                                      remote_paths_to_size);
}

template <typename T>
void
VectorDiskAnnIndex<T>::Prepare(const Config& config,
                               milvus::OpContext* op_context) {
    auto check_cancel = [&]() {
        if (op_context != nullptr &&
            op_context->cancellation_token.isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel,
                      "disk index build cancelled, build_id={}",
                      op_context->build_id);
        }
    };
    check_cancel();
    LOG_INFO("start build disk index, build_id: {}",
             config.value("build_id", "unknown"));

    auto local_chunk_manager =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    build_input_ = std::make_unique<PreparedVectorInput>();
    below_min_effective_rows_ = false;
    auto& build_config = build_input_->config;
    build_config.update(config);
    build_config.erase(MIN_EFFECTIVE_ROWS_KEY);
    build_config.erase(INDEX_FIELD_SIZE_KEY);
    build_config.erase(INDEX_READ_BATCH_BYTES_KEY);

    auto is_embedding_list =
        elem_type_ != DataType::NONE &&
        knowhere::get_el_metric_type(GetMetricType()).has_value();
    Config config_with_emb_list = config;
    config_with_emb_list[EMB_LIST] = is_embedding_list;
    if (elem_type_ != DataType::NONE) {
        config_with_emb_list[DATA_TYPE_KEY] = DataType::VECTOR_ARRAY;
        config_with_emb_list[ELEMENT_TYPE_KEY] = elem_type_;
        if (is_embedding_list &&
            file_manager_->GetFieldDataMeta().field_schema.element_nullable()) {
            ThrowInfo(ErrorCode::Unsupported,
                      "element-nullable VECTOR_ARRAY does not support "
                      "embedding-list metrics");
        }
    }
    auto local_raw_data_prefix = file_manager_->GetLocalRawDataObjectPrefix();
    auto raw_data_lease =
        file_manager_->AcquireLocalDirWriteLease(local_raw_data_prefix);

    std::string offsets_path;
    // Set offsets path in config for VECTOR_ARRAY
    if (is_embedding_list) {
        offsets_path = local_raw_data_prefix + "offset";
        config_with_emb_list[EMB_LIST_OFFSETS_PATH] = offsets_path;
    }

    // Set valid data path to track nullable vector fields
    auto local_index_path_prefix = file_manager_->GetLocalIndexObjectPrefix();
    auto index_lease =
        file_manager_->AcquireLocalDirWriteLease(local_index_path_prefix);
    auto valid_data_path = local_index_path_prefix + "/" + VALID_DATA_KEY;
    config_with_emb_list[VALID_DATA_PATH_KEY] = valid_data_path;

    auto manifest =
        GetValueFromConfig<std::string>(config, SEGMENT_MANIFEST_KEY);
    if (index_.GetBuildInputOptions().use_memory &&
        elem_type_ == DataType::NONE && !config.contains(VEC_OPT_FIELDS) &&
        manifest.has_value() && !manifest->empty()) {
        const auto rows =
            GetValueFromConfig<int64_t>(config, INDEX_NUM_ROWS_KEY).value_or(0);
        const auto dim =
            GetValueFromConfig<int64_t>(config, DIM_KEY).value_or(0);
        const auto bytes = vector_bytes_per_element(
            static_cast<DataType>(
                build_context_.fieldDataMeta.field_schema.data_type()),
            dim);
        knowhere::DataSet::TensorPtr tensor;
        auto read = storage::ReadFieldDataFromManifestInto(
            *manifest,
            build_context_,
            rows,
            [&] {
                check_cancel();
                tensor = knowhere::DataSet::AllocateTensor(rows * bytes);
                return tensor.get();
            },
            op_context != nullptr ? op_context->cancellation_token
                                  : folly::CancellationToken{});
        check_cancel();
        if (read) {
            build_input_->dataset =
                knowhere::GenDataSet(*read, dim, std::move(tensor));
            build_input_->requires_build = true;
            // File-backed adapters require a path even when they consume the tensor.
            // Keep only the legacy header on disk; the vector payload stays resident.
            const auto path = local_raw_data_prefix + "raw_data";
            local_chunk_manager->CreateDir(local_raw_data_prefix);
            local_chunk_manager->CreateFile(path);
            uint32_t header[] = {static_cast<uint32_t>(*read),
                                 static_cast<uint32_t>(dim)};
            local_chunk_manager->Write(path, 0, header, sizeof(header));
            build_config[DISK_ANN_RAW_DATA_PATH] = path;
            build_config[DISK_ANN_PREFIX_PATH] = local_index_path_prefix;
            ApplyDiskAnnBuildThreadConfig(GetIndexType(), build_config);
            build_config.erase(INSERT_FILES_KEY);
            return;
        }
    }
    auto cached_data =
        file_manager_->CacheRawDataToDisk<T>(config_with_emb_list);
    check_cancel();
    if (config.contains(MIN_EFFECTIVE_ROWS_KEY) && cached_data.path.empty()) {
        below_min_effective_rows_ = true;
        file_manager_->RemoveRawDataFiles();
        return;
    }
    build_config[DISK_ANN_RAW_DATA_PATH] = std::move(cached_data.path);
    build_input_->rows = cached_data.rows;
    build_input_->dim = cached_data.dim;
    build_input_->validity = std::move(cached_data.validity);
    const auto raw_data_rows = cached_data.rows;
    const auto dim = cached_data.dim;
    const auto has_validity = cached_data.valid_data_count > 0;
    auto id_map_dataset =
        has_validity ? GenIdMapDataset(
                           raw_data_rows,
                           dim,
                           ValidDataView{
                               true,
                               FromValidDataCount(cached_data.valid_data_count),
                               build_input_->validity.data()})
                     : nullptr;
    knowhere::BuildOptions build_options;
    if (has_validity) {
        build_options.mmap =
            NullableMmapOptions(build_config, local_index_path_prefix);
    }
    auto prepare_metadata_id_map = [&](const DatasetPtr& dataset) {
        build_input_->requires_build = true;
        build_input_->dataset = dataset;
        build_input_->options = build_options;
    };
    auto write_empty_emb_list_metadata = [&](std::vector<size_t> offsets) {
        empty_emb_list_offsets_ = std::move(offsets);
        auto empty_offsets_path =
            local_index_path_prefix + "/" + EMPTY_EMB_LIST_OFFSET_KEY;
        WriteDiskEmptyEmbListOffsets(local_chunk_manager,
                                     empty_offsets_path,
                                     GetDim(),
                                     empty_emb_list_offsets_);
        file_manager_->AddFileOrThrow(empty_offsets_path);
    };
    const auto all_null_nullable =
        has_validity && std::none_of(build_input_->validity.begin(),
                                     build_input_->validity.end(),
                                     [](uint8_t byte) { return byte != 0; });

    if (elem_type_ != DataType::NONE && !is_embedding_list &&
        raw_data_rows == 0 && !has_validity) {
        AssertInfo(dim > 0,
                   "dim is missing when build empty element-level disk index");
        SetDim(dim);
        // No validity file means there are no logical elements. All-null
        // elements have a validity file and retain the id-map-only path below.
        write_empty_emb_list_metadata({0});
        file_manager_->RemoveRawDataFiles();
        return;
    }

    if (id_map_dataset != nullptr) {
        if (!is_embedding_list && raw_data_rows == 0) {
            SetDim(ResolveDatasetOrConfigDim<T>(
                id_map_dataset, build_config, "build all-null disk index"));
            prepare_metadata_id_map(id_map_dataset);
            file_manager_->RemoveRawDataFiles();
            LOG_INFO("build all-null nullable disk index done, build_id: {}",
                     config.value("build_id", "unknown"));
            return;
        }
    }

    // Retain embedding-list offsets and pass their file path to Build.
    if (is_embedding_list) {
        auto& offsets = cached_data.offsets;
        // A single zero offset has no on-disk offsets file.
        if (offsets.size() <= 1) {
            if (id_map_dataset != nullptr && raw_data_rows == 0 &&
                all_null_nullable) {
                SetDim(ResolveDatasetOrConfigDim<T>(
                    id_map_dataset,
                    build_config,
                    "build all-null emb-list disk index"));
                write_empty_emb_list_metadata({0});
                prepare_metadata_id_map(id_map_dataset);
                file_manager_->RemoveRawDataFiles();
                LOG_INFO(
                    "build all-null emb_list disk index done, build_id: {}",
                    config.value("build_id", "unknown"));
                return;
            }
            ThrowInfo(ErrorCode::UnexpectedError,
                      fmt::format("Embedding list offsets file not found: {}",
                                  offsets_path));
        }
        if (offsets.back() == 0) {
            AssertInfo(dim > 0,
                       "dim is missing when build empty emb_list disk index");
            SetDim(dim);

            write_empty_emb_list_metadata(std::move(offsets));
            if (id_map_dataset != nullptr) {
                prepare_metadata_id_map(id_map_dataset);
            }
            file_manager_->RemoveRawDataFiles();
            LOG_INFO("build all-empty emb_list disk index done, build_id: {}",
                     config.value("build_id", "unknown"));
            return;
        }
        build_config[EMB_LIST_OFFSETS_PATH] = offsets_path;
        build_input_->offsets = std::move(offsets);
    }

    build_config[DISK_ANN_PREFIX_PATH] = local_index_path_prefix;
    ApplyDiskAnnBuildThreadConfig(GetIndexType(), build_config);

    auto opt_fields = GetValueFromConfig<OptFieldT>(config, VEC_OPT_FIELDS);
    auto is_partition_key_isolation =
        GetValueFromConfig<bool>(build_config, "partition_key_isolation");
    if (opt_fields.has_value() &&
        index_.IsAdditionalScalarSupported(
            is_partition_key_isolation.value_or(false))) {
        build_config[VEC_OPT_FIELDS_PATH] =
            file_manager_->CacheOptFieldToDisk(config);
        // `partition_key_isolation` is already in the config, so it falls through
        // into the index Build call directly
    }

    build_config.erase(INSERT_FILES_KEY);
    build_config.erase(VEC_OPT_FIELDS);
    build_input_->requires_build = true;
    build_input_->dataset = id_map_dataset;
    build_input_->options = build_options;
    if (id_map_dataset && !build_input_->offsets.empty()) {
        id_map_dataset->Set(
            knowhere::meta::EMB_LIST_OFFSET,
            static_cast<const size_t*>(build_input_->offsets.data()));
        id_map_dataset->Set(
            knowhere::meta::EMB_LIST_COUNT,
            static_cast<int64_t>(build_input_->offsets.size() - 1));
    }
}

template <typename T>
bool
VectorDiskAnnIndex<T>::TryReserveBuild(const Config& config) {
    AssertInfo(build_input_ != nullptr,
               "disk index input has not been prepared");
    if (!build_input_->requires_build) {
        return true;
    }
    auto dataset = build_input_->dataset;
    if (!dataset) {
        dataset = GenDataset(build_input_->rows, build_input_->dim, nullptr);
        if (!build_input_->offsets.empty()) {
            dataset->Set(
                knowhere::meta::EMB_LIST_OFFSET,
                static_cast<const size_t*>(build_input_->offsets.data()));
            dataset->Set(
                knowhere::meta::EMB_LIST_COUNT,
                static_cast<int64_t>(build_input_->offsets.size() - 1));
        }
    }
    auto result = index_.TryReserveBuild(dataset, build_input_->config);
    if (!result.has_value()) {
        ThrowInfo(ErrorCode::IndexBuildError, result.what());
    }
    return result.value();
}

template <typename T>
void
VectorDiskAnnIndex<T>::Build(const Config& config) {
    BuildWithContext(config, nullptr);
}

template <typename T>
void
VectorDiskAnnIndex<T>::BuildWithContext(const Config& config,
                                        milvus::OpContext* op_context) {
    if (!build_input_) {
        Prepare(config, op_context);
    }
    if (op_context != nullptr &&
        op_context->cancellation_token.isCancellationRequested()) {
        build_input_.reset();
        CleanLocalData();
        ThrowInfo(ErrorCode::FollyCancel,
                  "disk index build cancelled, build_id={}",
                  op_context->build_id);
    }
    auto prepared = std::move(build_input_);
    if (!prepared->requires_build) {
        return;
    }
    auto stat = index_.Build(prepared->dataset,
                             prepared->config,
                             true,
                             prepared->options,
                             op_context);
    if (stat == knowhere::Status::cancelled ||
        (stat != knowhere::Status::success && op_context != nullptr &&
         op_context->cancellation_token.isCancellationRequested())) {
        CleanLocalData();
        ThrowInfo(ErrorCode::FollyCancel,
                  "disk index build cancelled, build_id={}",
                  op_context != nullptr ? op_context->build_id : 0);
    }
    if (stat != knowhere::Status::success) {
        CleanLocalData();
        ThrowInfo(ErrorCode::IndexBuildError,
                  "failed to build disk index, {}",
                  KnowhereStatusString(stat));
    }

    auto local_chunk_manager =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto valid_data_path =
        file_manager_->GetLocalIndexObjectPrefix() + "/" + VALID_DATA_KEY;
    // Add valid_data file to index if it was created (nullable vector field)
    if (local_chunk_manager->Exist(valid_data_path)) {
        file_manager_->AddFileOrThrow(valid_data_path);
    }

    file_manager_->RemoveRawDataFiles();

    LOG_INFO("build disk index done, build_id: {}",
             config.value("build_id", "unknown"));
}

template <typename T>
void
VectorDiskAnnIndex<T>::BuildWithDataset(const DatasetPtr& dataset,
                                        const Config& config) {
    auto local_chunk_manager =
        storage::LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    knowhere::Json build_config;
    build_config.update(config);

    auto is_embedding_list =
        elem_type_ != DataType::NONE &&
        knowhere::get_el_metric_type(GetMetricType()).has_value();
    build_config[EMB_LIST] = is_embedding_list;

    // set data path
    auto local_raw_data_prefix = file_manager_->GetLocalRawDataObjectPrefix();
    auto raw_data_lease =
        file_manager_->AcquireLocalDirWriteLease(local_raw_data_prefix);
    auto local_data_path = local_raw_data_prefix + "raw_data";
    build_config[DISK_ANN_RAW_DATA_PATH] = local_data_path;

    auto local_index_path_prefix = file_manager_->GetLocalIndexObjectPrefix();
    auto index_lease =
        file_manager_->AcquireLocalDirWriteLease(local_index_path_prefix);
    build_config[DISK_ANN_PREFIX_PATH] = local_index_path_prefix;

    knowhere::BuildOptions build_options;
    if (dataset != nullptr && dataset->HasIdMapData()) {
        build_options.mmap =
            NullableMmapOptions(build_config, local_index_path_prefix);
    }
    const auto id_map_only_build =
        GetIdMapOnlyBuildPlan(dataset, is_embedding_list);
    if (id_map_only_build.enabled) {
        SetDim(ResolveDatasetOrConfigDim<T>(
            dataset, build_config, "build metadata-only disk index"));
        auto stat = index_.Build(dataset, build_config, true, build_options);
        if (stat != knowhere::Status::success) {
            ThrowInfo(ErrorCode::IndexBuildError,
                      "failed to build metadata-only disk id map, {}",
                      KnowhereStatusString(stat));
        }
        if (id_map_only_build.empty_embedding_list) {
            empty_emb_list_offsets_.assign(
                static_cast<size_t>(GetValidCount()) + 1, 0);
            auto empty_offsets_path =
                local_index_path_prefix + "/" + EMPTY_EMB_LIST_OFFSET_KEY;
            WriteDiskEmptyEmbListOffsets(local_chunk_manager,
                                         empty_offsets_path,
                                         GetDim(),
                                         empty_emb_list_offsets_);
            file_manager_->AddFileOrThrow(empty_offsets_path);
        }
        auto valid_data_path = local_index_path_prefix + "/" + VALID_DATA_KEY;
        WriteDiskValidData(local_chunk_manager, valid_data_path, index_);
        file_manager_->AddFileOrThrow(valid_data_path);
        file_manager_->RemoveRawDataFiles();
        return;
    }

    ApplyDiskAnnBuildThreadConfig(GetIndexType(), build_config);
    if (!local_chunk_manager->Exist(local_data_path)) {
        local_chunk_manager->CreateFile(local_data_path);
    }

    int64_t offset = 0;
    auto num = uint32_t(milvus::GetDatasetRows(dataset));
    local_chunk_manager->Write(local_data_path, offset, &num, sizeof(num));
    offset += sizeof(num);

    auto dim = uint32_t(milvus::GetDatasetDim(dataset));
    local_chunk_manager->Write(local_data_path, offset, &dim, sizeof(dim));
    offset += sizeof(dim);

    size_t data_size = static_cast<size_t>(num) * milvus::GetVecRowSize<T>(dim);
    auto raw_data = const_cast<void*>(milvus::GetDatasetTensor(dataset));
    local_chunk_manager->Write(local_data_path, offset, raw_data, data_size);

    // Embedding-list metrics require offsets; element-level metrics use the IdMap.
    if (is_embedding_list) {
        auto offsets =
            dataset->Get<const size_t*>(knowhere::meta::EMB_LIST_OFFSET);
        if (offsets == nullptr) {
            ThrowInfo(ErrorCode::UnexpectedError,
                      "Embedding list offsets is empty when build index");
        }

        // Write offsets to disk file (use same path convention as Build method)
        std::string offsets_path = local_raw_data_prefix + "offset";
        local_chunk_manager->CreateFile(offsets_path);

        size_t total_vectors =
            static_cast<size_t>(milvus::GetDatasetRows(dataset));
        auto num_offsets =
            GetEmbListNumOffsets(dataset, offsets, total_vectors);

        // Write offsets to file
        // Format: [num_offsets (size_t)][offsets_data (size_t array)]
        int64_t write_pos = 0;
        local_chunk_manager->Write(
            offsets_path, write_pos, &num_offsets, sizeof(size_t));
        write_pos += sizeof(size_t);

        local_chunk_manager->Write(
            offsets_path,
            write_pos,
            const_cast<void*>(static_cast<const void*>(offsets)),
            num_offsets * sizeof(size_t));

        build_config[EMB_LIST_OFFSETS_PATH] = offsets_path;
    }

    auto stat = index_.Build(dataset, build_config, true, build_options);
    if (stat != knowhere::Status::success)
        ThrowInfo(ErrorCode::IndexBuildError,
                  "failed to build index, {}",
                  KnowhereStatusString(stat));

    if (HasValidData()) {
        auto valid_data_path = local_index_path_prefix + "/" + VALID_DATA_KEY;
        WriteDiskValidData(local_chunk_manager, valid_data_path, index_);
        file_manager_->AddFileOrThrow(valid_data_path);
    }

    file_manager_->RemoveRawDataFiles();

    // TODO ::
    // SetDim(index_->Dim());
}

template <typename T>
void
VectorDiskAnnIndex<T>::Query(const DatasetPtr dataset,
                             const SearchInfo& search_info,
                             const BitsetView& bitset,
                             milvus::OpContext* op_context,
                             SearchResult& search_result) const {
    AssertInfo(GetMetricType() == search_info.metric_type_,
               "Metric type of field index isn't the same with search info");
    auto num_rows = dataset->GetRows();
    auto topk = search_info.topk_;

    knowhere::Json search_config = PrepareSearchParams(search_info);

    if (IsAllNullNullable(index_) || IsEmptyEmbListIndex()) {
        auto offsets =
            dataset->Get<const size_t*>(knowhere::meta::EMB_LIST_OFFSET);
        auto num_queries = dataset->GetRows();
        if (offsets != nullptr) {
            num_queries = dataset->Get<int64_t>(knowhere::meta::NQ);
            AssertInfo(num_queries > 0,
                       "embedding list query count is missing");
            auto total_vectors = static_cast<size_t>(dataset->GetRows());
            AssertInfo(
                offsets[num_queries] == total_vectors,
                "embedding list query offsets are inconsistent with flattened "
                "rows: nq={}, terminal_offset={}, rows={}",
                num_queries,
                offsets[num_queries],
                total_vectors);
        }
        auto total_num = num_queries * topk;
        search_result.seg_offsets_.assign(total_num, INVALID_SEG_OFFSET);
        search_result.distances_.assign(total_num, 0.0F);
        search_result.total_nq_ = num_queries;
        search_result.unity_topK_ = topk;
        return;
    }

    if (GetIndexType() == knowhere::IndexEnum::INDEX_DISKANN) {
        // set search list size
        if (CheckKeyInConfig(search_info.search_params_, DISK_ANN_QUERY_LIST)) {
            search_config[DISK_ANN_SEARCH_LIST_SIZE] =
                search_info.search_params_[DISK_ANN_QUERY_LIST];
        }
        // set beamwidth
        search_config[DISK_ANN_QUERY_BEAMWIDTH] = int(search_beamwidth_);
        // set json reset field, will be removed later
        search_config[DISK_ANN_PQ_CODE_BUDGET] = 0.0;
    }

    // set index prefix, will be removed later
    auto local_index_path_prefix = file_manager_->GetLocalIndexObjectPrefix();
    search_config[DISK_ANN_PREFIX_PATH] = local_index_path_prefix;

    auto final = [&] {
        if (CheckAndUpdateKnowhereRangeSearchParam(
                search_info, topk, GetMetricType(), search_config)) {
            auto res =
                index_.RangeSearch(dataset, search_config, bitset, op_context);
            if (!res.has_value()) {
                ThrowInfo(ErrorCode::UnexpectedError,
                          fmt::format("failed to range search: {}: {}",
                                      KnowhereStatusString(res.error()),
                                      res.what()));
            }
            return ReGenRangeSearchResult(
                res.value(), topk, num_rows, GetMetricType());
        } else {
            auto res =
                index_.Search(dataset, search_config, bitset, op_context);
            if (!res.has_value()) {
                ThrowInfo(ErrorCode::UnexpectedError,
                          fmt::format("failed to search: {}: {}",
                                      KnowhereStatusString(res.error()),
                                      res.what()));
            }
            return res.value();
        }
    }();

    auto ids = final->GetIds();
    // In embedding list query, final->GetRows() can be different from dataset->GetRows().
    auto num_queries = final->GetRows();
    float* distances = const_cast<float*>(final->GetDistance());
    final->SetIsOwner(true);

    auto round_decimal = search_info.round_decimal_;
    auto total_num = num_queries * topk;

    if (round_decimal != -1) {
        const float multiplier = pow(10.0, round_decimal);
        for (int i = 0; i < total_num; i++) {
            distances[i] = std::round(distances[i] * multiplier) / multiplier;
        }
    }
    search_result.seg_offsets_.resize(total_num);
    search_result.distances_.resize(total_num);
    search_result.total_nq_ = num_queries;
    search_result.unity_topK_ = topk;
    milvus::fastmem::FastMemcpy(
        search_result.seg_offsets_.data(),
        ids,
        total_num * sizeof(*search_result.seg_offsets_.data()));
    milvus::fastmem::FastMemcpy(
        search_result.distances_.data(),
        distances,
        total_num * sizeof(*search_result.distances_.data()));
}

template <typename T>
knowhere::expected<std::vector<knowhere::IndexNode::IteratorPtr>>
VectorDiskAnnIndex<T>::VectorIterators(const DatasetPtr dataset,
                                       const knowhere::Json& conf,
                                       const BitsetView& bitset,
                                       milvus::OpContext* op_context) const {
    auto make_empty_iterators = [](int64_t num_queries) {
        std::vector<knowhere::IndexNode::IteratorPtr> iterators;
        iterators.reserve(num_queries);
        for (int64_t i = 0; i < num_queries; ++i) {
            iterators.emplace_back(std::make_shared<DiskEmptyVectorIterator>());
        }
        return iterators;
    };

    if (IsAllNullNullable(index_) || IsEmptyEmbListIndex()) {
        auto offsets =
            dataset->Get<const size_t*>(knowhere::meta::EMB_LIST_OFFSET);
        auto num_queries = dataset->GetRows();
        if (offsets != nullptr) {
            num_queries = dataset->Get<int64_t>(knowhere::meta::NQ);
            AssertInfo(num_queries > 0,
                       "embedding list query count is missing");
            auto total_vectors = static_cast<size_t>(dataset->GetRows());
            AssertInfo(
                offsets[num_queries] == total_vectors,
                "embedding list query offsets are inconsistent with flattened "
                "rows: nq={}, terminal_offset={}, rows={}",
                num_queries,
                offsets[num_queries],
                total_vectors);
        }
        return make_empty_iterators(num_queries);
    }
    return this->index_.AnnIterator(dataset, conf, bitset, false, op_context);
}

template <typename T>
const bool
VectorDiskAnnIndex<T>::HasRawData() const {
    if (IsAllNullNullable(index_) || IsEmptyEmbListIndex()) {
        return true;
    }
    return index_.HasRawData(GetMetricType());
}

template <typename T>
bool
VectorDiskAnnIndex<T>::IsIndexRefineEnabled() const {
    if (IsAllNullNullable(index_) || IsEmptyEmbListIndex()) {
        return false;
    }
    return index_.IsIndexRefineEnabled();
}

template <typename T>
std::vector<uint8_t>
VectorDiskAnnIndex<T>::GetVector(const DatasetPtr dataset) const {
    auto index_type = GetIndexType();
    if (IndexIsSparse(index_type)) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "failed to get vector, index is sparse");
    }

    // if dataset is empty, return empty vector
    if (dataset->GetRows() == 0) {
        return {};
    }

    if (IsAllNullNullable(index_)) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "failed to get vector, nullable vector index contains no "
                  "valid vectors");
    }

    auto res = index_.GetVectorByIds(dataset);
    if (!res.has_value()) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  fmt::format("failed to get vector: {}: {}",
                              KnowhereStatusString(res.error()),
                              res.what()));
    }
    return this->template DecodeVectorByIdsResult<T>(res.value());
}

template <typename T>
std::pair<std::vector<uint8_t>, std::vector<size_t>>
VectorDiskAnnIndex<T>::GetEmbListByIds(const DatasetPtr dataset,
                                       const std::string& metric_type) const {
    if (dataset->GetRows() == 0) {
        return {{}, {0}};
    }
    if (IsEmptyEmbListIndex()) {
        auto ids = dataset->GetIds();
        auto rows = dataset->GetRows();
        auto emb_list_count =
            static_cast<int64_t>(empty_emb_list_offsets_.size()) - 1;
        CheckEmptyEmbListIds(ids, rows, emb_list_count);
        return {{}, std::vector<size_t>(rows + 1, 0)};
    }

    auto res = index_.GetEmbListByIds(dataset, metric_type);
    if (!res.has_value()) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  fmt::format("failed to get emb list: {}: {}",
                              KnowhereStatusString(res.error()),
                              res.what()));
    }
    return this->template DecodeEmbListByIdsResult<T>(res.value());
}

template <typename T>
void
VectorDiskAnnIndex<T>::CleanLocalData() {
    file_manager_->RemoveIndexFiles();
    file_manager_->RemoveRawDataFiles();
}

template <typename T>
inline knowhere::Json
VectorDiskAnnIndex<T>::update_load_json(const Config& config) {
    knowhere::Json load_config;
    load_config.update(config);

    // set data path
    auto local_index_path_prefix = file_manager_->GetLocalIndexObjectPrefix();
    load_config[DISK_ANN_PREFIX_PATH] = local_index_path_prefix;

    if (GetIndexType() == knowhere::IndexEnum::INDEX_DISKANN) {
        // set base info
        load_config[DISK_ANN_PREPARE_WARM_UP] = false;
        load_config[DISK_ANN_PREPARE_USE_BFS_CACHE] = false;

        // set threads number
        auto num_threads = GetValueFromConfig<std::string>(
            load_config, DISK_ANN_LOAD_THREAD_NUM);
        AssertInfo(num_threads.has_value(),
                   "param {} is empty",
                   DISK_ANN_LOAD_THREAD_NUM);
        load_config[DISK_ANN_THREADS_NUM] =
            std::atoi(num_threads.value().c_str());

        // update search_beamwidth
        auto beamwidth = GetValueFromConfig<std::string>(
            load_config, DISK_ANN_QUERY_BEAMWIDTH);
        if (beamwidth.has_value()) {
            search_beamwidth_ = std::atoi(beamwidth.value().c_str());
        }
    }

    if (config.contains(MMAP_FILE_PATH)) {
        load_config.erase(MMAP_FILE_PATH);
        load_config[ENABLE_MMAP] = true;
    }

    return load_config;
}

template <typename T>
knowhere::expected<knowhere::DataSetPtr>
VectorDiskAnnIndex<T>::CalcDistByIDs(const knowhere::DataSetPtr query_dataset,
                                     const BitsetView& bitset,
                                     const int64_t* labels,
                                     size_t labels_len,
                                     bool is_cosine,
                                     milvus::OpContext* op_context) const {
    return index_.CalcDistByIDs(
        query_dataset, bitset, labels, labels_len, is_cosine, op_context);
}

template class VectorDiskAnnIndex<float>;
template class VectorDiskAnnIndex<float16>;
template class VectorDiskAnnIndex<bfloat16>;
template class VectorDiskAnnIndex<bin1>;
template class VectorDiskAnnIndex<sparse_u32_f32>;
template class VectorDiskAnnIndex<int8>;

}  // namespace milvus::index
