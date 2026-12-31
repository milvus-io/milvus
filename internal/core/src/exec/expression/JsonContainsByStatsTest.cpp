// Copyright (C) 2019-2025 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <arrow/builder.h>
#include <fmt/core.h>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <simdjson.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <filesystem>
#include <thread>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "bitset/bitset.h"
#include "bitset/detail/element_vectorized.h"
#include "cachinglayer/Manager.h"
#include "cachinglayer/Translator.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/ChunkWriter.h"
#include "common/FieldData.h"
#include "common/FieldDataJson.h"
#include "common/Json.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/protobuf_utils.h"
#include "exec/expression/BinaryRangeExpr.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "exec/expression/ExistsExpr.h"
#include "exec/expression/JsonContainsExpr.h"
#include "exec/expression/ExprCacheFlight.h"
#include "index/Meta.h"
#include "index/ParamUtils.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "exec/expression/TermExpr.h"
#include "exec/expression/UnaryExpr.h"
#include "exec/operator/FilterBitsNode.h"
#include "exec/Task.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "futures/Executor.h"
#include "gtest/gtest.h"
#include "index/IndexTypeAdapter.h"
#include "index/contracts/query/IJsonIndexReader.h"
#include "index/contracts/query/INullReader.h"
#include "indexbuilder/BuildInputMaterializer.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/artifact/ArtifactStats.h"
#include "storage/artifact/FileSink.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/metadata.h"
#include "mmap/ChunkedColumn.h"
#include "pb/common.pb.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "parquet/arrow/writer.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Utils.h"
#include "segcore/default_fs.h"
#include "segcore/storagev2translator/JsonStatsTranslator.h"
#include "simdjson/padded_string.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/InsertData.h"
#include "storage/PayloadReader.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/skip_metrics_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::index;

class JsonStatsProjectionTestAccessor {
 public:
    static std::shared_ptr<ColumnInterface>&
    ShreddingColumn(JsonKeyStats& stats, const std::string& field_name) {
        return stats.shredding_columns_.at(field_name);
    }

    static std::shared_ptr<ColumnInterface>&
    SharedColumn(JsonKeyStats& stats) {
        return stats.shared_column_;
    }

    static bool
    FirstCellLoaded(const JsonKeyStats& stats, const std::string& field) {
        const int64_t row = 0;
        return stats.shredding_columns_.at(field)->CellsLoaded(&row, 1);
    }

    static bool
    IsInMultiFieldColumnGroup(const JsonKeyStats& stats,
                              const std::string& field_name) {
        return stats.shredding_columns_.at(field_name)
            ->IsInMultiFieldColumnGroup();
    }
};

namespace {

struct DisableExprCache {
    bool was_enabled = exec::ExprResCacheManager::IsEnabled();
    DisableExprCache() {
        exec::ExprResCacheManager::SetEnabled(false);
    }
    ~DisableExprCache() {
        exec::ExprResCacheManager::SetEnabled(was_enabled);
    }
};

// Keep the real stats reads, but count entry into the expensive scan paths.
class CountingExistsColumn : public ChunkedVariableColumn<std::string> {
 public:
    CountingExistsColumn(std::shared_ptr<cachinglayer::CacheSlot<Chunk>> slot,
                         const FieldMeta& meta,
                         std::shared_ptr<ColumnInterface> source)
        : ChunkedVariableColumn<std::string>(std::move(slot), meta),
          source_(std::move(source)) {
    }

    ScanResult
    Scan(OpContext* ctx, const ScanOptions& options) const override {
        ++array_scans;
        return source_->Scan(ctx, options);
    }

    TakeResultPtr
    Take(OpContext* ctx, TakeOptions options) const override {
        ++shared_reads;
        return source_->Take(ctx, std::move(options));
    }

    mutable int64_t array_scans = 0;
    mutable int64_t shared_reads = 0;

 private:
    std::shared_ptr<ColumnInterface> source_;
};

// Use the production scan cursor and record every payload/validity pin.
class CountingExistsArrayColumn : public ChunkedVariableColumn<std::string> {
 public:
    using ChunkedVariableColumn<std::string>::ChunkedVariableColumn;

    PinWrapper<Chunk*>
    GetChunk(OpContext* ctx, int64_t chunk_id) const override {
        pinned_chunks.push_back(chunk_id);
        return ChunkedVariableColumn<std::string>::GetChunk(ctx, chunk_id);
    }

    ScanResult
    Scan(OpContext* ctx, const ScanOptions& options) const override {
        ++array_scans;
        return ChunkedVariableColumn<std::string>::Scan(ctx, options);
    }

    mutable std::vector<int64_t> pinned_chunks;
    mutable int64_t array_scans = 0;
};

bool
IsValidAt(const std::vector<uint8_t>& valid_data, size_t i) {
    return ((valid_data[i >> 3] >> (i & 0x07)) & 1) != 0;
}

std::shared_ptr<arrow::BinaryArray>
MakeNullableJsonArray(const std::vector<std::string>& json_strings,
                      const std::vector<uint8_t>& valid_data) {
    arrow::BinaryBuilder builder;
    for (size_t i = 0; i < json_strings.size(); ++i) {
        auto status = IsValidAt(valid_data, i) ? builder.Append(json_strings[i])
                                               : builder.AppendNull();
        AssertInfo(status.ok(),
                   "failed to build nullable JSON Arrow array: {}",
                   status.ToString());
    }

    std::shared_ptr<arrow::Array> array;
    auto status = builder.Finish(&array);
    AssertInfo(status.ok(),
               "failed to finish nullable JSON Arrow array: {}",
               status.ToString());
    return std::static_pointer_cast<arrow::BinaryArray>(array);
}

struct BuiltJsonStatsIndex {
    storage::FileManagerContext ctx;
    Config load_config;
    std::vector<std::string> index_files;
    std::string stats_base_path;
    milvus_storage::ArrowFileSystemPtr fs;
};

class CountingJsonStatsTranslator
    : public segcore::storagev2translator::JsonStatsTranslator {
 public:
    using JsonStatsTranslator::JsonStatsTranslator;

    std::vector<
        std::pair<cachinglayer::cid_t, std::unique_ptr<index::JsonKeyStats>>>
    get_cells(milvus::OpContext* ctx,
              const std::vector<cachinglayer::cid_t>& cids) override {
        load_count_.fetch_add(1, std::memory_order_relaxed);
        if (fail_loads_.load()) {
            throw std::runtime_error("injected JSON stats load failure");
        }
        return JsonStatsTranslator::get_cells(ctx, cids);
    }

    void
    FailLoads(bool enabled) {
        fail_loads_.store(enabled);
    }

    int64_t
    LoadCount() const {
        return load_count_.load(std::memory_order_relaxed);
    }

 private:
    std::atomic<int64_t> load_count_{0};
    std::atomic_bool fail_loads_{false};
};

class TestJsonStatsTranslator
    : public cachinglayer::Translator<index::JsonKeyStats> {
 public:
    explicit TestJsonStatsTranslator(std::unique_ptr<index::JsonKeyStats> stats)
        : stats_(std::move(stats)),
          key_(fmt::format("test_json_stats_{}",
                           segcore::NextSegmentInstanceUid())),
          meta_(cachinglayer::StorageType::MEMORY,
                cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
                cachinglayer::CellDataType::SCALAR_INDEX,
                CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                /* support_eviction */ false) {
    }

    size_t
    num_cells() const override {
        return 1;
    }

    cachinglayer::cid_t
    cell_id_of(cachinglayer::uid_t) const override {
        return 0;
    }

    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<cachinglayer::cid_t>& cids) const override {
        return {};
    }

    int64_t
    cells_storage_bytes(
        const std::vector<cachinglayer::cid_t>&) const override {
        return 0;
    }

    const std::string&
    key() const override {
        return key_;
    }

    std::vector<
        std::pair<cachinglayer::cid_t, std::unique_ptr<index::JsonKeyStats>>>
    get_cells(milvus::OpContext*,
              const std::vector<cachinglayer::cid_t>& cids) override {
        AssertInfo(cids.size() == 1 && cids.front() == 0 && stats_ != nullptr,
                   "test JSON stats translator requires one available cell");
        std::vector<std::pair<cachinglayer::cid_t,
                              std::unique_ptr<index::JsonKeyStats>>>
            result;
        result.emplace_back(0, std::move(stats_));
        return result;
    }

    cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

 private:
    std::unique_ptr<index::JsonKeyStats> stats_;
    std::string key_;
    cachinglayer::Meta meta_;
};

std::shared_ptr<cachinglayer::CacheSlot<index::JsonKeyStats>>
MakeTestJsonStatsSlot(std::unique_ptr<index::JsonKeyStats> stats) {
    std::unique_ptr<cachinglayer::Translator<index::JsonKeyStats>> translator =
        std::make_unique<TestJsonStatsTranslator>(std::move(stats));
    return cachinglayer::Manager::GetInstance().CreateCacheSlot(
        std::move(translator));
}

BuiltJsonStatsIndex
BuildJsonStatsIndex(const std::vector<std::string>& json_strings,
                    const milvus::FieldId json_fid,
                    const std::string& root_path,
                    int64_t collection_id,
                    int64_t partition_id,
                    int64_t segment_id,
                    int64_t field_id,
                    int64_t build_id,
                    int64_t version_id,
                    const std::vector<uint8_t>* valid_data = nullptr,
                    int64_t max_shredding_columns = 1024,
                    size_t max_batch_bytes = kJsonStatsMaxBatchBytes) {
    std::vector<milvus::Json> data;
    data.reserve(json_strings.size());
    for (const auto& s : json_strings) {
        data.emplace_back(simdjson::padded_string(s));
    }

    auto nullable = valid_data != nullptr;
    auto field_data =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, nullable);
    if (valid_data != nullptr) {
        field_data->FillFieldData(
            MakeNullableJsonArray(json_strings, *valid_data));
    } else {
        field_data->add_json_data(data);
    }

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);

    proto::schema::FieldSchema field_schema;
    field_schema.set_data_type(proto::schema::DataType::JSON);
    field_schema.set_fieldid(json_fid.get());
    field_schema.set_nullable(nullable);

    storage::FieldDataMeta field_meta{
        collection_id, partition_id, segment_id, field_id, field_schema};
    storage::IndexMeta index_meta{segment_id, field_id, build_id, version_id};

    insert_data.SetFieldDataMeta(field_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_bytes = insert_data.Serialize(storage::Remote);

    auto storage_config = std::make_shared<milvus_storage::api::Properties>();
    (*storage_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*storage_config)[PROPERTY_FS_ROOT_PATH] = std::string(root_path);
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);

    auto log_path = fmt::format("/{}/{}/{}/{}/{}/{}",
                                root_path,
                                collection_id,
                                partition_id,
                                segment_id,
                                field_id,
                                0);
    chunk_manager->Write(
        log_path, serialized_bytes.data(), serialized_bytes.size());

    storage::FileManagerContext ctx(field_meta, index_meta, chunk_manager, fs);

    Config build_config;
    build_config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};

    auto builder = std::make_shared<JsonKeyStats>(
        ctx,
        false,
        max_shredding_columns,
        /*json_stats_shredding_ratio_threshold=*/0.3,
        JsonKeyStats::kDefaultWriteBatchSize,
        TANTIVY_INDEX_LATEST_VERSION,
        max_batch_bytes);
    builder->Build(build_config);

    const auto create_index_result = builder->Upload(build_config);
    std::vector<std::string> index_files;
    index_files.reserve(create_index_result.Files().size());
    for (const auto& file : create_index_result.Files()) {
        index_files.push_back(file.file_name);
    }

    Config load_config;
    load_config["index_files"] = index_files;
    load_config[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    auto stats_base_path = storage::GenRemoteJsonStatsPathPrefix(chunk_manager,
                                                                 build_id,
                                                                 version_id,
                                                                 collection_id,
                                                                 partition_id,
                                                                 segment_id,
                                                                 field_id);
    load_config[STATS_BASE_PATH_KEY] = stats_base_path;

    return BuiltJsonStatsIndex{ctx,
                               std::move(load_config),
                               std::move(index_files),
                               std::move(stats_base_path),
                               std::move(fs)};
}

struct CountedJsonStatsSlot {
    std::shared_ptr<cachinglayer::CacheSlot<index::JsonKeyStats>> slot;
    CountingJsonStatsTranslator* translator;  // Owned by slot.
};

CountedJsonStatsSlot
MakeCountedJsonStatsSlot(const BuiltJsonStatsIndex& built_index,
                         const FieldId field_id,
                         std::string warmup_policy = "disable") {
    const auto& field_meta = built_index.ctx.fieldDataMeta;
    const auto& index_meta = built_index.ctx.indexMeta;
    auto info = std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
    info->set_collectionid(field_meta.collection_id);
    info->set_partitionid(field_meta.partition_id);
    info->set_fieldid(field_id.get());
    info->set_buildid(index_meta.build_id);
    info->set_version(index_meta.index_version);
    *info->mutable_schema() = field_meta.field_schema;
    for (const auto& file : built_index.index_files) {
        info->add_files(file);
    }
    info->set_load_priority(built_index.load_config.at(milvus::LOAD_PRIORITY)
                                .get<proto::common::LoadPriority>());
    info->set_base_path(built_index.stats_base_path);
    info->set_warmup_policy(warmup_policy);
    segcore::storagev2translator::JsonStatsLoadInfo load_info{
        segcore::NextSegmentInstanceUid(),
        field_meta.segment_id,
        "json-stats-test-shard"};
    auto translator = std::make_unique<CountingJsonStatsTranslator>(
        std::move(load_info),
        std::move(info),
        built_index.ctx.chunkManagerPtr,
        built_index.ctx.fs);
    auto* counted_translator = translator.get();
    auto slot =
        cachinglayer::Manager::GetInstance()
            .CreateCacheSlot<index::JsonKeyStats>(std::move(translator));
    return {std::move(slot), counted_translator};
}

std::unique_ptr<JsonKeyStats>
LoadBuiltJsonStatsIndex(const BuiltJsonStatsIndex& built_index) {
    auto reader = std::make_unique<JsonKeyStats>(built_index.ctx, true);
    reader->Load(milvus::tracer::TraceContext{}, built_index.load_config);
    return reader;
}

std::unique_ptr<JsonKeyStats>
BuildAndLoadJsonKeyStats(const std::vector<std::string>& json_strings,
                         const milvus::FieldId json_fid,
                         const std::string& root_path,
                         int64_t collection_id,
                         int64_t partition_id,
                         int64_t segment_id,
                         int64_t field_id,
                         int64_t build_id,
                         int64_t version_id,
                         const std::vector<uint8_t>* valid_data = nullptr) {
    auto built_index = BuildJsonStatsIndex(json_strings,
                                           json_fid,
                                           root_path,
                                           collection_id,
                                           partition_id,
                                           segment_id,
                                           field_id,
                                           build_id,
                                           version_id,
                                           valid_data);
    return LoadBuiltJsonStatsIndex(built_index);
}

TEST(JsonStatsSharedFallbackPruningTest,
     ExactTypedColumnsCanSkipSharedFallback) {
    const auto json_fid = FieldId(100);
    const std::vector<std::string> json_raw_data = {
        R"({"s": "a", "b": true, "arr": [1, 2], "n": 1})",
        R"({"s": "b", "b": false, "arr": [3, 4], "n": 2})",
        R"({"s": "c", "b": true, "arr": [5, 6], "n": 3})",
    };

    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          TestLocalPath,
                                          1110,
                                          2110,
                                          3110,
                                          json_fid.get(),
                                          5110,
                                          1);

    EXPECT_TRUE(stats->HasAllShreddingFields("/s", {JSONType::STRING}));
    EXPECT_TRUE(stats->HasAllShreddingFields("/b", {JSONType::BOOL}));
    EXPECT_TRUE(stats->HasAllShreddingFields("/arr", {JSONType::ARRAY}));

    EXPECT_TRUE(stats->HasAllShreddingFields("/n", {JSONType::INT64}));
    EXPECT_FALSE(stats->HasAllShreddingFields(
        "/n", {JSONType::INT64, JSONType::DOUBLE}));
    EXPECT_FALSE(stats->HasAllShreddingFields("/missing", {JSONType::STRING}));
}

std::string
FindFirstShreddingDataFile(const BuiltJsonStatsIndex& built_index) {
    auto it =
        std::find_if(built_index.index_files.begin(),
                     built_index.index_files.end(),
                     [](const std::string& file) {
                         return file.find(JSON_STATS_SHREDDING_DATA_PATH) !=
                                std::string::npos;
                     });
    AssertInfo(it != built_index.index_files.end(),
               "json stats index has no shredding data file");
    return built_index.stats_base_path + "/" + *it;
}

std::string
MakeShreddingDataFile(const BuiltJsonStatsIndex& built_index,
                      int64_t column_group_id,
                      int64_t file_id) {
    return fmt::format("{}/{}/{}/{}",
                       built_index.stats_base_path,
                       JSON_STATS_SHREDDING_DATA_PATH,
                       column_group_id,
                       file_id);
}

std::string
MakeShreddingDataRelativeFile(int64_t column_group_id, int64_t file_id) {
    return fmt::format(
        "{}/{}/{}", JSON_STATS_SHREDDING_DATA_PATH, column_group_id, file_id);
}

void
WriteShreddingParquetWithoutPackedFieldList(
    const BuiltJsonStatsIndex& built_index,
    int64_t column_group_id,
    int64_t file_id,
    const std::vector<int64_t>& values) {
    auto path = MakeShreddingDataFile(built_index, column_group_id, file_id);

    arrow::Int64Builder value_builder;
    AssertInfo(value_builder.AppendValues(values).ok(),
               "failed to append json stats values");
    auto value_array = value_builder.Finish().ValueOrDie();

    arrow::BinaryBuilder shared_builder;
    for (size_t i = 0; i < values.size(); ++i) {
        AssertInfo(shared_builder.AppendNull().ok(),
                   "failed to append shared json null");
    }
    auto shared_array = shared_builder.Finish().ValueOrDie();

    const auto value_field_id = START_JSON_STATS_FIELD_ID;
    const auto shared_field_id = START_JSON_STATS_FIELD_ID + 1;
    auto schema = arrow::schema({
        arrow::field(
            JsonKey("/a", JSONType::INT64).ToColumnName(),
            arrow::int64(),
            true,
            arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                      {std::to_string(value_field_id)})),
        arrow::field(
            JSON_KEY_STATS_SHARED_FIELD_NAME,
            arrow::binary(),
            true,
            arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                      {std::to_string(shared_field_id)})),
    });
    auto table = arrow::Table::Make(schema, {value_array, shared_array});

    auto row_group_metadata = milvus_storage::RowGroupMetadataVector(
        {milvus_storage::RowGroupMetadata(/*memory_size=*/128,
                                          static_cast<int64_t>(values.size()),
                                          /*row_offset=*/0)});
    auto file_metadata =
        arrow::key_value_metadata({milvus_storage::ROW_GROUP_META_KEY,
                                   milvus_storage::STORAGE_VERSION_KEY},
                                  {row_group_metadata.Serialize(), "2"});

    auto output_result = built_index.fs->OpenOutputStream(path);
    AssertInfo(output_result.ok(),
               "failed to open parquet output {}: {}",
               path,
               output_result.status().ToString());
    auto output = output_result.ValueOrDie();

    auto writer_result = parquet::arrow::FileWriter::Open(
        *schema, arrow::default_memory_pool(), output);
    AssertInfo(writer_result.ok(),
               "failed to open parquet writer: {}",
               writer_result.status().ToString());
    auto writer = std::move(writer_result).ValueOrDie();
    AssertInfo(writer->AddKeyValueMetadata(file_metadata).ok(),
               "failed to add parquet metadata");
    AssertInfo(writer->WriteTable(*table, values.size()).ok(),
               "failed to write parquet table");
    AssertInfo(writer->Close().ok(), "failed to close parquet writer");
    AssertInfo(output->Close().ok(), "failed to close parquet output");
}

void
OverwriteWithParquetMissingPackedFieldList(
    const BuiltJsonStatsIndex& built_index,
    const std::vector<int64_t>& values) {
    (void)FindFirstShreddingDataFile(built_index);
    WriteShreddingParquetWithoutPackedFieldList(
        built_index, /*column_group_id=*/0, /*file_id=*/0, values);
}

void
SetIndexFiles(BuiltJsonStatsIndex& built_index,
              std::vector<std::string> index_files) {
    built_index.index_files = std::move(index_files);
    built_index.load_config["index_files"] = built_index.index_files;
}

TargetBitmap
ReadJsonStatsInt64Equal(JsonKeyStats& stats,
                        const std::string& field_name,
                        int64_t expected,
                        size_t size) {
    TargetBitmap res(size);
    TargetBitmap valid_res(size);
    TargetBitmapView res_view(res);
    TargetBitmapView valid_res_view(valid_res);

    auto func = [expected](const int64_t* data,
                           ValidityView valid_data,
                           const int chunk_size,
                           TargetBitmapView res,
                           TargetBitmapView valid_res) {
        for (int i = 0; i < chunk_size; ++i) {
            valid_res[i] = valid_data[i];
            res[i] = valid_data[i] && data[i] == expected;
        }
    };

    auto processed_size = stats.ExecutorForShreddingData<int64_t>(
        nullptr, field_name, func, nullptr, res_view, valid_res_view);
    AssertInfo(processed_size == size,
               "processed json stats rows {} != {}",
               processed_size,
               size);
    return res;
}

void
AssertJsonStatsProjectionMode(const std::string& warmup_policy,
                              int64_t id_offset,
                              bool expect_multi_field_group) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);

    std::vector<std::string> json_raw_data = {
        R"({"a": 1, "b": 10})",
        R"({"a": 2, "b": 20})",
        R"({"a": 1, "b": 30})",
    };

    const int64_t collection_id = 1200 + id_offset;
    const int64_t partition_id = 2200 + id_offset;
    const int64_t segment_id = 3200 + id_offset;
    const int64_t field_id = json_fid.get();
    const int64_t build_id = 5200 + id_offset;
    const int64_t version_id = 1;
    const std::string root_path = TestLocalPath;

    auto built_index = BuildJsonStatsIndex(json_raw_data,
                                           json_fid,
                                           root_path,
                                           collection_id,
                                           partition_id,
                                           segment_id,
                                           field_id,
                                           build_id,
                                           version_id);
    built_index.load_config[milvus::index::WARMUP] = warmup_policy;
    ASSERT_TRUE(built_index.load_config.contains(milvus::index::WARMUP));
    ASSERT_EQ(
        built_index.load_config.at(milvus::index::WARMUP).get<std::string>(),
        warmup_policy);
    auto stats = LoadBuiltJsonStatsIndex(built_index);

    auto a_field = stats->GetShreddingField("/a", JSONType::INT64);
    auto b_field = stats->GetShreddingField("/b", JSONType::INT64);
    ASSERT_FALSE(a_field.empty());
    ASSERT_FALSE(b_field.empty());

    auto a_result =
        ReadJsonStatsInt64Equal(*stats, a_field, /*expected=*/1, /*size=*/3);
    EXPECT_TRUE(a_result[0]);
    EXPECT_FALSE(a_result[1]);
    EXPECT_TRUE(a_result[2]);

    EXPECT_EQ(JsonStatsProjectionTestAccessor::IsInMultiFieldColumnGroup(
                  *stats, a_field),
              expect_multi_field_group);
    EXPECT_EQ(JsonStatsProjectionTestAccessor::IsInMultiFieldColumnGroup(
                  *stats, b_field),
              expect_multi_field_group);
}

}  // namespace

TEST(JsonStatsLazyInitializationTest,
     InitialSegmentLoadDoesNotTouchUnusedStatsFiles) {
    proto::schema::CollectionSchema schema_proto;
    auto* pk_field = schema_proto.add_fields();
    pk_field->set_fieldid(START_USER_FIELDID);
    pk_field->set_name("pk");
    pk_field->set_data_type(proto::schema::DataType::Int64);
    pk_field->set_is_primary_key(true);
    auto* json_field_schema = schema_proto.add_fields();
    json_field_schema->set_fieldid(START_USER_FIELDID + 1);
    json_field_schema->set_name("json");
    json_field_schema->set_data_type(proto::schema::DataType::JSON);
    auto* columns_policy = schema_proto.add_properties();
    columns_policy->set_key(WARMUP_SCALAR_FIELD_KEY);
    columns_policy->set_value("disable");
    auto* bson_policy = schema_proto.add_properties();
    bson_policy->set_key(WARMUP_SCALAR_INDEX_KEY);
    bson_policy->set_value("disable");
    auto schema = Schema::ParseFrom(schema_proto);
    const auto pk_fid = FieldId(START_USER_FIELDID);
    const auto json_fid = FieldId(START_USER_FIELDID + 1);
    constexpr int64_t kSegmentId = 3415;
    auto segment =
        segcore::CreateSealedSegment(schema, empty_index_meta, kSegmentId);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    proto::segcore::SegmentLoadInfo load_info;
    load_info.set_collectionid(1415);
    load_info.set_partitionid(2415);
    load_info.set_segmentid(kSegmentId);
    load_info.set_num_of_rows(1);
    load_info.set_insert_channel("json-stats-test-channel");
    load_info.set_priority(proto::common::LoadPriority::HIGH);
    auto& stats = (*load_info.mutable_jsonkeystatslogs())[json_fid.get()];
    stats.set_fieldid(json_fid.get());
    stats.set_buildid(5416);
    stats.set_version(1);
    stats.set_log_size(1024);
    stats.set_memory_size(1024);
    stats.set_json_key_stats_data_format(
        std::stoll(JSON_STATS_DATA_FORMAT_VERSION));
    stats.set_base_path(TestLocalPath +
                        "json-stats-initial-load-must-not-be-read");
    stats.add_files(JSON_STATS_META_FILE_NAME);
    stats.add_files(std::string(JSON_STATS_SHREDDING_DATA_PATH) + "/0/0");

    auto pk_data =
        storage::CreateFieldData(DataType::INT64, DataType::NONE, false, 1, 1);
    const int64_t pk_value = 1;
    pk_data->FillFieldData(&pk_value, 1);
    auto remote_chunk_manager =
        storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager();
    auto pk_load_info = PrepareSingleFieldInsertBinlog(
        1415, 2415, kSegmentId, pk_fid.get(), {pk_data}, remote_chunk_manager);
    for (const auto& [field_id, field_info] : pk_load_info.field_infos) {
        auto* binlog = load_info.add_binlog_paths();
        binlog->set_fieldid(field_id);
        for (size_t i = 0; i < field_info.insert_files.size(); ++i) {
            auto* log = binlog->add_binlogs();
            log->set_log_path(field_info.insert_files[i]);
            log->set_entries_num(field_info.entries_nums[i]);
            log->set_log_size(field_info.memory_sizes[i]);
        }
    }
    sealed->SetLoadInfo(load_info);
    milvus::tracer::TraceContext trace_ctx;
    milvus::OpContext op_ctx;
    ASSERT_NO_THROW(sealed->Load(trace_ctx, &op_ctx));
    EXPECT_TRUE(segment->HasJsonStats(json_fid));
}

TEST(JsonStatsLazyInitializationTest, ConcurrentFirstUseSharesInitialization) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    auto built_index =
        BuildJsonStatsIndex({R"({"a": 1})", R"({"a": 2})", R"({"a": 1})"},
                            json_fid,
                            TestLocalPath,
                            1403,
                            2403,
                            3403,
                            json_fid.get(),
                            5403,
                            1);
    auto counted = MakeCountedJsonStatsSlot(built_index, json_fid);
    auto segment = segcore::CreateSealedSegment(schema);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid, counted.slot);

    constexpr size_t kConcurrency = 8;
    std::promise<void> start_promise;
    auto start = start_promise.get_future().share();
    std::vector<std::future<std::shared_ptr<JsonKeyStats>>> futures;
    futures.reserve(kConcurrency);
    for (size_t i = 0; i < kConcurrency; ++i) {
        futures.push_back(
            std::async(std::launch::async, [&segment, json_fid, start] {
                start.wait();
                return segment->GetJsonStats(nullptr, json_fid);
            }));
    }
    start_promise.set_value();

    std::vector<std::shared_ptr<JsonKeyStats>> results;
    results.reserve(kConcurrency);
    for (auto& future : futures) {
        results.push_back(future.get());
    }
    ASSERT_NE(results.front(), nullptr);
    for (const auto& result : results) {
        EXPECT_EQ(result.get(), results.front().get());
    }
    EXPECT_EQ(counted.translator->LoadCount(), 1);

    auto field = results.front()->GetShreddingField("/a", JSONType::INT64);
    ASSERT_FALSE(field.empty());
}

namespace {
enum class StatsLoadFailure { None, Transient, Persistent };

class GatedPrefetchColumn : public TestMetricsColumn {
 public:
    GatedPrefetchColumn(std::shared_ptr<ChunkStorage> column,
                        std::shared_future<void> release)
        : TestMetricsColumn(std::move(column), {}),
          release_(std::move(release)) {
    }

    ScanResult
    Scan(OpContext* ctx, const ScanOptions& options) const override {
        if (options.prefetch) {
            started.set_value();
            release_.wait();
        }
        return TestMetricsColumn::Scan(ctx, options);
    }

    mutable std::promise<void> started;

 private:
    std::shared_future<void> release_;
};

CountedJsonStatsSlot
MakeColdEventStats(FieldId field, int64_t segment_id) {
    auto built = BuildJsonStatsIndex(
        {R"({"kind":"commit","commit":{"operation":"create"}})",
         R"({"kind":"issue","commit":{"operation":"update"}})",
         R"({"kind":"commit","commit":{"operation":"update"}})"},
        field,
        TestLocalPath,
        1404,
        2404,
        segment_id,
        field.get(),
        5404,
        1);
    return MakeCountedJsonStatsSlot(built, field);
}

std::shared_ptr<expr::UnaryRangeFilterExpr>
EventStringEquals(FieldId field,
                  std::vector<std::string> path,
                  const std::string& literal) {
    proto::plan::GenericValue value;
    value.set_string_val(literal);
    return std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(field, DataType::JSON, std::move(path)),
        proto::plan::Equal,
        value,
        std::vector<proto::plan::GenericValue>{});
}

void
CheckStringPredicatePrefetch(StatsLoadFailure failure,
                             bool explicit_wait = true) {
    const auto segment_id = 3404 + static_cast<int>(failure);
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON);
    auto counted = MakeColdEventStats(field, segment_id);
    auto segment =
        segcore::CreateSealedSegment(schema, empty_index_meta, segment_id);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(field, counted.slot);

    auto logical = EventStringEquals(field, {"kind"}, "commit");
    auto predicate = std::make_shared<exec::PhyUnaryRangeFilterExpr>(
        std::vector<exec::ExprPtr>{},
        logical,
        "kind",
        nullptr,
        sealed,
        3,
        3,
        0);
    auto workers = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    ASSERT_EQ(counted.translator->LoadCount(), 0);
    counted.translator->FailLoads(failure != StatsLoadFailure::None);
    predicate->PrefetchAsync(workers);
    if (explicit_wait) {
        ASSERT_NO_THROW(predicate->WaitPrefetch());
        ASSERT_NO_THROW(predicate->WaitPrefetch());
    } else {
        // Finish the speculative read without consuming its future. Eval must
        // retry a failed stats read even when it joins that future itself.
        // A live Future keeps its executor alive, so joining the pool here
        // would wait for the very future Eval still needs to consume.
        folly::via(workers.get(), [] {}).get();
    }
    EXPECT_EQ(counted.translator->LoadCount(), 1);
    if (failure == StatsLoadFailure::None) {
        auto stats = sealed->GetJsonStats(nullptr, field);
        auto kind = stats->GetShreddingField("/kind", JSONType::STRING);
        auto op =
            stats->GetShreddingField("/commit/operation", JSONType::STRING);
        ASSERT_FALSE(kind.empty());
        ASSERT_FALSE(op.empty());
        EXPECT_TRUE(
            JsonStatsProjectionTestAccessor::FirstCellLoaded(*stats, kind));
        EXPECT_FALSE(
            JsonStatsProjectionTestAccessor::FirstCellLoaded(*stats, op));
    }
    counted.translator->FailLoads(failure == StatsLoadFailure::Persistent);

    exec::QueryContext query("kind", sealed, 3, MAX_TIMESTAMP);
    exec::ExecContext exec_context(&query);
    exec::EvalCtx context(&exec_context);
    VectorPtr rows;
    if (failure == StatsLoadFailure::Persistent) {
        EXPECT_ANY_THROW(predicate->Eval(context, rows));
        EXPECT_EQ(counted.translator->LoadCount(), 2);
        // Cleanup only joins prefetch; it does not retry a failed demand read.
        EXPECT_NO_THROW(predicate->WaitPrefetch());
        EXPECT_EQ(counted.translator->LoadCount(), 2);
        return;
    }
    predicate->Eval(context, rows);
    EXPECT_EQ(counted.translator->LoadCount(),
              failure == StatsLoadFailure::None ? 1 : 2);
    auto bitmap = std::dynamic_pointer_cast<ColumnVector>(rows);
    ASSERT_NE(bitmap, nullptr);
    ASSERT_EQ(bitmap->size(), 3);
    TargetBitmapView matches(bitmap->GetRawData(), bitmap->size());
    EXPECT_TRUE(matches[0]);
    EXPECT_FALSE(matches[1]);
    EXPECT_TRUE(matches[2]);
}
}  // namespace

TEST(JsonStatsLazyInitializationTest,
     StringPredicateWarmsOnlyItsOwnProjection) {
    CheckStringPredicatePrefetch(StatsLoadFailure::None);
}

TEST(JsonStatsLazyInitializationTest,
     CachedJsonStatsBitmapsSkipColdProjectionPrefetch) {
    using exec::ExprResCacheManager;
    auto& cache = ExprResCacheManager::Instance();
    const auto was_enabled = ExprResCacheManager::IsEnabled();
    auto restore = folly::makeGuard([&] {
        cache.Clear();
        ExprResCacheManager::SetEnabled(was_enabled);
    });
    exec::CacheConfig config;
    config.mode = exec::CacheMode::Memory;
    config.admission_threshold = 1;
    config.mem_min_eval_duration_us = 0;
    ASSERT_TRUE(cache.SetConfig(config));
    ExprResCacheManager::SetEnabled(true);

    constexpr int64_t segment_id = 3416;
    constexpr int64_t row_count = 3;
    auto schema = std::make_shared<Schema>();
    const auto field = schema->AddDebugField("json", DataType::JSON);
    const std::vector<std::string> documents{
        R"({"a":1,"tags":[1,2]})", R"({"a":9,"tags":[5]})", R"({})"};
    auto built = BuildJsonStatsIndex(documents,
                                     field,
                                     TestLocalPath,
                                     1416,
                                     2416,
                                     segment_id,
                                     field.get(),
                                     5416,
                                     1);
    auto segment =
        segcore::CreateSealedSegment(schema, empty_index_meta, segment_id);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(field,
                                   MakeCountedJsonStatsSlot(built, field).slot);
    milvus::test::expr_index::RawFieldFiles files;
    segment->LoadFieldData(
        files.Prepare(field, {milvus::test::expr_index::JsonField(documents)}));
    auto snapshot = sealed->CaptureReadSnapshot();
    ASSERT_NE(snapshot, nullptr);
    ASSERT_NE(snapshot->GetExprCacheGeneration(), nullptr);
    auto stats = sealed->GetJsonStats(nullptr, field);
    ASSERT_NE(stats, nullptr);
    auto a_projection = stats->GetShreddingField("/a", JSONType::INT64);
    auto tags_projection = stats->GetShreddingField("/tags", JSONType::ARRAY);
    ASSERT_FALSE(a_projection.empty());
    ASSERT_FALSE(tags_projection.empty());

    const expr::ColumnInfo a_column(field, DataType::JSON, {"a"});
    const expr::ColumnInfo tags_column(field, DataType::JSON, {"tags"});
    proto::plan::GenericValue lower;
    lower.set_int64_val(0);
    proto::plan::GenericValue one;
    one.set_int64_val(1);
    proto::plan::GenericValue two;
    two.set_int64_val(2);
    proto::plan::GenericValue upper;
    upper.set_int64_val(5);
    auto unary = std::make_shared<expr::UnaryRangeFilterExpr>(
        a_column,
        proto::plan::LessThan,
        upper,
        std::vector<proto::plan::GenericValue>{});
    auto binary = std::make_shared<expr::BinaryRangeFilterExpr>(
        a_column, lower, upper, true, false);
    auto term = std::make_shared<expr::TermFilterExpr>(
        a_column, std::vector<proto::plan::GenericValue>{one, two}, false);
    auto contains = [&](proto::plan::JSONContainsExpr_JSONOp op,
                        std::vector<proto::plan::GenericValue> values) {
        return std::make_shared<expr::JsonContainsExpr>(
            tags_column, op, true, std::move(values));
    };
    auto exists = std::make_shared<expr::ExistsExpr>(a_column);

    struct Case {
        expr::TypedExprPtr predicate;
        std::string projection;
        std::array<bool, row_count> matches;
        std::array<bool, row_count> valid;
    };
    const std::vector<Case> cases = {
        {unary, a_projection, {true, false, false}, {true, true, false}},
        {binary, a_projection, {true, false, false}, {true, true, false}},
        {term, a_projection, {true, false, false}, {true, true, false}},
        {contains(proto::plan::JSONContainsExpr_JSONOp_Contains, {one}),
         tags_projection,
         {true, false, false},
         {true, true, false}},
        {contains(proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
                  {one, upper}),
         tags_projection,
         {true, true, false},
         {true, true, false}},
        {contains(proto::plan::JSONContainsExpr_JSONOp_ContainsAll, {one, two}),
         tags_projection,
         {true, false, false},
         {true, true, false}},
        {exists, a_projection, {true, true, false}, {true, true, true}},
    };

    auto workers = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    exec::QueryContext query("json_cache", sealed, row_count, MAX_TIMESTAMP);
    query.set_read_snapshot(snapshot);
    exec::ExecContext exec_context(&query);
    exec::EvalCtx context(&exec_context);
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.predicate->ToString());
        auto initial =
            exec::CompileExpressions({test_case.predicate}, &exec_context)
                .front();
        initial->PrefetchAsync(workers);
        initial->WaitPrefetch();
        ASSERT_TRUE(JsonStatsProjectionTestAccessor::FirstCellLoaded(
            *stats, test_case.projection));
        VectorPtr initial_rows;
        initial->Eval(context, initial_rows);
        ASSERT_NE(initial_rows, nullptr);

        JsonStatsProjectionTestAccessor::ShreddingColumn(*stats,
                                                         test_case.projection)
            ->ManualEvictCache();
        ASSERT_FALSE(JsonStatsProjectionTestAccessor::FirstCellLoaded(
            *stats, test_case.projection));

        auto cached =
            exec::CompileExpressions({test_case.predicate}, &exec_context)
                .front();
        cached->PrefetchAsync(workers);
        cached->WaitPrefetch();
        EXPECT_FALSE(JsonStatsProjectionTestAccessor::FirstCellLoaded(
            *stats, test_case.projection));
        // Evict the cache entry after prefetch. Eval must use the bitmap
        // retained by this predicate even if a second lookup would miss.
        cache.Clear();
        VectorPtr rows;
        cached->Eval(context, rows);
        EXPECT_FALSE(JsonStatsProjectionTestAccessor::FirstCellLoaded(
            *stats, test_case.projection));

        auto bitmap = milvus::test::GetColumnVectorForTest(rows);
        ASSERT_NE(bitmap, nullptr);
        ASSERT_EQ(bitmap->size(), row_count);
        TargetBitmapView matches(bitmap->GetRawData(), row_count);
        TargetBitmapView valid(bitmap->GetValidRawData(), row_count);
        for (int64_t i = 0; i < row_count; ++i) {
            EXPECT_EQ(bool(matches[i]), test_case.matches[i]) << i;
            EXPECT_EQ(bool(valid[i]), test_case.valid[i]) << i;
        }
    }
}

TEST(JsonStatsLazyInitializationTest, DemandRetriesFailedSpeculativeStatsRead) {
    CheckStringPredicatePrefetch(StatsLoadFailure::Transient);
}

TEST(JsonStatsLazyInitializationTest,
     DemandRetriesFailedStatsReadWithoutExplicitWait) {
    CheckStringPredicatePrefetch(StatsLoadFailure::Transient, false);
    CheckStringPredicatePrefetch(StatsLoadFailure::Persistent, false);
}

TEST(JsonStatsLazyInitializationTest, DemandReportsPersistentStatsReadFailure) {
    CheckStringPredicatePrefetch(StatsLoadFailure::Persistent);
}

TEST(JsonStatsLazyInitializationTest, ColdCompoundFilterUsesBothProjections) {
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON);
    auto filter = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And,
        EventStringEquals(field, {"kind"}, "commit"),
        EventStringEquals(field, {"commit", "operation"}, "update"));
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, filter);
    const bool saved_prefetch = ENABLE_DRIVER_PREFETCH.load();
    auto restore = folly::makeGuard(
        [saved_prefetch] { ENABLE_DRIVER_PREFETCH = saved_prefetch; });
    for (const bool prefetch : {false, true}) {
        SCOPED_TRACE(prefetch);
        ENABLE_DRIVER_PREFETCH = prefetch;
        const int64_t segment_id = prefetch ? 3409 : 3407;
        auto counted = MakeColdEventStats(field, segment_id);
        auto segment =
            segcore::CreateSealedSegment(schema, empty_index_meta, segment_id);
        auto* sealed =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        sealed->SetJsonStatsForTesting(field, counted.slot);
        ASSERT_EQ(counted.translator->LoadCount(), 0);
        auto matches = query::ExecuteQueryExpr(plan, sealed, 3, MAX_TIMESTAMP);
        EXPECT_EQ(counted.translator->LoadCount(), 1);
        ASSERT_EQ(matches.size(), 3);
        EXPECT_FALSE(matches[0]);
        EXPECT_FALSE(matches[1]);
        EXPECT_TRUE(matches[2]);
    }
}

TEST(JsonStatsLazyInitializationTest, FilterEvaluatesWhileProjectionIsLoading) {
    constexpr int64_t segment_id = 3408;
    auto schema = std::make_shared<Schema>();
    const auto field = schema->AddDebugField("json", DataType::JSON);
    auto segment =
        segcore::CreateSealedSegment(schema, empty_index_meta, segment_id);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(field,
                                   MakeColdEventStats(field, segment_id).slot);
    auto stats = sealed->GetJsonStats(nullptr, field);
    const auto kind = stats->GetShreddingField("/kind", JSONType::STRING);
    auto& column =
        JsonStatsProjectionTestAccessor::ShreddingColumn(*stats, kind);
    auto raw = std::dynamic_pointer_cast<ChunkStorage>(column);
    ASSERT_NE(raw, nullptr);
    std::promise<void> release;
    auto gated = std::make_shared<GatedPrefetchColumn>(
        std::move(raw), release.get_future().share());
    column = gated;

    // No row has operation "delete", so this AND can finish while /kind is cold.
    auto filter = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And,
        EventStringEquals(field, {"commit", "operation"}, "delete"),
        EventStringEquals(field, {"kind"}, "commit"));
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, filter);
    auto query = std::make_shared<exec::QueryContext>(
        "cold-sibling", sealed, 3, MAX_TIMESTAMP);
    query->set_read_snapshot(sealed->CaptureReadSnapshot());
    auto task =
        exec::Task::Create("cold-sibling", plan::PlanFragment(plan), 0, query);
    exec::DriverContext driver(task, 0, 0, 0, 0);
    exec::PhyFilterBitsNode node(0, &driver, plan);
    auto workers = std::make_shared<folly::CPUThreadPoolExecutor>(2);
    node.PrefetchAsync(workers);
    EXPECT_EQ(gated->started.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto output =
        std::async(std::launch::async, [&] { return node.GetOutput(); });
    const auto before_release = output.wait_for(std::chrono::seconds(5));
    release.set_value();
    auto rows = output.get();
    node.WaitPrefetch();

    ASSERT_EQ(before_release, std::future_status::ready);
    ASSERT_NE(rows, nullptr);
    auto excluded = std::dynamic_pointer_cast<ColumnVector>(rows->child(0));
    ASSERT_NE(excluded, nullptr);
    ASSERT_EQ(excluded->size(), 3);
    EXPECT_TRUE(TargetBitmapView(excluded->GetRawData(), 3).all());
    EXPECT_TRUE(TargetBitmapView(excluded->GetValidRawData(), 3).all());
    EXPECT_TRUE(JsonStatsProjectionTestAccessor::FirstCellLoaded(*stats, kind));
}

TEST(JsonContainsByStatsTest, BasicContainsAnyOnArray) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);

    auto segment = segcore::CreateSealedSegment(schema);

    const int N = 10000;
    std::vector<std::string> json_raw_data;
    json_raw_data.reserve(N);
    for (int i = 0; i < N; ++i) {
        switch (i % 7) {
            case 0:
                json_raw_data.emplace_back(R"({"a": [1, 2, 3]})");
                break;
            case 1:
                json_raw_data.emplace_back(R"({"a": [4, 5]})");
                break;
            case 2:
                json_raw_data.emplace_back(R"({"a": [1]})");
                break;
            case 3:
                json_raw_data.emplace_back(R"({"a": []})");
                break;
            case 4:
                json_raw_data.emplace_back(R"({"b": [1, 2]})");
                break;
            case 5:
                json_raw_data.emplace_back(R"({"a": [10, 1, 20]})");
                break;
            case 6:
                json_raw_data.emplace_back(R"({"a": ["x", "y"]})");
                break;
        }
    }

    // Build and attach JsonKeyStats for the json field
    const int64_t collection_id = 1001;
    const int64_t partition_id = 2001;
    const int64_t segment_id = 3001;
    const int64_t field_id = json_fid.get();
    const int64_t build_id = 5001;
    const int64_t version_id = 1;
    const std::string root_path = TestLocalPath;

    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          root_path,
                                          collection_id,
                                          partition_id,
                                          segment_id,
                                          field_id,
                                          build_id,
                                          version_id);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));

    // Load raw field data into sealed segment for execution
    std::vector<milvus::Json> jsons;
    for (auto& s : json_raw_data) {
        jsons.emplace_back(simdjson::padded_string(s));
    }
    auto json_field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, false);
    json_field->add_json_data(jsons);

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {json_field}, cm);
    segment->LoadFieldData(load_info);

    // Build json_contains expr: json['a'] contains any 1
    proto::plan::GenericValue value;
    value.set_int64_val(1);
    auto expr = std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(
            json_fid, DataType::JSON, std::vector<std::string>{"a"}, true),
        proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
        true,
        std::vector<proto::plan::GenericValue>{value});

    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    auto result = query::ExecuteQueryExpr(
        plan, segment.get(), json_raw_data.size(), MAX_TIMESTAMP);

    // Expected matches: positions where (i % 7) in {0, 2, 5}
    int64_t expected_count = (N / 7) * 3;
    int rem = N % 7;
    for (int i = 0; i < rem; ++i) {
        if (i == 0 || i == 2 || i == 5) {
            expected_count++;
        }
    }
    EXPECT_EQ(result.count(), expected_count);
    for (int i = 0; i < N; ++i) {
        bool should_match = ((i % 7) == 0) || ((i % 7) == 2) || ((i % 7) == 5);
        EXPECT_EQ(bool(result[i]), should_match);
    }
}

TEST(JsonStatsAsyncLoadTest, LoadsShreddingParquetWithoutPackedFieldList) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);

    std::vector<std::string> json_raw_data = {
        R"({"a": 1})",
        R"({"a": 2})",
        R"({"a": 1})",
        R"({"a": 3})",
    };

    const int64_t collection_id = 1201;
    const int64_t partition_id = 2201;
    const int64_t segment_id = 3201;
    const int64_t field_id = json_fid.get();
    const int64_t build_id = 5201;
    const int64_t version_id = 1;
    const std::string root_path = TestLocalPath;

    auto built_index = BuildJsonStatsIndex(json_raw_data,
                                           json_fid,
                                           root_path,
                                           collection_id,
                                           partition_id,
                                           segment_id,
                                           field_id,
                                           build_id,
                                           version_id);
    OverwriteWithParquetMissingPackedFieldList(
        built_index, std::vector<int64_t>{1, 2, 1, 3});

    auto stats = LoadBuiltJsonStatsIndex(built_index);
    auto result = ReadJsonStatsInt64Equal(
        *stats, JsonKey("/a", JSONType::INT64).ToColumnName(), 1, 4);

    EXPECT_TRUE(result[0]);
    EXPECT_FALSE(result[1]);
    EXPECT_TRUE(result[2]);
    EXPECT_FALSE(result[3]);
    EXPECT_EQ(result.count(), 2);
}

TEST(JsonStatsAsyncLoadTest, LoadsMultipleShreddingParquetFilesInFileIdOrder) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);

    std::vector<std::string> json_raw_data = {
        R"({"a": 1})",
        R"({"a": 2})",
        R"({"a": 3})",
        R"({"a": 1})",
        R"({"a": 4})",
    };

    const int64_t collection_id = 1202;
    const int64_t partition_id = 2202;
    const int64_t segment_id = 3202;
    const int64_t field_id = json_fid.get();
    const int64_t build_id = 5202;
    const int64_t version_id = 1;
    const std::string root_path = TestLocalPath;

    auto built_index = BuildJsonStatsIndex(json_raw_data,
                                           json_fid,
                                           root_path,
                                           collection_id,
                                           partition_id,
                                           segment_id,
                                           field_id,
                                           build_id,
                                           version_id);
    WriteShreddingParquetWithoutPackedFieldList(
        built_index, /*column_group_id=*/0, /*file_id=*/0, {1, 2});
    WriteShreddingParquetWithoutPackedFieldList(
        built_index, /*column_group_id=*/0, /*file_id=*/1, {3, 1, 4});

    std::vector<std::string> shuffled_index_files{
        MakeShreddingDataRelativeFile(/*column_group_id=*/0, /*file_id=*/1)};
    shuffled_index_files.insert(shuffled_index_files.end(),
                                built_index.index_files.begin(),
                                built_index.index_files.end());
    SetIndexFiles(built_index, std::move(shuffled_index_files));

    auto stats = LoadBuiltJsonStatsIndex(built_index);
    auto result = ReadJsonStatsInt64Equal(
        *stats, JsonKey("/a", JSONType::INT64).ToColumnName(), 1, 5);

    EXPECT_TRUE(result[0]);
    EXPECT_FALSE(result[1]);
    EXPECT_FALSE(result[2]);
    EXPECT_TRUE(result[3]);
    EXPECT_FALSE(result[4]);
    EXPECT_EQ(result.count(), 2);
}

TEST(JsonStatsAsyncLoadTest, UsesSingleColumnProjectionWithoutWarmup) {
    AssertJsonStatsProjectionMode("disable",
                                  /*id_offset=*/3,
                                  /*expect_multi_field_group=*/false);
}

TEST(JsonStatsAsyncLoadTest, UsesFullColumnGroupProjectionWithWarmup) {
    AssertJsonStatsProjectionMode("sync",
                                  /*id_offset=*/4,
                                  /*expect_multi_field_group=*/true);
}

TEST(JsonStatsUnaryRangeTest, PreservesObjectKeysAndArrayOffsets) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    auto segment = segcore::CreateSealedSegment(schema);
    const std::vector<std::string> rows = {
        R"({"1b":1,"2024-01-01":1,"outer":{"1b":1},"a/b":1,"a~b":1,"1/b":1,"outer/":{"~1b":1},"0":1,"arr":[1,2],"objects":[{"1b":1}]})",
        R"({"1b":2,"2024-01-01":2,"outer":{"1b":2},"a/b":2,"a~b":2,"1/b":2,"outer/":{"~1b":2},"0":2,"arr":[2,1],"objects":[{"1b":2}]})",
        R"({})",
    };
    auto stats = BuildAndLoadJsonKeyStats(rows,
                                          json_fid,
                                          TestLocalPath,
                                          1190,
                                          2190,
                                          3190,
                                          json_fid.get(),
                                          5190,
                                          1);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));
    auto field = milvus::test::expr_index::JsonField(rows);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    segment->LoadFieldData(
        PrepareSingleFieldInsertBinlog(0, 0, 0, json_fid.get(), {field}, cm));

    const std::vector<std::pair<std::vector<std::string>, bool>> paths = {
        {{"1b"}, true},
        {{"2024-01-01"}, true},
        {{"outer", "1b"}, true},
        {{"a/b"}, true},
        {{"a~b"}, true},
        {{"1/b"}, true},
        {{"outer/", "~1b"}, true},
        {{"0"}, false},
        {{"arr", "0"}, false},
        {{"objects", "0", "1b"}, false},
        {{"2missing"}, true},
    };
    proto::plan::GenericValue one;
    one.set_int64_val(1);
    for (const auto& [path, uses_stats] : paths) {
        SCOPED_TRACE(milvus::Json::pointer(path));
        for (auto op : {proto::plan::OpType::Equal,
                        proto::plan::OpType::NotEqual,
                        proto::plan::OpType::GreaterThan,
                        proto::plan::OpType::LessEqual}) {
            SCOPED_TRACE(static_cast<int>(op));
            auto expression = std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(json_fid, DataType::JSON, path),
                op,
                one,
                std::vector<proto::plan::GenericValue>{});
            exec::PhyUnaryRangeFilterExpr phy({},
                                              expression,
                                              "pointer-probe",
                                              nullptr,
                                              segment.get(),
                                              rows.size(),
                                              rows.size(),
                                              0);
            phy.EnsureExecPathDetermined();
            EXPECT_EQ(phy.GetExecPath(),
                      uses_stats ? exec::ExprExecPath::JsonStats
                                 : exec::ExprExecPath::RawData);
            auto plan = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, expression);
            auto result = query::ExecuteQueryExpr(
                plan, segment.get(), rows.size(), MAX_TIMESTAMP);
            ASSERT_EQ(result.size(), rows.size());
            const bool missing = path[0] == "2missing";
            const bool matches_one = op == proto::plan::OpType::Equal ||
                                     op == proto::plan::OpType::LessEqual;
            EXPECT_EQ(result[0], !missing && matches_one);
            EXPECT_EQ(result[1], !missing && !matches_one);
            EXPECT_FALSE(result[2]);
        }
    }
}

TEST(JsonStatsUnaryRangeTest, NotEqualKeepsJsonPathUnknownsAndMasksFieldNull) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);

    auto segment = segcore::CreateSealedSegment(schema);

    std::vector<std::string> json_raw_data = {
        R"({"a": "1"})",    // equal, filtered out
        R"({"a": "123"})",  // string mismatch, kept
        R"({"a": 1})",      // type mismatch for string compare, UNKNOWN
        R"({"b": 1})",      // path missing, UNKNOWN
        R"({"a": null})",   // JSON path null, UNKNOWN
        R"({})",            // path missing, UNKNOWN
        R"({"a": "321"})",  // string mismatch, kept
        R"({"a": "123"})",  // field-level null, filtered out by valid data
    };
    std::vector<uint8_t> valid_data{0b01111111};

    const int64_t collection_id = 1101;
    const int64_t partition_id = 2101;
    const int64_t segment_id = 3101;
    const int64_t field_id = json_fid.get();
    const int64_t build_id = 5101;
    const int64_t version_id = 1;
    const std::string root_path = TestLocalPath;

    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          root_path,
                                          collection_id,
                                          partition_id,
                                          segment_id,
                                          field_id,
                                          build_id,
                                          version_id,
                                          &valid_data);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));

    auto json_field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, true);
    json_field->FillFieldData(MakeNullableJsonArray(json_raw_data, valid_data));

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {json_field}, cm);
    segment->LoadFieldData(load_info);

    proto::plan::GenericValue val;
    val.set_string_val("1");
    auto unary_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::NotEqual,
        val,
        std::vector<proto::plan::GenericValue>());
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, unary_expr);
    auto result = query::ExecuteQueryExpr(
        plan, segment.get(), json_raw_data.size(), MAX_TIMESTAMP);

    ASSERT_EQ(result.size(), json_raw_data.size());
    EXPECT_FALSE(result[0]);
    EXPECT_TRUE(result[1]);
    for (int i = 2; i <= 5; ++i) {
        EXPECT_FALSE(result[i]) << "row " << i;
    }
    EXPECT_TRUE(result[6]);
    EXPECT_FALSE(result[7]);
    EXPECT_EQ(result.count(), 2);
}

TEST(JsonStatsUnaryRangeTest, UsesStatsValidityWithoutReadingRawJsonValidity) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    auto segment = segcore::CreateSealedSegment(schema);

    const std::vector<std::string> json_raw_data = {
        R"({"a": 1})",
        R"({"a": 2})",
        R"({"b": 1})",
        R"({"a": 1})",
    };

    auto built_index = BuildJsonStatsIndex(json_raw_data,
                                           json_fid,
                                           TestLocalPath,
                                           1102,
                                           2102,
                                           3102,
                                           json_fid.get(),
                                           5102,
                                           1);
    auto counted = MakeCountedJsonStatsSlot(built_index, json_fid);

    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid, counted.slot);
    ASSERT_EQ(counted.translator->LoadCount(), 0);
    ASSERT_FALSE(counted.slot->IsCached(0));

    // Deliberately make raw top-level JSON validity disagree with the stats.
    // The stats path must rely on shredding/shared validity only; otherwise row
    // 0 would be masked out by ApplyFieldValidData on the raw JSON field.
    const std::vector<uint8_t> raw_valid_data{0b00001110};
    auto json_field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, true);
    json_field->FillFieldData(
        MakeNullableJsonArray(json_raw_data, raw_valid_data));

    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {json_field}, cm);
    segment->LoadFieldData(load_info);
    ASSERT_EQ(counted.translator->LoadCount(), 0);

    proto::plan::GenericValue val;
    val.set_int64_val(1);
    auto unary_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::Equal,
        val,
        std::vector<proto::plan::GenericValue>());
    ASSERT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        unary_expr, segment.get(), json_raw_data.size()));
    ASSERT_EQ(counted.translator->LoadCount(), 0);

    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, unary_expr);
    auto result = milvus::test::gen_filter_res(
        plan.get(), segment.get(), json_raw_data.size(), MAX_TIMESTAMP);
    EXPECT_TRUE(counted.slot->IsCached(0));
    EXPECT_EQ(counted.translator->LoadCount(), 1);

    TargetBitmapView result_view(result->GetRawData(), result->size());
    TargetBitmapView valid_view(result->GetValidRawData(), result->size());
    ASSERT_EQ(result->size(), json_raw_data.size());

    EXPECT_TRUE(valid_view[0]);
    EXPECT_TRUE(result_view[0]);
    EXPECT_TRUE(valid_view[1]);
    EXPECT_FALSE(result_view[1]);
    EXPECT_FALSE(valid_view[2]);
    EXPECT_FALSE(result_view[2]);
    EXPECT_TRUE(valid_view[3]);
    EXPECT_TRUE(result_view[3]);

    auto reused_result = milvus::test::gen_filter_res(
        plan.get(), segment.get(), json_raw_data.size(), MAX_TIMESTAMP);
    ASSERT_EQ(reused_result->size(), result->size());
    EXPECT_EQ(counted.translator->LoadCount(), 1);
}

TEST(JsonStatsThreeValuedAuditTest,
     EmptyInAndLargeInt64KeepThreeValuedSemantics) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    auto segment = segcore::CreateSealedSegment(schema);

    const std::vector<std::string> json_raw_data = {
        R"({"a": 9007199254740992})",
        R"({"a": 9007199254740993})",
        R"({"a": 9007199254740994})",
        R"({"a": "abc"})",
        R"({})",
        R"({"a": null})",
        R"({"a": 9007199254740993})"};
    const std::vector<uint8_t> valid_data{0b00111111};

    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          TestLocalPath,
                                          1201,
                                          2201,
                                          3201,
                                          json_fid.get(),
                                          5201,
                                          1,
                                          &valid_data);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));

    auto json_field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, true);
    json_field->FillFieldData(MakeNullableJsonArray(json_raw_data, valid_data));
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {json_field}, cm);
    segment->LoadFieldData(load_info);

    auto evaluate = [&](const expr::TypedExprPtr& filter_expr) {
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           filter_expr);
        return milvus::test::gen_filter_res(
            plan.get(), segment.get(), json_raw_data.size(), MAX_TIMESTAMP);
    };
    auto check = [](const ColumnVectorPtr& result,
                    const std::vector<bool>& expected_result,
                    const std::vector<bool>& expected_valid) {
        TargetBitmapView result_view(result->GetRawData(), result->size());
        TargetBitmapView valid_view(result->GetValidRawData(), result->size());
        for (size_t i = 0; i < result->size(); ++i) {
            EXPECT_EQ(valid_view[i], expected_valid[i]) << "row " << i;
            if (expected_valid[i]) {
                EXPECT_EQ(result_view[i], expected_result[i]) << "row " << i;
            }
        }
    };

    auto empty_term = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        std::vector<proto::plan::GenericValue>{},
        false);
    check(evaluate(empty_term),
          std::vector<bool>(json_raw_data.size(), false),
          std::vector<bool>(json_raw_data.size(), true));
    check(evaluate(std::make_shared<expr::LogicalUnaryExpr>(
              expr::LogicalUnaryExpr::OpType::LogicalNot, empty_term)),
          std::vector<bool>(json_raw_data.size(), true),
          std::vector<bool>(json_raw_data.size(), true));

    proto::plan::GenericValue value;
    value.set_int64_val(9007199254740993LL);
    const std::vector<bool> numeric_valid = {
        true, true, true, false, false, false, false};
    auto equal_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::Equal,
        value,
        std::vector<proto::plan::GenericValue>());
    check(evaluate(equal_expr),
          {false, true, false, false, false, false, false},
          numeric_valid);

    auto term_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        std::vector<proto::plan::GenericValue>{value},
        false);
    check(evaluate(term_expr),
          {false, true, false, false, false, false, false},
          numeric_valid);

    auto greater_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::GreaterThan,
        value,
        std::vector<proto::plan::GenericValue>());
    check(evaluate(greater_expr),
          {false, false, true, false, false, false, false},
          numeric_valid);

    auto between_expr = std::make_shared<expr::BinaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        value,
        value,
        true,
        true);
    check(evaluate(between_expr),
          {false, true, false, false, false, false, false},
          numeric_valid);
}

TEST(JsonStatsBinaryRangeTest, ShreddingMatchesRawData) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);

    const std::vector<std::string> json_raw_data = {
        R"({"n": 1.0, "s": "alpha", "i": 9007199254740992, "u": 9223372036854775809})",
        R"({"n": 2.0, "s": "beta", "i": 9007199254740993})",
        R"({"n": 3.5, "s": "gamma", "i": 9007199254740994})",
        R"({"n": "2", "s": 2, "i": "9007199254740993"})",
        R"({"other": 0})",
        R"({"n": null, "s": null, "i": null})",
        R"({"n": 4.0, "s": "delta", "i": 1})",
        R"({"n": 5.0, "s": "epsilon", "i": 2})",
    };
    const std::vector<uint8_t> valid_data{0b01111111};

    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          TestLocalPath,
                                          1203,
                                          2203,
                                          3203,
                                          json_fid.get(),
                                          5203,
                                          1,
                                          &valid_data);
    EXPECT_FALSE(stats
                     ->GetShreddingField(milvus::index::JsonPointer({"n"}),
                                         JSONType::DOUBLE)
                     .empty());
    EXPECT_FALSE(stats
                     ->GetShreddingField(milvus::index::JsonPointer({"s"}),
                                         JSONType::STRING)
                     .empty());
    EXPECT_FALSE(stats
                     ->GetShreddingField(milvus::index::JsonPointer({"i"}),
                                         JSONType::INT64)
                     .empty());

    auto stats_segment = segcore::CreateSealedSegment(schema);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(stats_segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));
    auto raw_segment = segcore::CreateSealedSegment(schema);

    auto make_json_field = [&] {
        auto field =
            std::make_shared<FieldData<milvus::Json>>(DataType::JSON, true);
        field->FillFieldData(MakeNullableJsonArray(json_raw_data, valid_data));
        return field;
    };
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto stats_load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {make_json_field()}, cm);
    stats_segment->LoadFieldData(stats_load_info);
    stats_segment->DropFieldData(json_fid);
    ASSERT_FALSE(stats_segment->HasFieldData(json_fid));
    auto raw_load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {make_json_field()}, cm);
    raw_segment->LoadFieldData(raw_load_info);

    auto evaluate = [&](const expr::TypedExprPtr& filter_expr,
                        const segcore::SegmentInternalInterface* segment,
                        exec::OffsetVector* offsets = nullptr) {
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           filter_expr);
        return milvus::test::gen_filter_res(
            plan.get(), segment, json_raw_data.size(), MAX_TIMESTAMP, offsets);
    };
    auto expect_same = [](const ColumnVectorPtr& raw,
                          const ColumnVectorPtr& shredded) {
        ASSERT_EQ(raw->size(), shredded->size());
        TargetBitmapView raw_result(raw->GetRawData(), raw->size());
        TargetBitmapView raw_valid(raw->GetValidRawData(), raw->size());
        TargetBitmapView shredded_result(shredded->GetRawData(),
                                         shredded->size());
        TargetBitmapView shredded_valid(shredded->GetValidRawData(),
                                        shredded->size());
        for (size_t i = 0; i < raw->size(); ++i) {
            EXPECT_EQ(shredded_valid[i], raw_valid[i]) << "row " << i;
            EXPECT_EQ(shredded_result[i], raw_result[i]) << "row " << i;
        }
    };

    proto::plan::GenericValue number_lower;
    number_lower.set_int64_val(2);
    proto::plan::GenericValue number_upper;
    number_upper.set_float_val(4.0);
    auto number_expr = std::make_shared<expr::BinaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"n"}),
        number_lower,
        number_upper,
        true,
        true);
    expect_same(evaluate(number_expr, raw_segment.get()),
                evaluate(number_expr, stats_segment.get()));
    exec::OffsetVector offsets = {7, 2, 4, 1, 3, 5, 6, 0, 2};
    expect_same(evaluate(number_expr, raw_segment.get(), &offsets),
                evaluate(number_expr, stats_segment.get(), &offsets));

    auto unary_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"n"}),
        proto::plan::OpType::GreaterEqual,
        number_lower,
        std::vector<proto::plan::GenericValue>());
    {
        milvus::test::ExprBatchSizeGuard batch_size_guard(3);
        auto raw_batches = milvus::test::EvalExprInBatches(
            unary_expr, raw_segment.get(), json_raw_data.size());
        auto stats_batches = milvus::test::EvalExprInBatches(
            unary_expr, stats_segment.get(), json_raw_data.size());
        EXPECT_EQ(raw_batches.batch_sizes, (std::vector<int64_t>{3, 3, 2}));
        EXPECT_EQ(stats_batches.batch_sizes, (std::vector<int64_t>{3, 3, 2}));
        expect_same(raw_batches.result, stats_batches.result);
    }

    proto::plan::GenericValue string_lower;
    string_lower.set_string_val("beta");
    proto::plan::GenericValue string_upper;
    string_upper.set_string_val("gamma");
    auto string_expr = std::make_shared<expr::BinaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"s"}),
        string_lower,
        string_upper,
        true,
        false);
    expect_same(evaluate(string_expr, raw_segment.get()),
                evaluate(string_expr, stats_segment.get()));
    expect_same(evaluate(string_expr, raw_segment.get(), &offsets),
                evaluate(string_expr, stats_segment.get(), &offsets));

    proto::plan::GenericValue precise_lower;
    precise_lower.set_float_val(9007199254740992.0);
    proto::plan::GenericValue precise_upper;
    precise_upper.set_float_val(9007199254740994.0);
    auto precise_expr = std::make_shared<expr::BinaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"i"}),
        precise_lower,
        precise_upper,
        false,
        false);
    auto raw_precise = evaluate(precise_expr, raw_segment.get());
    auto shredded_precise = evaluate(precise_expr, stats_segment.get());
    expect_same(raw_precise, shredded_precise);
    expect_same(evaluate(precise_expr, raw_segment.get(), &offsets),
                evaluate(precise_expr, stats_segment.get(), &offsets));
    TargetBitmapView precise_result(raw_precise->GetRawData(),
                                    raw_precise->size());
    TargetBitmapView precise_valid(raw_precise->GetValidRawData(),
                                   raw_precise->size());
    EXPECT_TRUE(precise_valid[1]);
    EXPECT_TRUE(precise_result[1]);

    proto::plan::GenericValue uint64_double;
    uint64_double.set_float_val(9223372036854775808.0);
    auto uint64_expr = std::make_shared<expr::BinaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"u"}),
        uint64_double,
        uint64_double,
        true,
        true);
    auto raw_uint64 = evaluate(uint64_expr, raw_segment.get());
    auto stats_uint64 = evaluate(uint64_expr, stats_segment.get());
    expect_same(raw_uint64, stats_uint64);
    expect_same(evaluate(uint64_expr, raw_segment.get(), &offsets),
                evaluate(uint64_expr, stats_segment.get(), &offsets));
    TargetBitmapView uint64_result(raw_uint64->GetRawData(),
                                   raw_uint64->size());
    TargetBitmapView uint64_valid(raw_uint64->GetValidRawData(),
                                  raw_uint64->size());
    EXPECT_TRUE(uint64_valid[0]);
    EXPECT_TRUE(uint64_result[0]);
}

TEST(JsonStatsThreeValuedAuditTest,
     UnsafeInt64DoesNotAliasDoubleShreddingOrSharedData) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    auto segment = segcore::CreateSealedSegment(schema);

    const std::vector<std::string> json_raw_data = {
        R"({"typed": 9007199254740992.0, "shared": 9007199254740992.0, "typed_array": [9007199254740992.0], "shared_array": [9007199254740992.0]})",
        R"({"typed": 9007199254740994.0, "shared": 1.5, "typed_array": [9007199254740994.0], "shared_array": [1.5]})",
        R"({"typed": 1.0, "typed_array": [1.0]})",
        R"({"typed": 2.0, "typed_array": [2.0]})"};

    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          TestLocalPath,
                                          1202,
                                          2202,
                                          3202,
                                          json_fid.get(),
                                          5202,
                                          1);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));

    std::vector<milvus::Json> jsons;
    jsons.reserve(json_raw_data.size());
    for (const auto& json : json_raw_data) {
        jsons.emplace_back(simdjson::padded_string(json));
    }
    auto json_field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, false);
    json_field->add_json_data(jsons);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {json_field}, cm);
    segment->LoadFieldData(load_info);

    auto evaluate = [&](const expr::TypedExprPtr& filter_expr) {
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           filter_expr);
        return milvus::test::gen_filter_res(
            plan.get(), segment.get(), json_raw_data.size(), MAX_TIMESTAMP);
    };
    auto check_non_matches_are_known = [](const ColumnVectorPtr& result) {
        TargetBitmapView result_view(result->GetRawData(), result->size());
        TargetBitmapView valid_view(result->GetValidRawData(), result->size());
        for (size_t i : {0, 1}) {
            EXPECT_TRUE(valid_view[i]) << "row " << i;
            EXPECT_FALSE(result_view[i]) << "row " << i;
        }
    };

    proto::plan::GenericValue value;
    value.set_int64_val(9007199254740993LL);
    for (const auto* path : {"typed", "shared"}) {
        auto column = expr::ColumnInfo(json_fid, DataType::JSON, {path});
        check_non_matches_are_known(
            evaluate(std::make_shared<expr::UnaryRangeFilterExpr>(
                column,
                proto::plan::OpType::Equal,
                value,
                std::vector<proto::plan::GenericValue>())));
        check_non_matches_are_known(
            evaluate(std::make_shared<expr::TermFilterExpr>(
                column, std::vector<proto::plan::GenericValue>{value}, false)));
        check_non_matches_are_known(
            evaluate(std::make_shared<expr::BinaryRangeFilterExpr>(
                column, value, value, true, true)));
    }

    for (const auto* path : {"typed_array", "shared_array"}) {
        check_non_matches_are_known(
            evaluate(std::make_shared<expr::JsonContainsExpr>(
                expr::ColumnInfo(json_fid, DataType::JSON, {path}),
                proto::plan::JSONContainsExpr_JSONOp_Contains,
                true,
                std::vector<proto::plan::GenericValue>{value})));
    }
}

namespace {
class ShreddedOnlyGroupByColumn : public ChunkedVariableColumn<Json> {
 public:
    using ChunkedVariableColumn<Json>::ChunkedVariableColumn;

    PinWrapper<Chunk*>
    GetChunk(milvus::OpContext*, int64_t) const override {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "valid shredded group-by must not access raw JSON");
    }
};

class ShreddedOnlyGroupBySegment : public segcore::ChunkedSegmentSealedImpl {
 public:
    ShreddedOnlyGroupBySegment(SchemaPtr schema,
                               std::shared_ptr<JsonKeyStats> stats,
                               FieldId field,
                               std::shared_ptr<ChunkStorage> column)
        : ChunkedSegmentSealedImpl(schema,
                                   empty_index_meta,
                                   segcore::SegcoreConfig::default_config(),
                                   66),
          stats_(std::move(stats)),
          field_(field),
          column_(std::move(column)) {
    }

    bool
    HasFieldData(FieldId field) const override {
        return field == field_;
    }

    int64_t
    get_row_count() const override {
        return stats_->Count();
    }

    std::shared_ptr<JsonKeyStats>
    GetJsonStats(milvus::OpContext*, FieldId) const override {
        return stats_;
    }

    std::shared_ptr<ColumnInterface>
    GetColumn(FieldId field) const override {
        return field == field_ ? column_ : nullptr;
    }

 private:
    std::shared_ptr<JsonKeyStats> stats_;
    FieldId field_;
    std::shared_ptr<ChunkStorage> column_;
};
}  // namespace

TEST(JsonContainsByStatsTest, GroupByScalarReadersSurviveBuildUploadLoad) {
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON);
    const std::vector<std::string> documents{
        R"({"s":"one","n":9223372036854775807,"b":true,"":{"a/b":{"~key":"x"}}})",
        R"({"s":"two\n\u4e2d","n":-9223372036854775808,"b":false,"":{"a/b":{"~key":"y"}}})",
        R"({"s":"one","n":-17,"b":true,"":{"a/b":{"~key":"x"}}})",
    };
    auto stats = BuildAndLoadJsonKeyStats(documents,
                                          field,
                                          TestLocalPath,
                                          1266,
                                          2266,
                                          3266,
                                          field.get(),
                                          5266,
                                          1);
    arrow::BinaryBuilder builder;
    for (const auto& document : documents) {
        ASSERT_TRUE(builder.Append(document).ok());
    }
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(create_chunk((*schema)[field], {array}, false));
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::make_unique<TestChunkTranslator>(
            std::vector<int64_t>{static_cast<int64_t>(documents.size())},
            "shredded_group_by",
            std::move(chunks)),
        nullptr);
    auto column = std::make_shared<ShreddedOnlyGroupByColumn>(std::move(slot),
                                                              (*schema)[field]);
    ShreddedOnlyGroupBySegment segment(
        schema, std::move(stats), field, std::move(column));
    auto strings = exec::GetDataGetter<std::string, Json>(
        nullptr, segment, field, "/s", DataType::VARCHAR);
    auto integers = exec::GetDataGetter<int64_t, Json>(
        nullptr, segment, field, "/n", DataType::INT64);
    auto booleans = exec::GetDataGetter<bool, Json>(
        nullptr, segment, field, "/b", DataType::BOOL);
    auto nested = exec::GetDataGetter<std::string, Json>(
        nullptr, segment, field, "//a~1b/~0key", DataType::VARCHAR);
    std::map<std::string, int> groups;
    for (auto row : {2, 0, 1, 0}) {
        Json raw{simdjson::padded_string(documents[row])};
        EXPECT_EQ(strings->Get(row), raw.at<std::string_view>("/s").value());
        EXPECT_EQ(integers->Get(row), raw.at<int64_t>("/n").value());
        EXPECT_EQ(booleans->Get(row), raw.at<bool>("/b").value());
        EXPECT_EQ(nested->Get(row),
                  raw.at<std::string_view>("//a~1b/~0key").value());
        ++groups[strings->Get(row).value()];
    }
    EXPECT_EQ(groups["one"], 3);
    EXPECT_EQ(groups["two\n中"], 1);
    EXPECT_EQ((exec::GetDataGetter<int8_t, Json>(
                   nullptr, segment, field, "/n", DataType::INT8)
                   ->Get(2)),
              -17);
    EXPECT_EQ((exec::GetDataGetter<int16_t, Json>(
                   nullptr, segment, field, "/n", DataType::INT16)
                   ->Get(2)),
              -17);
    EXPECT_EQ((exec::GetDataGetter<int32_t, Json>(
                   nullptr, segment, field, "/n", DataType::INT32)
                   ->Get(2)),
              -17);
}

TEST(JsonContainsByStatsTest, GroupByReaderPreservesEmptyStrings) {
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON);
    const std::vector<std::string> documents{
        R"({"s":""})", R"({"s":"value"})", R"({"s":null})", R"({})"};
    auto stats = BuildAndLoadJsonKeyStats(documents,
                                          field,
                                          TestLocalPath,
                                          1267,
                                          2267,
                                          3267,
                                          field.get(),
                                          5267,
                                          1);
    auto reader = stats->CreateShreddingReader("/s", JSONType::STRING, 4);
    ASSERT_NE(reader, nullptr);
    ASSERT_TRUE(reader->Get(0).has_value());
    EXPECT_EQ(std::get<std::string>(*reader->Get(0)), "");
    ASSERT_TRUE(reader->Get(1).has_value());
    EXPECT_EQ(std::get<std::string>(*reader->Get(1)), "value");
    EXPECT_FALSE(reader->Get(2).has_value());
    EXPECT_FALSE(reader->Get(3).has_value());
    Json raw{simdjson::padded_string(documents[0])};
    EXPECT_EQ(raw.at<std::string_view>("/s").value(), "");
}

// A JSON path index must win over the shredded-column scan. JSON stats are
// only the fallback for paths without a usable index.
TEST(JsonStatsExecPathTest, PathIndexWinsOverJsonStats) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    auto segment = segcore::CreateSealedSegment(schema);

    const int N = 1000;
    std::vector<std::string> json_raw_data;
    json_raw_data.reserve(N);
    for (int i = 0; i < N; ++i) {
        json_raw_data.emplace_back(
            fmt::format(R"({{"a": {}, "b": {}}})", i % 5, i % 3));
    }

    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          TestLocalPath,
                                          /*collection_id=*/1301,
                                          /*partition_id=*/2301,
                                          /*segment_id=*/3301,
                                          json_fid.get(),
                                          /*build_id=*/5301,
                                          /*version_id=*/1);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));

    auto json_field = milvus::test::expr_index::JsonField(json_raw_data);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {json_field}, cm);
    segment->LoadFieldData(load_info);

    proto::plan::GenericValue three;
    three.set_int64_val(3);
    proto::plan::GenericValue one;
    one.set_int64_val(1);
    auto unary_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(
            json_fid, DataType::JSON, std::vector<std::string>{"a"}),
        proto::plan::OpType::Equal,
        three,
        std::vector<proto::plan::GenericValue>{});
    auto term_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(
            json_fid, DataType::JSON, std::vector<std::string>{"a"}),
        std::vector<proto::plan::GenericValue>{one, three},
        false);

    const auto unary_path = [&]() {
        exec::PhyUnaryRangeFilterExpr phy(
            {}, unary_expr, "unary-probe", nullptr, segment.get(), N, N, 0);
        phy.EnsureExecPathDetermined();
        return phy.GetExecPath();
    };
    const auto term_path = [&]() {
        exec::PhyTermFilterExpr phy({},
                                    term_expr,
                                    "term-probe",
                                    nullptr,
                                    segment.get(),
                                    N,
                                    MAX_TIMESTAMP,
                                    N,
                                    0);
        phy.EnsureExecPathDetermined();
        return phy.GetExecPath();
    };
    const auto evaluate = [&](const expr::TypedExprPtr& e) {
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, e);
        return query::ExecuteQueryExpr(plan, segment.get(), N, MAX_TIMESTAMP);
    };
    const auto check = [&](const BitsetType& unary_result,
                           const BitsetType& term_result) {
        ASSERT_EQ(unary_result.size(), N);
        ASSERT_EQ(term_result.size(), N);
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(bool(unary_result[i]), i % 5 == 3) << i;
            EXPECT_EQ(bool(term_result[i]), i % 5 == 1 || i % 5 == 3) << i;
        }
    };

    // No index on the field: the shredded columns serve the predicate.
    EXPECT_EQ(unary_path(), exec::ExprExecPath::JsonStats);
    EXPECT_EQ(term_path(), exec::ExprExecPath::JsonStats);
    check(evaluate(unary_expr), evaluate(term_expr));

    // An index on a sibling path cannot serve "/a": still the shredded scan.
    milvus::test::expr_index::InstallIndex(
        *segment,
        json_fid,
        DataType::JSON,
        milvus::test::expr_index::BuildIndex(
            json_fid,
            DataType::JSON,
            index::INVERTED_INDEX_TYPE,
            {json_field},
            {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "DOUBLE"}}));
    EXPECT_EQ(unary_path(), exec::ExprExecPath::JsonStats);
    EXPECT_EQ(term_path(), exec::ExprExecPath::JsonStats);

    // A path index on "/a" is preferred over the shredded scan.
    milvus::test::expr_index::InstallIndex(
        *segment,
        json_fid,
        DataType::JSON,
        milvus::test::expr_index::BuildIndex(
            json_fid,
            DataType::JSON,
            index::INVERTED_INDEX_TYPE,
            {json_field},
            {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}}));
    EXPECT_EQ(unary_path(), exec::ExprExecPath::ScalarIndex);
    EXPECT_EQ(term_path(), exec::ExprExecPath::ScalarIndex);
    check(evaluate(unary_expr), evaluate(term_expr));

    // The DOUBLE cast does not accept a string operand: the selector declines
    // the index and the predicate falls back to the shredded scan, not to a
    // raw scan.
    proto::plan::GenericValue three_str;
    three_str.set_string_val("3");
    auto string_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(
            json_fid, DataType::JSON, std::vector<std::string>{"a"}),
        proto::plan::OpType::Equal,
        three_str,
        std::vector<proto::plan::GenericValue>{});
    exec::PhyUnaryRangeFilterExpr string_phy(
        {}, string_expr, "string-probe", nullptr, segment.get(), N, N, 0);
    string_phy.EnsureExecPathDetermined();
    EXPECT_EQ(string_phy.GetExecPath(), exec::ExprExecPath::JsonStats);
}

// An NGRAM index on the path is a JSON index too, but it has no predicate
// reader, so the selector declines it for `==`: the predicate falls back to
// the shredded scan and keeps the raw semantics (array rows do not match).
TEST(JsonStatsExecPathTest, NgramPathIndexFallsBackToJsonStats) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    auto segment = segcore::CreateSealedSegment(schema);

    const int N = 200;
    std::vector<std::string> json_raw_data;
    json_raw_data.reserve(N);
    for (int i = 0; i < N; ++i) {
        json_raw_data.emplace_back(i % 2 == 0 ? R"({"a": "apple"})"
                                              : R"({"a": ["apple"]})");
    }
    auto stats = BuildAndLoadJsonKeyStats(json_raw_data,
                                          json_fid,
                                          TestLocalPath,
                                          /*collection_id=*/1303,
                                          /*partition_id=*/2303,
                                          /*segment_id=*/3303,
                                          json_fid.get(),
                                          /*build_id=*/5303,
                                          /*version_id=*/1);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));

    auto json_field = milvus::test::expr_index::JsonField(json_raw_data);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        0, 0, 0, json_fid.get(), {json_field}, cm);
    segment->LoadFieldData(load_info);
    milvus::test::expr_index::InstallIndex(
        *segment,
        json_fid,
        DataType::JSON,
        milvus::test::expr_index::BuildIndex(json_fid,
                                             DataType::JSON,
                                             index::NGRAM_INDEX_TYPE,
                                             {json_field},
                                             {{index::MIN_GRAM, 2},
                                              {index::MAX_GRAM, 4},
                                              {JSON_PATH, "/a"},
                                              {JSON_CAST_TYPE, "VARCHAR"}},
                                             DataType::NONE,
                                             false,
                                             true));

    proto::plan::GenericValue apple;
    apple.set_string_val("apple");
    auto equal_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(
            json_fid, DataType::JSON, std::vector<std::string>{"a"}),
        proto::plan::OpType::Equal,
        apple,
        std::vector<proto::plan::GenericValue>{});
    exec::PhyUnaryRangeFilterExpr phy(
        {}, equal_expr, "equal-probe", nullptr, segment.get(), N, N, 0);
    phy.EnsureExecPathDetermined();
    EXPECT_EQ(phy.GetExecPath(), exec::ExprExecPath::JsonStats);

    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, equal_expr);
    auto result =
        query::ExecuteQueryExpr(plan, segment.get(), N, MAX_TIMESTAMP);
    ASSERT_EQ(result.size(), N);
    for (int i = 0; i < N; ++i) {
        EXPECT_EQ(bool(result[i]), i % 2 == 0) << i;
    }
}

namespace {

// A sealed segment over `rows` with raw JSON loaded and, when `with_stats`,
// JSON shredding stats attached.
struct ExecPathFixture {
    SchemaPtr schema;
    FieldId json_fid;
    segcore::SegmentSealedUPtr segment;
    std::shared_ptr<FieldData<milvus::Json>> json_field;
    int64_t n;
};

ExecPathFixture
MakeExecPathFixture(const std::vector<std::string>& rows,
                    bool with_stats,
                    int64_t ids) {
    ExecPathFixture f;
    f.schema = std::make_shared<Schema>();
    f.json_fid = f.schema->AddDebugField("json", DataType::JSON);
    f.segment =
        segcore::CreateSealedSegment(f.schema, empty_index_meta, ids + 3);
    f.n = static_cast<int64_t>(rows.size());
    if (with_stats) {
        auto stats = BuildAndLoadJsonKeyStats(rows,
                                              f.json_fid,
                                              TestLocalPath,
                                              ids + 1,
                                              ids + 2,
                                              ids + 3,
                                              f.json_fid.get(),
                                              ids + 5,
                                              1);
        auto* sealed =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(f.segment.get());
        AssertInfo(sealed != nullptr, "expected a ChunkedSegmentSealedImpl");
        sealed->SetJsonStatsForTesting(f.json_fid,
                                       MakeTestJsonStatsSlot(std::move(stats)));
    }
    f.json_field = milvus::test::expr_index::JsonField(rows);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    f.segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
        0, 0, 0, f.json_fid.get(), {f.json_field}, cm));
    return f;
}

BitsetType
EvaluateFilter(const expr::TypedExprPtr& e, const ExecPathFixture& f) {
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, e);
    return query::ExecuteQueryExpr(plan, f.segment.get(), f.n, MAX_TIMESTAMP);
}

template <typename Pred>
void
ExpectRows(const BitsetType& result, Pred expected, const std::string& what) {
    for (int64_t i = 0; i < static_cast<int64_t>(result.size()); ++i) {
        EXPECT_EQ(bool(result[i]), expected(i)) << what << " row " << i;
    }
}

exec::ExprExecPath
ContainsPath(const std::shared_ptr<expr::JsonContainsExpr>& e,
             const ExecPathFixture& f) {
    exec::PhyJsonContainsFilterExpr phy(
        {}, e, "contains-probe", nullptr, f.segment.get(), f.n, f.n, 0);
    phy.EnsureExecPathDetermined();
    return phy.GetExecPath();
}

std::shared_ptr<expr::JsonContainsExpr>
ContainsInt(const ExecPathFixture& f, int64_t value) {
    proto::plan::GenericValue literal;
    literal.set_int64_val(value);
    return std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(f.json_fid, DataType::JSON, {"tags"}),
        proto::plan::JSONContainsExpr_JSONOp_Contains,
        true,
        std::vector<proto::plan::GenericValue>{literal});
}

}  // namespace

// A typed ARRAY_* JSON path index serves JSON_CONTAINS ahead of JSON stats,
// like every other JSON predicate. An int64 literal that a DOUBLE projection
// cannot represent exactly is rejected before the selector, so it still falls
// back to JSON stats.
TEST(JsonStatsExecPathTest, TypedArrayIndexWinsOverJsonStatsForContains) {
    std::vector<std::string> rows;
    for (int i = 0; i < 100; ++i) {
        switch (i % 5) {
            case 0:
                rows.emplace_back(R"({"tags": [1, 2]})");
                break;
            case 1:
                rows.emplace_back(R"({"tags": [3]})");
                break;
            case 2:
                rows.emplace_back(R"({"other": 1})");
                break;
            case 3:
                rows.emplace_back(R"({"tags": 1})");
                break;
            default:
                rows.emplace_back(R"({"tags": null})");
        }
    }
    struct Case {
        const char* index_type;
        int64_t bitmap_limit;
        const char* family;
        int64_t ids;
    };
    for (const auto& c :
         {Case{index::INVERTED_INDEX_TYPE, 0, index::families::kInverted, 1430},
          Case{index::HYBRID_INDEX_TYPE, 16, index::families::kBitmap, 1460},
          Case{index::ASCENDING_SORT, 0, index::families::kSort, 1465}}) {
        SCOPED_TRACE(c.index_type);
        auto f = MakeExecPathFixture(rows, true, c.ids);
        Config params{
            {JSON_PATH, "/tags"},
            {JSON_CAST_TYPE, "ARRAY_DOUBLE"},
            {index::SCALAR_INDEX_ENGINE_VERSION, kArrayHybridStlSortMinVersion},
            {index::ENABLE_ARRAY_SORT_INDEX, true}};
        if (c.bitmap_limit > 0) {
            params[index::BITMAP_INDEX_CARDINALITY_LIMIT] = c.bitmap_limit;
        }
        auto opened = milvus::test::expr_index::BuildIndex(
            f.json_fid, DataType::JSON, c.index_type, {f.json_field}, params);
        ASSERT_EQ(opened.family, c.family);
        milvus::test::expr_index::InstallIndex(
            *f.segment, f.json_fid, DataType::JSON, std::move(opened));

        auto contains = ContainsInt(f, 1);
        EXPECT_EQ(ContainsPath(contains, f), exec::ExprExecPath::ScalarIndex);
        ExpectRows(
            EvaluateFilter(contains, f),
            [](int64_t i) { return i % 5 == 0; },
            "contains(tags, 1)");

        EXPECT_EQ(ContainsPath(ContainsInt(f, 9007199254740993), f),
                  exec::ExprExecPath::JsonStats);
    }
}

namespace {

// Unmarked arrays model DOM lookup independently of missing validity data.
enum class ProjectionFile {
    Legacy,
    MissingBitset,
    Unmarked,
    Future,
    Malformed,
    Current
};

struct ProjectionCase {
    std::string type;
    std::string family;
    int version = 3;
};

// Repack builder output to test how the sealed loader infers compatibility.
segcore::LoadIndexInfo
LoadProjectionFile(const ExecPathFixture& f,
                   const ProjectionCase& route,
                   const std::shared_ptr<FieldData<Json>>& dom_field,
                   ProjectionFile variant,
                   int version,
                   bool mmap,
                   std::vector<std::string>& files) {
    const auto& type = route.type;
    const bool ngram = type == index::NGRAM_INDEX_TYPE;
    const bool bitmap = route.family == index::families::kBitmap;
    segcore::LoadIndexInfo info{};
    info.field_id = f.json_fid.get();
    info.field_type = DataType::JSON;
    info.schema = (*f.schema)[f.json_fid].ToProto();
    info.index_id = 57364;
    info.index_build_id = 5736400 + milvus::test::expr_index::NextFixtureId();
    info.segment_id = f.segment->get_segment_id();
    info.index_version = 1;
    info.index_engine_version = version;
    info.enable_mmap = mmap;
    info.warmup_policy = "disable";
    info.num_rows = f.n;
    info.index_params = {
        {index::INDEX_TYPE, type},
        {index::SCALAR_INDEX_ENGINE_VERSION, std::to_string(version)},
        {JSON_PATH, ngram ? "/s" : "/tags"},
        {JSON_CAST_TYPE, ngram ? "VARCHAR" : "ARRAY_DOUBLE"},
        {LOAD_PRIORITY, "HIGH"}};
    if (ngram) {
        info.index_params[index::MIN_GRAM] = "2";
        info.index_params[index::MAX_GRAM] = "4";
    }
    if (type == index::HYBRID_INDEX_TYPE) {
        info.index_params[index::BITMAP_INDEX_CARDINALITY_LIMIT] =
            bitmap ? "16" : "1";
    }
    if (route.family == index::families::kSort) {
        info.index_params[index::ENABLE_ARRAY_SORT_INDEX] = "true";
    }
    auto params = index::ParseConfigFromIndexParams(info.index_params);
    params[index::FIELD_ID] = info.field_id;
    params["nullable"] = true;
    params["num_rows"] = f.n;
    auto adapted = index::AdaptIndexType(
        {.index_type = type, .field_type = DataType::JSON, .params = params});
    auto builder =
        indexbuilder::MakeScalarBuildInputMaterializer(DataType::JSON,
                                                       adapted.value_type,
                                                       f.n,
                                                       adapted.family,
                                                       adapted.params);
    builder->Add(variant == ProjectionFile::Unmarked && !ngram ? dom_field
                                                               : f.json_field);
    auto artifact = std::move(*builder).Build();
    auto data = version >= 3 ? index::test::SerializeV3(*artifact)
                             : index::test::SerializeV1V2(*artifact);
    if (bitmap && variant == ProjectionFile::Unmarked) {
        EXPECT_EQ(data.entries.count(index::BITMAP_INDEX_VALID_BITSET), 1);
    }
    if (variant == ProjectionFile::Legacy ||
        variant == ProjectionFile::MissingBitset) {
        // No document is field NULL: buggy writers emitted no null offsets.
        if (bitmap) {
            EXPECT_EQ(data.entries.erase(index::BITMAP_INDEX_VALID_BITSET), 1);
        } else {
            EXPECT_EQ(data.entries.erase(index::INDEX_NULL_OFFSET), 1);
            if (version >= 3) {
                data.metadata[index::HAS_NULL] = false;
            }
        }
    }
    if (variant == ProjectionFile::Legacy ||
        variant == ProjectionFile::Unmarked) {
        data.metadata.erase(index::JSON_PROJECTION_VALIDITY_VERSION);
    } else if (variant == ProjectionFile::Future) {
        data.metadata[index::JSON_PROJECTION_VALIDITY_VERSION] = 2;
    } else if (variant == ProjectionFile::Malformed) {
        data.metadata[index::JSON_PROJECTION_VALIDITY_VERSION] = "1";
    }
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    storage::FileManagerContext context(
        storage::FieldDataMeta{
            0, 0, info.segment_id, info.field_id, info.schema},
        storage::IndexMeta{
            info.segment_id, info.field_id, info.index_build_id, 1},
        cm,
        segcore::GetDefaultArrowFileSystem());
    if (version >= 3) {
        auto bytes = index::test::MakePackedArtifactBuffer(data);
        storage::MemFileManagerImpl manager(context);
        auto path = manager.GetRemoteIndexObjectPrefix() + "/" +
                    index::PackedScalarIndexFileName(adapted.artifact_type);
        cm->Write(path, bytes->mutable_data(), bytes->size());
        info.index_files = {path};
        info.index_size = bytes->size();
    } else {
        storage::V1DiskSink sink(context);
        for (const auto& [name, bytes] : data.entries) {
            sink.WriteEntry(name, bytes.data(), bytes.size());
        }
        auto stats = sink.Finish();
        for (const auto& file : stats.Files()) {
            info.index_files.push_back(file.file_name);
            info.index_size += file.file_size;
        }
    }
    files.insert(files.end(), info.index_files.begin(), info.index_files.end());
    tracer::TraceContext trace{};
    segcore::LoadIndexData(trace, &info);
    return info;
}

}  // namespace

// Legacy files must behave like no index until a compatible rebuild replaces them.
TEST(JsonStatsExecPathTest, ProjectionValidityAcrossRebuild) {
    const std::vector<std::string> rows{R"({"tags":[1],"s":"hello"})",
                                        R"({"tags":[],"s":""})",
                                        R"({"tags":["x"],"s":"x"})",
                                        R"({"tags":[2],"s":"bye"})",
                                        R"({"tags":1,"s":1})",
                                        R"({"tags":null,"s":null})",
                                        R"({"tags":{},"s":["hello"]})",
                                        R"({})",
                                        R"({"ta\u0067s":[1]})",
                                        R"({"ta\u0067s":[1],"tags":[2]})"};
    // DOM selected the first decoded "tags" in both rows; keep the segment bytes untouched.
    auto dom_rows = rows;
    dom_rows[rows.size() - 2] = dom_rows.back() = R"({"tags":[1]})";
    auto dom_field = milvus::test::expr_index::JsonField(dom_rows);
    std::vector<std::string> files;
    auto cleanup = folly::makeGuard([&] {
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        for (const auto& path : files) {
            cm->Remove(path);
        }
    });
    auto raw = MakeExecPathFixture(rows, false, 573640);
    auto contains = ContainsInt(raw, 1);
    proto::plan::GenericValue literal;
    literal.set_string_val("hello");
    auto like = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(raw.json_fid, DataType::JSON, {"s"}),
        proto::plan::InnerMatch,
        literal);
    auto either = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::Or, contains, like);
    std::vector<expr::TypedExprPtr> probes{
        contains, ContainsInt(raw, 2), like, either};
    for (auto op : {proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
                    proto::plan::JSONContainsExpr_JSONOp_ContainsAll}) {
        for (auto terms :
             {contains->vals_, std::vector<proto::plan::GenericValue>{}}) {
            probes.push_back(std::make_shared<expr::JsonContainsExpr>(
                contains->column_, op, true, terms));
        }
    }
    const auto positive_count = probes.size();
    for (size_t i = 0; i < positive_count; ++i) {
        probes.push_back(std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, probes[i]));
    }
    auto evaluate = [&](const ExecPathFixture& f) {
        std::vector<ColumnVectorPtr> results;
        for (const auto& probe : probes) {
            results.push_back(
                milvus::test::EvalExprInBatches(probe, f.segment.get(), f.n)
                    .result);
        }
        return results;
    };
    const auto raw_results = evaluate(raw);
    auto check = [&](const ExecPathFixture& f,
                     const std::vector<ColumnVectorPtr>& reference) {
        for (size_t p = 0; p < probes.size(); ++p) {
            const auto& probe = probes[p];
            SCOPED_TRACE(probe->ToString());
            const auto& expected = reference[p];
            auto actual =
                milvus::test::EvalExprInBatches(probe, f.segment.get(), f.n)
                    .result;
            const BitsetTypeView hits(actual->GetRawData(), f.n);
            const BitsetTypeView valid(actual->GetValidRawData(), f.n);
            const BitsetTypeView raw_hits(expected->GetRawData(), f.n);
            const BitsetTypeView raw_valid(expected->GetValidRawData(), f.n);
            for (int64_t i = 0; i < f.n; ++i) {
                EXPECT_EQ(hits[i], raw_hits[i]) << i;
                EXPECT_EQ(valid[i], raw_valid[i]) << i;
            }
        }
    };
    int id = 573650;
    using namespace index::families;
    for (const auto& route :
         {ProjectionCase{index::INVERTED_INDEX_TYPE, kInverted},
          ProjectionCase{index::HYBRID_INDEX_TYPE, kBitmap},
          ProjectionCase{index::HYBRID_INDEX_TYPE, kInverted},
          ProjectionCase{
              index::HYBRID_INDEX_TYPE, kSort, kArrayHybridStlSortMinVersion},
          ProjectionCase{
              index::ASCENDING_SORT, kSort, kArrayHybridStlSortMinVersion},
          ProjectionCase{index::NGRAM_INDEX_TYPE, kNgram}}) {
        const auto& type = route.type;
        SCOPED_TRACE(type + "/" + route.family);
        std::optional<ExecPathFixture> rebuilt;
        for (bool stats : {false, true}) {
            SCOPED_TRACE(stats);
            auto f = MakeExecPathFixture(rows, stats, id += 10);
            auto* sealed = static_cast<segcore::ChunkedSegmentSealedImpl*>(
                f.segment.get());
            auto path = [&] {
                if (type != index::NGRAM_INDEX_TYPE) {
                    return ContainsPath(contains, f);
                }
                exec::PhyUnaryRangeFilterExpr phy(
                    {}, like, "like", nullptr, f.segment.get(), f.n, f.n, 0);
                return phy.GetExecPath();
            };
            const auto baseline = path();
            EXPECT_EQ(baseline,
                      stats ? exec::ExprExecPath::JsonStats
                            : exec::ExprExecPath::RawData);
            // Stats can resolve escaped keys differently from raw containment.
            const auto control = stats ? evaluate(f) : raw_results;
            auto opens = std::make_shared<std::atomic<int>>(0);
            auto install = [&](ProjectionFile variant, int version) {
                SCOPED_TRACE(static_cast<int>(variant));
                SCOPED_TRACE(version);
                auto info = LoadProjectionFile(
                    f, route, dom_field, variant, version, stats, files);
                const bool current = variant == ProjectionFile::Current;
                EXPECT_EQ(info.incompatible_json_projection_validity, !current);
                EXPECT_EQ(info.index_family, route.family);
                info.index = std::make_shared<
                    milvus::test::expr_index::ReaderDecoratingIndex>(
                    std::move(info.index),
                    info.index_caps,
                    [opens](index::IIndexReaderBasePtr reader) {
                        ++*opens;
                        return reader;
                    });
                auto generation =
                    sealed->CaptureReadSnapshot()->GetExprCacheGeneration();
                sealed->TestLoadIndex(info, true, nullptr);
                ASSERT_NE(generation, nullptr);
                EXPECT_TRUE(generation->IsRetired());
                EXPECT_NE(
                    generation,
                    sealed->CaptureReadSnapshot()->GetExprCacheGeneration());
                EXPECT_EQ(path(),
                          current ? exec::ExprExecPath::ScalarIndex : baseline);
                check(f,
                      current && type != index::NGRAM_INDEX_TYPE ? raw_results
                                                                 : control);
                if (current) {
                    EXPECT_GT(opens->load(), 0);
                } else {
                    EXPECT_EQ(opens->load(), 0);
                }
            };
            if (type == index::INVERTED_INDEX_TYPE ||
                type == index::NGRAM_INDEX_TYPE) {
                EXPECT_THROW(LoadProjectionFile(f,
                                                route,
                                                dom_field,
                                                ProjectionFile::Malformed,
                                                3,
                                                stats,
                                                files),
                             SegcoreError);
                install(ProjectionFile::Future, 3);
            }
            if (route.family == kBitmap) {
                install(ProjectionFile::MissingBitset, 3);
            }
            if (route.family == kBitmap || type == index::INVERTED_INDEX_TYPE ||
                type == index::NGRAM_INDEX_TYPE) {
                install(ProjectionFile::Legacy, stats ? 2 : 1);
                install(ProjectionFile::Legacy, 3);
            }
            install(ProjectionFile::Unmarked, route.version);
            if (rebuilt) {
                // Reuse the same predicates across segments at different rebuild stages.
                check(*rebuilt, raw_results);
                check(f, control);
                EXPECT_EQ(opens->load(), 0);
            }
            install(ProjectionFile::Current, route.version);
            rebuilt.emplace(std::move(f));
        }
    }
}

class JsonStatsExistsOrderTest : public ::testing::TestWithParam<bool> {};

TEST_P(JsonStatsExistsOrderTest, ResolvedParentSkipsRemainingColumns) {
    DisableExprCache disable_cache;
    milvus::test::ExprBatchSizeGuard batch_size(7);
    constexpr int64_t n =
        17;  // Exercise a partial bitmap word and final batch.
    const bool array_first = GetParam();
    const std::string scalar_key = array_first ? "z" : "a";
    enum LastRow {
        Scalar,
        ComplementaryScalars,
        Array,
        EmptyArray,
        Shared,
        Empty
    };
    for (auto last_row :
         {Scalar, ComplementaryScalars, Array, EmptyArray, Shared, Empty}) {
        SCOPED_TRACE(last_row);
        const int64_t id = 55594 + last_row + (array_first ? 10 : 0);
        auto schema = std::make_shared<Schema>();
        auto fid = schema->AddDebugField("json", DataType::JSON);
        auto segment = segcore::CreateSealedSegment(schema);
        auto nulls = nlohmann::json::array();
        for (int i = 0; i < 1024; ++i) {
            nulls.push_back(nullptr);
        }
        std::vector<std::string> rows;
        for (int64_t i = 0; i < n; ++i) {
            nlohmann::json parent = {
                {scalar_key, 1}, {"b", nulls}, {"c", nullptr}, {"d", nulls}};
            if (last_row == ComplementaryScalars) {
                // Neither scalar alone covers every row, but their OR does.
                parent[scalar_key] = nullptr;
                parent["zz"] = nullptr;
                parent[i % 2 == 0 ? scalar_key : "zz"] = 1;
            } else if (i == n - 1 && last_row != Scalar) {
                parent[scalar_key] = nullptr;
                if (last_row == Array) {
                    parent["b"] = nlohmann::json::array({1});
                } else if (last_row == EmptyArray) {
                    // Valid shredded array with only null elements still
                    // establishes path presence via validity alone.
                    parent["b"] = nulls;
                } else {
                    parent["b"] = nullptr;
                    parent["d"] = nullptr;
                    if (last_row == Shared) {
                        parent["c"] = 1;
                    }
                }
            }
            // Resolved rows can have NULL array entries too.
            if (i == 1) {
                parent["b"] = nullptr;
                parent["d"] = nullptr;
            }
            rows.push_back(nlohmann::json({{"parent", parent}}).dump());
        }
        auto stats = BuildAndLoadJsonKeyStats(
            rows, fid, TestLocalPath, 55594, 55594, id, fid.get(), id, 1);
        auto scalar =
            stats->GetShreddingField("/parent/" + scalar_key, JSONType::INT64);
        auto first_array =
            stats->GetShreddingField("/parent/b", JSONType::ARRAY);
        auto second_array =
            stats->GetShreddingField("/parent/d", JSONType::ARRAY);
        ASSERT_FALSE(scalar.empty());
        ASSERT_FALSE(first_array.empty());
        ASSERT_FALSE(second_array.empty());
        if (array_first) {
            ASSERT_LT(second_array, scalar);
        } else {
            ASSERT_LT(scalar, first_array);
        }
        ASSERT_LT(first_array, second_array);
        if (last_row == ComplementaryScalars) {
            auto other =
                stats->GetShreddingField("/parent/zz", JSONType::INT64);
            ASSERT_FALSE(other.empty());
            ASSERT_LT(second_array, other);
        }
        ASSERT_TRUE(stats->GetShreddingFields("/parent/c").empty());

        // The wrapper only needs row metadata; all reads delegate to the real
        // loaded stats column. Keep a valid backing column for its base class.
        arrow::BinaryBuilder builder;
        for (const auto& row : rows) {
            ASSERT_TRUE(builder.Append(row).ok());
        }
        std::shared_ptr<arrow::Array> values;
        ASSERT_TRUE(builder.Finish(&values).ok());
        std::vector<std::unique_ptr<Chunk>> chunks;
        chunks.push_back(create_chunk((*schema)[fid], {values}, false));
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::make_unique<TestChunkTranslator>(
                std::vector<int64_t>{n},
                fmt::format("exists_short_circuit_{}", id),
                std::move(chunks)),
            nullptr);
        auto wrap = [&](std::shared_ptr<ColumnInterface>& column) {
            auto counted = std::make_shared<CountingExistsColumn>(
                slot, (*schema)[fid], column);
            column = counted;
            return counted;
        };
        // Rechunk the real loaded BSON bytes to make physical read assertions
        // deterministic. The final cell mixes resolved and unresolved rows.
        auto wrap_array = [&](const std::string& field_name) {
            auto& column = JsonStatsProjectionTestAccessor::ShreddingColumn(
                *stats, field_name);
            auto cursor = column->Scan(
                nullptr, ScanOptions::ForData(0, TargetType::StringView));
            arrow::BinaryBuilder binary;
            ScanBatch batch;
            while (cursor->Next(n, ScanReadMode::DataAndValidity, &batch)) {
                const auto* data = batch.values.data_as<std::string_view>();
                for (int64_t i = 0; i < batch.size; ++i) {
                    if (batch.validity && !batch.validity[i]) {
                        EXPECT_TRUE(binary.AppendNull().ok());
                    } else {
                        EXPECT_TRUE(
                            binary.Append(data[i].data(), data[i].size()).ok());
                    }
                }
            }
            std::shared_ptr<arrow::Array> bson_values;
            EXPECT_TRUE(binary.Finish(&bson_values).ok());
            FieldMeta meta(FieldName(field_name),
                           fid,
                           DataType::STRING,
                           true,
                           std::nullopt);
            const std::vector<int64_t> cell_rows{5, 7, 5};
            std::vector<std::unique_ptr<Chunk>> array_chunks;
            int64_t offset = 0;
            for (auto count : cell_rows) {
                array_chunks.push_back(create_chunk(
                    meta, {bson_values->Slice(offset, count)}, false));
                offset += count;
            }
            auto array_slot =
                cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
                    std::make_unique<TestChunkTranslator>(
                        cell_rows,
                        fmt::format("exists_payload_{}_{}", id, field_name),
                        std::move(array_chunks)),
                    nullptr);
            auto counted = std::make_shared<CountingExistsArrayColumn>(
                std::move(array_slot), meta);
            column = counted;
            return counted;
        };
        auto array_b = wrap_array(first_array);
        auto array_d = wrap_array(second_array);
        ASSERT_NE(JsonStatsProjectionTestAccessor::SharedColumn(*stats),
                  nullptr);
        auto shared =
            wrap(JsonStatsProjectionTestAccessor::SharedColumn(*stats));
        auto* sealed =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        sealed->SetJsonStatsForTesting(fid,
                                       MakeTestJsonStatsSlot(std::move(stats)));
        auto field = milvus::test::expr_index::JsonField(rows);
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
            55594, 55594, id, fid.get(), {field}, cm));

        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fid, DataType::JSON, {"parent"}));
        exec::PhyExistsFilterExpr probe(
            {}, exists, "exists-probe", nullptr, segment.get(), n, n, 0);
        probe.EnsureExecPathDetermined();
        ASSERT_EQ(probe.GetExecPath(), exec::ExprExecPath::JsonStats);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, exists);
        auto result =
            query::ExecuteQueryExpr(plan, segment.get(), n, MAX_TIMESTAMP);
        ASSERT_EQ(result.size(), n);
        for (int64_t i = 0; i < n; ++i) {
            EXPECT_TRUE(result[i]) << i;
            EXPECT_EQ(bool(result[i]),
                      Json(simdjson::padded_string(rows[i])).exist("/parent"))
                << i;
        }
        const bool scalars_resolve =
            last_row == Scalar || last_row == ComplementaryScalars;
        const bool b_resolves = last_row == Array || last_row == EmptyArray;
        EXPECT_EQ(array_b->array_scans, scalars_resolve ? 0 : 1);
        EXPECT_EQ(array_d->array_scans, scalars_resolve || b_resolves ? 0 : 1);
        EXPECT_EQ(shared->shared_reads == 0, scalars_resolve || b_resolves);
        EXPECT_EQ(
            array_b->pinned_chunks,
            scalars_resolve ? std::vector<int64_t>{} : std::vector<int64_t>{2});
        EXPECT_EQ(array_d->pinned_chunks,
                  scalars_resolve || b_resolves ? std::vector<int64_t>{}
                                                : std::vector<int64_t>{2});
    }
}

INSTANTIATE_TEST_SUITE_P(JsonStatsFieldNameOrder,
                         JsonStatsExistsOrderTest,
                         ::testing::Bool());

namespace {

segcore::SegmentSealedUPtr
LoadLegacyJsonPathIndex(const SchemaPtr& schema,
                        const FieldDataPtr& data,
                        const storage::FileManagerContext& context) {
    const auto& meta = context.fieldDataMeta;
    const FieldId field(meta.field_id);
    const auto count = data->get_num_rows();
    // Use the scattered writer and the segment loader. Installing an index
    // by hand with a separately loaded column would mask raw-data pruning.
    const auto adapted = AdaptIndexType({
        .index_type = INVERTED_INDEX_TYPE,
        .field_type = DataType::JSON,
        .params = {{JSON_PATH, "/a"},
                   {JSON_CAST_TYPE, "VARCHAR"},
                   {FIELD_ID, field.get()},
                   {SCALAR_INDEX_ENGINE_VERSION, 2},
                   {"nullable", true},
                   {"num_rows", count}},
    });
    auto materializer =
        indexbuilder::MakeScalarBuildInputMaterializer(DataType::JSON,
                                                       adapted.value_type,
                                                       count,
                                                       adapted.family,
                                                       adapted.params);
    materializer->Add(data);
    auto artifact = std::move(*materializer).Build();
    storage::V1DiskSink sink(context);
    artifact->Serialize(sink);
    const auto files = sink.Finish();
    sink.ReleaseLocalStaging();

    proto::segcore::SegmentLoadInfo info;
    info.set_collectionid(meta.collection_id);
    info.set_partitionid(meta.partition_id);
    info.set_segmentid(meta.segment_id);
    info.set_num_of_rows(count);
    info.set_insert_channel("json-legacy-index");
    info.set_priority(proto::common::LoadPriority::HIGH);
    auto* index_info = info.add_index_infos();
    index_info->set_fieldid(field.get());
    index_info->set_buildid(context.indexMeta.build_id);
    index_info->set_indexid(context.indexMeta.build_id);
    index_info->set_index_version(context.indexMeta.index_version);
    index_info->set_current_scalar_index_version(2);
    index_info->set_index_size(files.MemSize());
    index_info->set_num_rows(count);
    for (const auto& file : files.Files()) {
        const auto name = std::filesystem::path(file.file_name).filename();
        EXPECT_NE(name, INDEX_JSON_NULL_VALUE_OFFSET_FILE_NAME);
        EXPECT_NE(name, INDEX_JSON_EMPTY_CONTAINER_OFFSET_FILE_NAME);
        index_info->add_index_file_paths(file.file_name);
    }
    const auto add_param = [&](const std::string& key,
                               const std::string& value) {
        auto* kv = index_info->add_index_params();
        kv->set_key(key);
        kv->set_value(value);
    };
    add_param(INDEX_TYPE, INVERTED_INDEX_TYPE);
    add_param(JSON_PATH, "/a");
    add_param(JSON_CAST_TYPE, "VARCHAR");
    add_param(LOAD_PRIORITY, "HIGH");
    add_param("warmup", "disable");

    const auto add_binlog = [&](FieldId fid, const FieldDataPtr& chunk) {
        const auto raw =
            PrepareSingleFieldInsertBinlog(meta.collection_id,
                                           meta.partition_id,
                                           meta.segment_id,
                                           fid.get(),
                                           {chunk},
                                           context.chunkManagerPtr);
        const auto& file = raw.field_infos.at(fid.get());
        auto* field_log = info.add_binlog_paths();
        field_log->set_fieldid(fid.get());
        auto* log = field_log->add_binlogs();
        log->set_log_path(file.insert_files.front());
        log->set_entries_num(file.entries_nums.front());
        log->set_log_size(file.memory_sizes.front());
    };
    auto keys =
        storage::CreateFieldData(DataType::INT64, DataType::NONE, false);
    std::vector<int64_t> values(count);
    std::iota(values.begin(), values.end(), 0);
    keys->FillFieldData(values.data(), values.size());
    add_binlog(schema->get_primary_field_id().value(), keys);
    add_binlog(field, data);

    auto segment =
        segcore::CreateSealedSegment(schema, empty_index_meta, meta.segment_id);
    segment->SetLoadInfo(std::move(info));
    tracer::TraceContext trace{};
    OpContext ctx;
    segment->Load(trace, &ctx);
    return segment;
}

}  // namespace

TEST(JsonStatsExistsTest, AllAtOnceBoundsUnresolvedRawReads) {
    DisableExprCache disable_cache;
    class RecordingColumn final : public ChunkedVariableColumn<Json> {
     public:
        using ChunkedVariableColumn<Json>::ChunkedVariableColumn;
        mutable std::vector<int64_t> sizes;
        mutable std::vector<int64_t> scan_sizes;
        mutable std::vector<int64_t> scan_requested_lengths;
        mutable std::vector<int64_t> scan_starts;
        mutable int64_t scans = 0;

        TakeResultPtr
        Take(OpContext* ctx, TakeOptions options) const override {
            sizes.push_back(options.offsets.size);
            return ChunkedVariableColumn<Json>::Take(ctx, std::move(options));
        }

        ScanResult
        Scan(OpContext* ctx, const ScanOptions& options) const override {
            ++scans;
            scan_starts.push_back(options.start_offset);
            class RecordingCursor final : public ScanCursor {
             public:
                RecordingCursor(ScanResult inner,
                                std::vector<int64_t>& sizes_out,
                                std::vector<int64_t>& requested_out)
                    : inner_(std::move(inner)),
                      sizes_out_(sizes_out),
                      requested_out_(requested_out) {
                }

                int64_t
                Position() const override {
                    return inner_->Position();
                }

                void
                Seek(int64_t position) override {
                    inner_->Seek(position);
                }

                bool
                Next(int64_t length,
                     ScanReadMode read_mode,
                     ScanBatch* out) override {
                    requested_out_.push_back(length);
                    const bool ok = inner_->Next(length, read_mode, out);
                    if (ok) {
                        sizes_out_.push_back(out->size);
                    }
                    return ok;
                }

             private:
                ScanResult inner_;
                std::vector<int64_t>& sizes_out_;
                std::vector<int64_t>& requested_out_;
            };
            auto inner = ChunkedVariableColumn<Json>::Scan(ctx, options);
            if (!inner) {
                return inner;
            }
            return std::make_unique<RecordingCursor>(
                std::move(inner), scan_sizes, scan_requested_lengths);
        }
    };
    class Segment final : public segcore::ChunkedSegmentSealedImpl {
     public:
        using ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl;
        std::shared_ptr<RecordingColumn> raw;
        std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
        GetDataScanResources(FieldId) const override {
            return {raw, {}};
        }
        bool
        HasFieldData(FieldId) const override {
            return raw != nullptr;
        }
        int64_t
        get_row_count() const override {
            return raw ? raw->NumRows() : 0;
        }
    };

    constexpr int64_t kRawBatchSize = 7;
    const auto run_case = [&](int64_t id,
                              const std::string& slot_name,
                              const std::vector<std::string>& rows,
                              const std::string& path,
                              const std::vector<bool>& expected_exists,
                              const std::vector<int64_t>& expected_take_sizes,
                              int64_t expected_scans,
                              const std::vector<int64_t>& expected_scan_starts,
                              const std::vector<int64_t>& expected_scan_sizes) {
        SCOPED_TRACE(slot_name);
        const auto n = static_cast<int64_t>(rows.size());
        ASSERT_EQ(expected_exists.size(), static_cast<size_t>(n));
        auto schema = std::make_shared<Schema>();
        const auto fid = schema->AddDebugField("json", DataType::JSON);
        auto stats = BuildAndLoadJsonKeyStats(
            rows, fid, TestLocalPath, id, id, id, fid.get(), id, 1);
        arrow::BinaryBuilder builder;
        for (const auto& row : rows) {
            ASSERT_TRUE(builder.Append(row).ok());
        }
        std::shared_ptr<arrow::Array> values;
        ASSERT_TRUE(builder.Finish(&values).ok());
        std::vector<std::unique_ptr<Chunk>> chunks;
        chunks.push_back(create_chunk((*schema)[fid], {values}, false));
        auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
            std::make_unique<TestChunkTranslator>(
                std::vector<int64_t>{n}, slot_name, std::move(chunks)),
            nullptr);
        Segment segment(schema,
                        empty_index_meta,
                        segcore::SegcoreConfig::default_config(),
                        id);
        segment.raw =
            std::make_shared<RecordingColumn>(std::move(slot), (*schema)[fid]);
        segment.SetJsonStatsForTesting(fid,
                                       MakeTestJsonStatsSlot(std::move(stats)));
        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fid, DataType::JSON, {path}));
        exec::PhyExistsFilterExpr probe({},
                                        exists,
                                        "exists-batches",
                                        nullptr,
                                        &segment,
                                        n,
                                        kRawBatchSize,
                                        0);
        probe.SetResultCacheAllowed(false);
        ASSERT_TRUE(probe.CanExecuteAllAtOnce());
        ASSERT_EQ(probe.GetExecPath(), exec::ExprExecPath::JsonStats);
        probe.SetExecuteAllAtOnce();
        exec::QueryContext query(DEAFULT_QUERY_ID, &segment, n, MAX_TIMESTAMP);
        exec::ExecContext context(&query);
        exec::EvalCtx eval(&context);
        VectorPtr result;
        probe.Eval(eval, result);
        const auto column = milvus::test::GetColumnVectorForTest(result);
        ASSERT_NE(column, nullptr);
        ASSERT_EQ(column->size(), n);
        TargetBitmapView actual(column->GetRawData(), n);
        EXPECT_TRUE(TargetBitmapView(column->GetValidRawData(), n).all());
        for (int64_t i = 0; i < n; ++i) {
            EXPECT_EQ(actual[i], expected_exists[i]) << "row " << i;
        }
        EXPECT_EQ(segment.raw->sizes, expected_take_sizes);
        EXPECT_EQ(segment.raw->scans, expected_scans);
        EXPECT_EQ(segment.raw->scan_starts, expected_scan_starts);
        EXPECT_EQ(segment.raw->scan_sizes, expected_scan_sizes);
        EXPECT_EQ(segment.raw->scan_requested_lengths, expected_scan_sizes);
    };

    // 1) Sparse unresolved (17 / 68 == 25%): execute_all_at_once_ widens result
    //    batching to 68, but sparse Take remains bounded by raw_batch_size_ = 7.
    {
        std::vector<std::string> rows;
        std::vector<bool> expected;
        rows.reserve(68);
        expected.reserve(68);
        for (int64_t i = 0; i < 68; ++i) {
            if (i < 51) {
                rows.push_back(R"({"target":1})");
                expected.push_back(true);
            } else if (i < 66) {
                rows.push_back(R"({"other":1})");
                expected.push_back(false);
            } else {
                rows.push_back(R"({"target":null})");
                expected.push_back(true);
            }
        }
        run_case(55631,
                 "exists_raw_batches_sparse",
                 rows,
                 "target",
                 expected,
                 std::vector<int64_t>{7, 7, 3},
                 /*expected_scans=*/0,
                 /*expected_scan_starts=*/{},
                 /*expected_scan_sizes=*/{});
    }

    // 2) Completely unresolved (17 / 17 == 100%): routes to direct sequential
    //    Scan (0 Take calls) with Scan batches bounded by raw_batch_size_ = 7.
    {
        const std::vector<std::string> rows(17, R"({"other":1})");
        const std::vector<bool> expected(17, false);
        run_case(55632,
                 "exists_raw_batches_all_unresolved",
                 rows,
                 "missing",
                 expected,
                 /*expected_take_sizes=*/{},
                 /*expected_scans=*/1,
                 /*expected_scan_starts=*/std::vector<int64_t>{0},
                 /*expected_scan_sizes=*/std::vector<int64_t>{7, 7, 3});
    }

    // 3) Dense unresolved (17 / 25 > 25%): routes to masked sequential Scan
    //    starting at first unresolved row (8), bounded by raw_batch_size_ = 7.
    {
        std::vector<std::string> rows;
        std::vector<bool> expected;
        rows.reserve(25);
        expected.reserve(25);
        for (int64_t i = 0; i < 25; ++i) {
            if (i < 8) {
                rows.push_back(R"({"target":1})");
                expected.push_back(true);
            } else if (i < 23) {
                rows.push_back(R"({"other":1})");
                expected.push_back(false);
            } else {
                rows.push_back(R"({"target":null})");
                expected.push_back(true);
            }
        }
        run_case(55633,
                 "exists_raw_batches_dense",
                 rows,
                 "target",
                 expected,
                 /*expected_take_sizes=*/{},
                 /*expected_scans=*/1,
                 /*expected_scan_starts=*/std::vector<int64_t>{8},
                 /*expected_scan_sizes=*/std::vector<int64_t>{7, 7, 3});
    }
}

TEST(JsonStatsExistsTest, LegacyPathIndexFallsBackToOriginalColumn) {
    DisableExprCache disable_cache;
    milvus::test::ExprBatchSizeGuard batch_size(3);
    auto& config = segcore::SegcoreConfig::default_config();
    const auto lazy = config.get_lazy_index_slot_enabled();
    auto restore =
        folly::makeGuard([&] { config.set_lazy_index_slot_enabled(lazy); });
    config.set_lazy_index_slot_enabled(true);

    const std::vector<std::string> rows = {R"({"a":"ignored"})",
                                           "null",
                                           "{}",
                                           R"({"a":null})",
                                           R"({"a":[]})",
                                           R"({"a":{}})",
                                           R"({"a":[null,{"b":[]}]})",
                                           R"({"a":42})",
                                           R"({"a":""})",
                                           R"({"a":"value"})"};
    const std::vector<uint8_t> validity{0xfe, 0x03};
    const auto data =
        milvus::test::expr_index::JsonField(rows, true, validity.data());
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto field = schema->AddDebugField("doc", DataType::JSON, true);
    constexpr int64_t id = 55304;
    auto stats = BuildJsonStatsIndex(
        rows, field, TestRemotePath, id, id, id, field.get(), id, 1, &validity);

    auto segment = LoadLegacyJsonPathIndex(schema, data, stats.ctx);
    ASSERT_TRUE(segment->HasFieldData(field));
    ASSERT_TRUE(segment->HasJsonIndex(field));
    const auto registrations = segment->IndexRegistrations(field);
    ASSERT_EQ(registrations.size(), 1);
    ASSERT_EQ(registrations.front().json_path, "/a");
    const expr::ColumnInfo path(field, DataType::JSON, {"a"}, true);
    const auto exists = std::make_shared<expr::ExistsExpr>(path);
    const auto is_json_null = std::make_shared<expr::NullExpr>(
        path, proto::plan::NullExpr_NullOp_IsJsonNull);
    const auto check = [&](const expr::TypedExprPtr& predicate,
                           exec::ExprExecPath expected_path,
                           auto expected) {
        SCOPED_TRACE(predicate->ToString());
        exec::QueryContext query(
            DEAFULT_QUERY_ID, segment.get(), rows.size(), MAX_TIMESTAMP);
        query.set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext context(&query);
        auto compiled =
            exec::CompileExpressions({predicate}, &context, {}, false);
        auto physical = std::dynamic_pointer_cast<exec::PhyExistsFilterExpr>(
            compiled.at(0));
        ASSERT_NE(physical, nullptr);
        ASSERT_EQ(physical->GetExecPath(), expected_path);
        exec::EvalCtx eval(&context);
        for (size_t seen = 0; seen < rows.size();) {
            VectorPtr result;
            physical->Eval(eval, result);
            const auto column = milvus::test::GetColumnVectorForTest(result);
            ASSERT_NE(column, nullptr);
            ASSERT_GT(column->size(), 0);
            ASSERT_LE(seen + column->size(), rows.size());
            TargetBitmapView actual(column->GetRawData(), column->size());
            TargetBitmapView valid(column->GetValidRawData(), column->size());
            for (size_t i = 0; i < column->size(); ++i) {
                EXPECT_TRUE(valid[i]) << seen + i;
                EXPECT_EQ(bool(actual[i]), expected(seen + i)) << seen + i;
            }
            seen += column->size();
        }
    };
    const auto present = [](size_t row) { return row >= 3; };
    const auto null_value = [](size_t row) { return row == 3; };
    check(exists, exec::ExprExecPath::RawData, present);
    check(is_json_null, exec::ExprExecPath::RawData, null_value);

    OpContext ctx;
    auto reader = segment->CreateIndexReader(&ctx, registrations.front().key);
    const auto* json = dynamic_cast<const IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    ASSERT_TRUE(reader->Caps().json_paths);
    ASSERT_FALSE(json->SupportsPathPredicates("/a"));
    // Legacy presence includes the failed VARCHAR cast, but misses JSON
    // nulls and recursively empty containers.
    const auto legacy = json->Exists("/a");
    auto typed = json->Resolve("/a", JsonCastType::FromString("VARCHAR"));
    const auto* nulls = dynamic_cast<const INullReader*>(typed.get());
    ASSERT_NE(nulls, nullptr);
    const auto comparable = nulls->IsNotNull();
    ASSERT_EQ(legacy.size(), rows.size());
    ASSERT_EQ(comparable.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(bool(legacy[i]), i >= 7) << i;
        EXPECT_EQ(bool(comparable[i]), i >= 8) << i;
    }

    auto counted = MakeCountedJsonStatsSlot(stats, field);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(field, counted.slot);
    check(is_json_null, exec::ExprExecPath::RawData, null_value);
    EXPECT_EQ(counted.translator->LoadCount(), 0);
    check(exists, exec::ExprExecPath::JsonStats, present);
    EXPECT_EQ(counted.translator->LoadCount(), 1);
}

// #55290: JSON path IS NOT NULL compiles to EXISTS, and IS NULL to NOT
// EXISTS. Compare both plans with stats off/on/off after building and loading
// actual stats files, including a layout that keeps all values in shared BSON.
TEST(JsonStatsExistsTest, EmptyContainersMatchRawAfterReload) {
    // Force every comparison through the selected execution path.
    DisableExprCache disable_cache;
    struct Row {
        const char* json;
        bool leaf_exists;
        bool parent_exists;
        bool valid = true;
    };
    const std::vector<Row> rows = {
        {R"({"parent":{"a":[]}})", true, true},
        {R"({"parent":{"a":[null]}})", true, true},
        {R"({"parent":{"a":[null,null]}})", true, true},
        {R"({"parent":{"a":[[]]}})", true, true},
        {R"({"parent":{"a":[{}, {"x":null}]}})", true, true},
        {R"({"parent":{"a":[null,[],{}]}})", true, true},
        {R"({"parent":{"a":[{"x":[null,{}]}]}})", true, true},
        {R"({"parent":{"a":[0]}})", true, true},
        {R"({"parent":{"a":[false]}})", true, true},
        {R"({"parent":{"a":[""]}})", true, true},
        {R"({"parent":{"a":[null,[],{"x":1}]}})", true, true},
        {R"({"parent":{"a":null}})", true, true},
        {R"({"parent":{"a":{}}})", true, true},
        {R"({"parent":{}})", false, true},
        {R"({"parent":null})", false, true},
        {R"({"parent2":{"a":[1]}})", false, false},
        {R"({"parent":{"a":0}})", true, true},
        {R"({"parent":{"a":false}})", true, true},
        {R"({"parent":{"a":"value"}})", true, true},
        // Shared empty siblings must not erase a shredded nonempty child.
        {R"({"parent":{"a":[1],"empty":null}})", true, true},
        {R"({"parent":{"a":[1],"empty":{}}})", true, true},
        {R"({"parent":{"a":[],"other":1}})", true, true},
        {R"({"parent":{"a":[1]}})", false, false, false},
    };
    std::vector<std::string> json_strings;
    std::vector<uint8_t> valid_data((rows.size() + 7) / 8, 0);
    for (size_t i = 0; i < rows.size(); ++i) {
        json_strings.emplace_back(rows[i].json);
        if (rows[i].valid) {
            valid_data[i / 8] |= uint8_t(1 << (i % 8));
        }
    }

    for (const int64_t max_columns : {0, 1024}) {
        SCOPED_TRACE(fmt::format("max_shredding_columns={}", max_columns));
        auto schema = std::make_shared<Schema>();
        auto fid = schema->AddDebugField("json", DataType::JSON, true);
        auto segment = segcore::CreateSealedSegment(schema);
        auto built = BuildJsonStatsIndex(json_strings,
                                         fid,
                                         TestLocalPath,
                                         55290,
                                         55290,
                                         55290 + max_columns,
                                         fid.get(),
                                         55290 + max_columns,
                                         1,
                                         &valid_data,
                                         max_columns);
        auto stats = LoadBuiltJsonStatsIndex(built);
        ASSERT_EQ(
            stats->GetShreddingField("/parent/a", JSONType::ARRAY).empty(),
            max_columns == 0);
        auto* sealed =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        sealed->SetJsonStatsForTesting(fid,
                                       MakeTestJsonStatsSlot(std::move(stats)));
        auto field = std::make_shared<FieldData<Json>>(DataType::JSON, true);
        field->FillFieldData(MakeNullableJsonArray(json_strings, valid_data));
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
            55290, 55290, 55290 + max_columns, fid.get(), {field}, cm));

        milvus::test::ExprBatchSizeGuard batch_size(7);
        for (const auto& path : {std::vector<std::string>{"parent", "a"},
                                 std::vector<std::string>{"parent"}}) {
            SCOPED_TRACE(Json::pointer(path));
            auto exists = std::make_shared<expr::ExistsExpr>(
                expr::ColumnInfo(fid, DataType::JSON, path));
            for (bool use_stats : {false, true, false}) {
                SCOPED_TRACE(fmt::format("stats={}", use_stats));
                query::PlanOptions options;
                options.expr_use_json_stats = use_stats;
                for (bool negate : {false, true}) {
                    SCOPED_TRACE(fmt::format("negate={}", negate));
                    expr::TypedExprPtr logical = exists;
                    if (negate) {
                        logical = std::make_shared<expr::LogicalUnaryExpr>(
                            expr::LogicalUnaryExpr::OpType::LogicalNot, exists);
                    }
                    exec::QueryContext query_context(DEAFULT_QUERY_ID,
                                                     segment.get(),
                                                     rows.size(),
                                                     MAX_TIMESTAMP,
                                                     0,
                                                     0,
                                                     options);
                    query_context.set_read_snapshot(
                        segment->CaptureReadSnapshot());
                    exec::ExecContext exec_context(&query_context);
                    auto compiled = exec::CompileExpressions(
                        {logical}, &exec_context, {}, false);
                    if (!negate) {
                        auto physical = std::dynamic_pointer_cast<
                            exec::PhyExistsFilterExpr>(compiled[0]);
                        ASSERT_NE(physical, nullptr);
                        physical->EnsureExecPathDetermined();
                        ASSERT_EQ(physical->GetExecPath(),
                                  use_stats ? exec::ExprExecPath::JsonStats
                                            : exec::ExprExecPath::RawData);
                    }
                    exec::EvalCtx eval_context(&exec_context);
                    size_t seen = 0;
                    while (seen < rows.size()) {
                        VectorPtr result;
                        compiled[0]->Eval(eval_context, result);
                        ASSERT_NE(result, nullptr);
                        auto column =
                            milvus::test::GetColumnVectorForTest(result);
                        ASSERT_NE(column, nullptr);
                        ASSERT_GT(column->size(), 0);
                        ASSERT_LE(seen + column->size(), rows.size());
                        TargetBitmapView actual(column->GetRawData(),
                                                column->size());
                        TargetBitmapView valid(column->GetValidRawData(),
                                               column->size());
                        for (size_t i = 0; i < column->size(); ++i) {
                            const auto& row = rows[seen + i];
                            bool expected = path.size() == 2
                                                ? row.leaf_exists
                                                : row.parent_exists;
                            EXPECT_EQ(bool(actual[i]), negate != expected)
                                << "row " << seen + i << ": " << row.json;
                            EXPECT_TRUE(valid[i]);
                        }
                        seen += column->size();
                    }
                }
            }
        }
    }
}

TEST(JsonStatsEmptyStringTest, LegacyFiltersKeepStatsWithoutFalsePositives) {
    const std::vector<std::string> pattern = {R"({"k":"","n":1})",
                                              R"({"k":"x","n":2})",
                                              R"({"k":"","n":3})",
                                              R"({"k":null,"n":4})",
                                              R"({"n":5})",
                                              R"({"k":7,"n":6})",
                                              R"({"k":"y","n":7})",
                                              R"({"k":"","n":8})",
                                              R"({"k":"z","n":9})",
                                              R"({"k":"w","n":10})"};
    // More than one legacy raw-recheck batch, with a partial final batch.
    constexpr size_t row_count = 2 * DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE + 10;
    std::vector<std::string> raw;
    std::vector<uint8_t> valid((row_count + 7) / 8, 0);
    for (size_t i = 0; i < row_count; ++i) {
        raw.push_back(pattern[i % pattern.size()]);
        if (i % pattern.size() != 7) {
            valid[i / 8] |= 1 << (i % 8);
        }
    }
    auto schema = std::make_shared<Schema>();
    auto fid = schema->AddDebugField("json", DataType::JSON, true);
    auto make_segment = [&] {
        auto segment = segcore::CreateSealedSegment(schema);
        auto field = std::make_shared<FieldData<Json>>(DataType::JSON, true);
        field->FillFieldData(MakeNullableJsonArray(raw, valid));
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        segment->LoadFieldData(
            PrepareSingleFieldInsertBinlog(0, 0, 0, fid.get(), {field}, cm));
        return segment;
    };
    auto raw_segment = make_segment();
    for (bool legacy : {false, true}) {
        SCOPED_TRACE(legacy ? "legacy stats" : "new stats");
        auto input = raw;
        if (legacy) {
            // Reproduce the old physical representation: empty strings became
            // null in /k_STRING, while the original JSON remains unchanged.
            for (size_t i = 0; i < input.size(); ++i) {
                if (i % pattern.size() == 0) {
                    input[i] = R"({"k":null,"n":1})";
                } else if (i % pattern.size() == 2) {
                    input[i] = R"({"k":null,"n":3})";
                }
            }
        }
        auto built = BuildJsonStatsIndex(input,
                                         fid,
                                         TestLocalPath,
                                         1600 + legacy,
                                         2600 + legacy,
                                         3600 + legacy,
                                         fid.get(),
                                         5600 + legacy,
                                         1,
                                         &valid);
        if (legacy) {
            const auto path =
                built.stats_base_path + "/" + JSON_STATS_META_FILE_NAME;
            auto cm = built.ctx.chunkManagerPtr;
            std::string content(cm->Size(path), '\0');
            cm->Read(path, content.data(), content.size());
            auto meta = nlohmann::json::parse(content);
            meta.erase(META_KEY_PRESERVES_EMPTY_STRINGS);
            content = meta.dump();
            cm->Write(path, content.data(), content.size());
        }
        auto stats = LoadBuiltJsonStatsIndex(built);
        ASSERT_FALSE(stats->GetShreddingField("/k", JSONType::STRING).empty());
        EXPECT_EQ(stats->CanUseForPath("/k", false), !legacy);
        EXPECT_TRUE(stats->CanUseForPath("/n", false));
        EXPECT_TRUE(stats->CanUseForPath("/key", false));
        EXPECT_TRUE(stats->CanUseForPath("", false));
        EXPECT_EQ(stats->CanUseForPath("", true), !legacy);
        auto segment = make_segment();
        auto* sealed =
            dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        sealed->SetJsonStatsForTesting(fid,
                                       MakeTestJsonStatsSlot(std::move(stats)));

        auto check = [&](const expr::TypedExprPtr& filter) {
            milvus::test::ExprBatchSizeGuard batch_size_guard(37);
            auto expected_batches = milvus::test::EvalExprInBatches(
                filter, raw_segment.get(), raw.size());
            auto actual_batches = milvus::test::EvalExprInBatches(
                filter, segment.get(), raw.size());
            EXPECT_EQ(actual_batches.batch_sizes, expected_batches.batch_sizes);
            auto expected = expected_batches.result;
            auto actual = actual_batches.result;
            ASSERT_EQ(actual->size(), expected->size());
            ASSERT_EQ(actual->size(), raw.size());
            TargetBitmapView ev(expected->GetValidRawData(), expected->size());
            TargetBitmapView av(actual->GetValidRawData(), actual->size());
            TargetBitmapView er(expected->GetRawData(), expected->size());
            TargetBitmapView ar(actual->GetRawData(), actual->size());
            for (size_t i = 0; i < raw.size(); ++i) {
                if (legacy) {
                    // Missing matches are accepted for legacy artifacts, but
                    // no expression may select a row rejected by raw JSON.
                    EXPECT_FALSE(ar[i] && av[i] && !(er[i] && ev[i])) << i;
                } else {
                    EXPECT_EQ(av[i], ev[i]) << "validity, row " << i;
                    if (ev[i]) {
                        EXPECT_EQ(ar[i], er[i]) << "result, row " << i;
                    }
                }
            }
        };
        auto column = expr::ColumnInfo(fid, DataType::JSON, {"k"});
        check(std::make_shared<expr::ExistsExpr>(column));
        proto::plan::GenericValue empty;
        empty.set_string_val("");
        auto probe = std::make_shared<expr::UnaryRangeFilterExpr>(
            column,
            proto::plan::OpType::Equal,
            empty,
            std::vector<proto::plan::GenericValue>());
        exec::PhyUnaryRangeFilterExpr physical({},
                                               probe,
                                               "empty-string-path",
                                               nullptr,
                                               segment.get(),
                                               raw.size(),
                                               raw.size(),
                                               0);
        EXPECT_EQ(physical.GetExecPath(), exec::ExprExecPath::JsonStats);
        proto::plan::GenericValue other;
        other.set_string_val("y");
        for (const auto* text : {"", "x"}) {
            proto::plan::GenericValue value;
            value.set_string_val(text);
            for (auto op : {proto::plan::OpType::Equal,
                            proto::plan::OpType::NotEqual,
                            proto::plan::OpType::LessThan,
                            proto::plan::OpType::GreaterEqual}) {
                SCOPED_TRACE(::testing::Message()
                             << "value=" << text << " op=" << op);
                auto unary = std::make_shared<expr::UnaryRangeFilterExpr>(
                    column,
                    op,
                    value,
                    std::vector<proto::plan::GenericValue>());
                exec::PhyUnaryRangeFilterExpr physical({},
                                                       unary,
                                                       "legacy-string-path",
                                                       nullptr,
                                                       segment.get(),
                                                       raw.size(),
                                                       raw.size(),
                                                       0);
                EXPECT_EQ(physical.GetExecPath(),
                          exec::ExprExecPath::JsonStats);
                check(unary);
                check(std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, unary));
            }
            auto term = std::make_shared<expr::TermFilterExpr>(
                column,
                std::vector<proto::plan::GenericValue>{value, other},
                false);
            exec::PhyTermFilterExpr term_physical({},
                                                  term,
                                                  "legacy-term-path",
                                                  nullptr,
                                                  segment.get(),
                                                  raw.size(),
                                                  MAX_TIMESTAMP,
                                                  raw.size(),
                                                  0);
            EXPECT_EQ(term_physical.GetExecPath(),
                      exec::ExprExecPath::JsonStats);
            check(term);
            check(std::make_shared<expr::LogicalUnaryExpr>(
                expr::LogicalUnaryExpr::OpType::LogicalNot, term));
            // Compound negation must not turn an EXISTS false negative into
            // a selected row, even though scalar validity remains UNKNOWN.
            for (auto op : {expr::LogicalBinaryExpr::OpType::And,
                            expr::LogicalBinaryExpr::OpType::Or}) {
                auto combined = std::make_shared<expr::LogicalBinaryExpr>(
                    op, term, std::make_shared<expr::ExistsExpr>(column));
                check(std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, combined));
            }
            auto mixed_term = std::make_shared<expr::TermFilterExpr>(
                column,
                std::vector<proto::plan::GenericValue>{value, empty},
                false);
            exec::PhyTermFilterExpr mixed_physical({},
                                                   mixed_term,
                                                   "legacy-mixed-term-path",
                                                   nullptr,
                                                   segment.get(),
                                                   raw.size(),
                                                   MAX_TIMESTAMP,
                                                   raw.size(),
                                                   0);
            EXPECT_EQ(mixed_physical.GetExecPath(),
                      exec::ExprExecPath::JsonStats);
            check(mixed_term);
            check(std::make_shared<expr::BinaryRangeFilterExpr>(
                column, value, value, true, true));
        }
    }
}

namespace {

// Count the offsets handed to the production raw-column Take implementation.
// A full raw scan is recorded separately so a routing regression cannot pass
// merely because it avoided Take.
class JsonStatsRawReadColumn : public ChunkedVariableColumn<Json> {
 public:
    JsonStatsRawReadColumn(std::shared_ptr<cachinglayer::CacheSlot<Chunk>> slot,
                           const FieldMeta& meta,
                           std::shared_ptr<ColumnInterface> source)
        : ChunkedVariableColumn<Json>(std::move(slot), meta),
          source_(std::move(source)) {
    }

    TakeResultPtr
    Take(OpContext* ctx, TakeOptions options) const override {
        batch_sizes.push_back(options.offsets.size);
        for (int64_t i = 0; i < options.offsets.size; ++i) {
            rows.push_back(options.offsets[i]);
        }
        if (cancel_on_take != nullptr) {
            // Keep the storage read uncancelled so the test exercises the
            // recheck loop's own cancellation check between raw batches.
            auto result = source_->Take(nullptr, options);
            cancel_on_take->requestCancellation();
            return result;
        }
        return source_->Take(ctx, options);
    }

    ScanResult
    Scan(OpContext* ctx, const ScanOptions& options) const override {
        ++scans;
        class CountingScanCursor : public ScanCursor {
         public:
            CountingScanCursor(
                ScanResult inner,
                std::vector<int64_t>& batches,
                folly::CancellationSource* cancel_after_first_batch)
                : inner_(std::move(inner)),
                  batches_(batches),
                  cancel_after_first_batch_(cancel_after_first_batch) {
            }

            int64_t
            Position() const override {
                return inner_->Position();
            }

            void
            Seek(int64_t position) override {
                inner_->Seek(position);
            }

            bool
            Next(int64_t length,
                 ScanReadMode read_mode,
                 ScanBatch* out) override {
                const bool ok = inner_->Next(length, read_mode, out);
                if (ok) {
                    batches_.push_back(out->size);
                    if (cancel_after_first_batch_ != nullptr) {
                        cancel_after_first_batch_->requestCancellation();
                    }
                }
                return ok;
            }

         private:
            ScanResult inner_;
            std::vector<int64_t>& batches_;
            folly::CancellationSource* cancel_after_first_batch_;
        };
        auto inner = source_->Scan(
            cancel_on_scan_batch != nullptr ? nullptr : ctx, options);
        if (!inner) {
            return inner;
        }
        return std::make_unique<CountingScanCursor>(
            std::move(inner), scan_batch_sizes, cancel_on_scan_batch);
    }

    mutable std::vector<int64_t> rows;
    mutable std::vector<int64_t> batch_sizes;
    mutable std::vector<int64_t> scan_batch_sizes;
    mutable int64_t scans = 0;
    folly::CancellationSource* cancel_on_take = nullptr;
    folly::CancellationSource* cancel_on_scan_batch = nullptr;

 private:
    std::shared_ptr<ColumnInterface> source_;
};

// Preserve the real sealed read snapshot, substituting only its raw column's
// read counter. In particular, query compilation and cache generation remain
// the same as an ordinary sealed query.
class JsonStatsReadSnapshot : public segcore::SegmentReadSnapshot {
 public:
    JsonStatsReadSnapshot(
        std::shared_ptr<const segcore::SegmentReadSnapshot> source,
        FieldId field,
        std::shared_ptr<JsonStatsRawReadColumn> column)
        : source_(std::move(source)),
          field_(field),
          column_(std::move(column)) {
    }
    bool
    HasPkIndex() const override {
        return source_->HasPkIndex();
    }

    bool
    IsPrimaryField(FieldId field_id) const override {
        return source_->IsPrimaryField(field_id);
    }

    bool
    HasIndex(FieldId field_id) const override {
        return source_->HasIndex(field_id);
    }

    std::vector<segcore::IndexRegistration>
    IndexRegistrations(FieldId field_id) const override {
        return source_->IndexRegistrations(field_id);
    }

    std::vector<std::pair<segcore::IndexRegistration,
                          std::optional<segcore::StaticIndexCapability>>>
    PeekIndexCapabilities(FieldId field_id) const override {
        return source_->PeekIndexCapabilities(field_id);
    }

    const FieldMeta&
    GetFieldMeta(FieldId field_id) const override {
        return source_->GetFieldMeta(field_id);
    }

    bool
    HasFieldData(FieldId field_id) const override {
        return source_->HasFieldData(field_id);
    }

    segcore::FieldIndexCapability
    ResolveIndexCapability(
        OpContext* op_ctx,
        FieldId field_id,
        segcore::CapabilityResolveOption option = {}) const override {
        return source_->ResolveIndexCapability(op_ctx, field_id, option);
    }

    index::IIndexReaderBasePtr
    CreateIndexReader(OpContext* op_ctx,
                      const segcore::IndexKey& key) const override {
        return source_->CreateIndexReader(op_ctx, key);
    }
    exec::ExprCacheGenerationPtr
    GetExprCacheGeneration() const override {
        return source_->GetExprCacheGeneration();
    }
    int64_t
    get_row_count() const override {
        return source_->get_row_count();
    }
    std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
    GetDataScanResources(FieldId f) const override {
        auto resources = source_->GetDataScanResources(f);
        if (f == field_) {
            resources.first = column_;
        }
        return resources;
    }
    std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsets(FieldId f) const override {
        return source_->GetStructElementOffsets(f);
    }

 private:
    std::shared_ptr<const segcore::SegmentReadSnapshot> source_;
    FieldId field_;
    std::shared_ptr<JsonStatsRawReadColumn> column_;
};

struct JsonStatsReadFixture {
    FieldId fid;
    segcore::SegmentSealedUPtr segment;
    segcore::SegmentSealedUPtr raw_segment;
    std::shared_ptr<JsonStatsRawReadColumn> column;
    std::shared_ptr<const segcore::SegmentReadSnapshot> snapshot;
};

JsonStatsReadFixture
MakeJsonStatsReadFixture(const std::vector<std::string>& raw,
                         const std::vector<std::string>& stats_input,
                         const std::vector<uint8_t>& valid,
                         bool legacy) {
    static std::atomic<int64_t> next_id{5597800};
    const auto id = next_id++;
    auto schema = std::make_shared<Schema>();
    auto fid = schema->AddDebugField("json", DataType::JSON, true);
    auto values = MakeNullableJsonArray(raw, valid);
    auto make_segment = [&] {
        auto segment = segcore::CreateSealedSegment(schema);
        auto field = std::make_shared<FieldData<Json>>(DataType::JSON, true);
        field->FillFieldData(values);
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        segment->LoadFieldData(
            PrepareSingleFieldInsertBinlog(id, id, id, fid.get(), {field}, cm));
        return segment;
    };
    auto raw_segment = make_segment();
    auto segment = make_segment();
    auto built = BuildJsonStatsIndex(
        stats_input, fid, TestLocalPath, id, id, id, fid.get(), id, 1, &valid);
    if (legacy) {
        const auto path =
            built.stats_base_path + "/" + JSON_STATS_META_FILE_NAME;
        auto cm = built.ctx.chunkManagerPtr;
        std::string content(cm->Size(path), '\0');
        cm->Read(path, content.data(), content.size());
        auto meta = nlohmann::json::parse(content);
        meta.erase(META_KEY_PRESERVES_EMPTY_STRINGS);
        content = meta.dump();
        cm->Write(path, content.data(), content.size());
    }
    auto* sealed =
        static_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    sealed->SetJsonStatsForTesting(
        fid, MakeTestJsonStatsSlot(LoadBuiltJsonStatsIndex(built)));
    auto snapshot = segment->CaptureReadSnapshot();
    // The base class only needs row metadata; Take/Scan delegate to the loaded
    // column retained by the real snapshot.
    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(create_chunk((*schema)[fid], {values}, false));
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::make_unique<TestChunkTranslator>(
            std::vector<int64_t>{static_cast<int64_t>(raw.size())},
            fmt::format("legacy_exists_raw_{}", id),
            std::move(chunks)),
        nullptr);
    auto column = std::make_shared<JsonStatsRawReadColumn>(
        std::move(slot),
        (*schema)[fid],
        snapshot->GetDataScanResources(fid).first);
    auto counted =
        std::make_shared<JsonStatsReadSnapshot>(snapshot, fid, column);
    return {fid,
            std::move(segment),
            std::move(raw_segment),
            std::move(column),
            std::move(counted)};
}

void
CheckJsonStatsReads(JsonStatsReadFixture& fixture,
                    const expr::TypedExprPtr& filter,
                    const std::vector<int64_t>& expected_reads,
                    bool null_rejecting = false,
                    bool allow_false_negatives = false,
                    int64_t read_passes = 1) {
    const auto rows = fixture.snapshot->get_row_count();
    constexpr int64_t kTestBatchSize = 37;
    milvus::test::ExprBatchSizeGuard batch_size(kTestBatchSize);
    auto expected =
        milvus::test::EvalExprInBatches(filter, fixture.raw_segment.get(), rows)
            .result;
    fixture.column->rows.clear();
    fixture.column->batch_sizes.clear();
    fixture.column->scan_batch_sizes.clear();
    fixture.column->scans = 0;
    exec::QueryContext query(
        DEAFULT_QUERY_ID, fixture.segment.get(), rows, MAX_TIMESTAMP);
    query.set_read_snapshot(fixture.snapshot);
    exec::ExecContext exec_context(&query);
    auto compiled =
        exec::CompileExpressions({filter}, &exec_context, {}, false);
    if (null_rejecting) {
        compiled[0]->MarkNullRejecting();
    }
    exec::EvalCtx eval_context(&exec_context);
    TargetBitmapView expected_res(expected->GetRawData(), rows);
    TargetBitmapView expected_valid(expected->GetValidRawData(), rows);
    int64_t seen = 0;
    while (seen < rows) {
        VectorPtr result;
        compiled[0]->Eval(eval_context, result);
        ASSERT_NE(result, nullptr);
        auto column = milvus::test::GetColumnVectorForTest(result);
        ASSERT_NE(column, nullptr);
        ASSERT_GT(column->size(), 0);
        ASSERT_LE(seen + column->size(), rows);
        TargetBitmapView actual(column->GetRawData(), column->size());
        TargetBitmapView valid(column->GetValidRawData(), column->size());
        for (int64_t i = 0; i < column->size(); ++i) {
            if (allow_false_negatives) {
                EXPECT_FALSE(
                    actual[i] && valid[i] &&
                    !(expected_res[seen + i] && expected_valid[seen + i]))
                    << seen + i;
            } else if (null_rejecting) {
                EXPECT_EQ(actual[i] && valid[i],
                          expected_res[seen + i] && expected_valid[seen + i])
                    << seen + i;
            } else {
                EXPECT_EQ(valid[i], expected_valid[seen + i]) << seen + i;
                if (expected_valid[seen + i]) {
                    EXPECT_EQ(actual[i], expected_res[seen + i]) << seen + i;
                }
            }
        }
        seen += column->size();
    }
    const bool expect_scan =
        expected_reads.size() > static_cast<size_t>(rows) / 4;
    if (expect_scan) {
        EXPECT_EQ(fixture.column->scans, read_passes);
        EXPECT_TRUE(fixture.column->rows.empty());
        EXPECT_TRUE(fixture.column->batch_sizes.empty());
    } else {
        EXPECT_EQ(fixture.column->scans, 0);
        std::vector<int64_t> expected_all_reads;
        std::vector<int64_t> expected_batches;
        for (int64_t pass = 0; pass < read_passes; ++pass) {
            expected_all_reads.insert(expected_all_reads.end(),
                                      expected_reads.begin(),
                                      expected_reads.end());
            for (int64_t remaining = expected_reads.size(); remaining > 0;) {
                const auto size = std::min(remaining, kTestBatchSize);
                expected_batches.push_back(size);
                remaining -= size;
            }
        }
        EXPECT_EQ(fixture.column->rows, expected_all_reads);
        EXPECT_EQ(fixture.column->batch_sizes, expected_batches);
    }
}

}  // namespace

TEST(JsonStatsEmptyStringTest, LegacyScalarFiltersDoNotRecheckRaw) {
    DisableExprCache disable_cache;
    const std::vector<std::string> pattern{R"({"a":"foo"})",
                                           R"({"a":"bar"})",
                                           R"({"a":"foo"})",
                                           R"({"a":"baz"})",
                                           R"({"a":""})",
                                           R"({})",
                                           R"({"a":null})",
                                           R"({"a":7})",
                                           R"({"a":"foo"})",
                                           R"({"a":""})"};
    constexpr int64_t n = 2 * DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE + 11;
    std::vector<std::string> raw, legacy;
    std::vector<uint8_t> valid((n + 7) / 8, 0);
    std::vector<int64_t> new_exists_unresolved, legacy_exists_unresolved;
    for (int64_t row = 0; row < n; ++row) {
        const auto kind = row % pattern.size();
        raw.push_back(pattern[kind]);
        legacy.push_back(kind == 4 || kind == 9 ? R"({"a":null})"
                                                : pattern[kind]);
        if (kind != 8) {
            valid[row / 8] |= 1 << (row % 8);
        }
        if (kind == 5 || kind == 6 || kind == 8) {
            new_exists_unresolved.push_back(row);
            legacy_exists_unresolved.push_back(row);
        } else if (kind == 4 || kind == 9) {
            legacy_exists_unresolved.push_back(row);
        }
    }
    for (bool old : {false, true}) {
        auto fixture =
            MakeJsonStatsReadFixture(raw, old ? legacy : raw, valid, old);
        auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
        ASSERT_FALSE(stats->GetShreddingField("/a", JSONType::STRING).empty());
        const auto column =
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"});
        proto::plan::GenericValue foo, bar;
        foo.set_string_val("foo");
        bar.set_string_val("bar");
        std::vector<expr::TypedExprPtr> filters{
            std::make_shared<expr::UnaryRangeFilterExpr>(
                column,
                proto::plan::OpType::Equal,
                foo,
                std::vector<proto::plan::GenericValue>()),
            std::make_shared<expr::TermFilterExpr>(
                column,
                std::vector<proto::plan::GenericValue>{foo, bar},
                false)};
        proto::plan::GenericValue empty;
        empty.set_string_val("");
        for (auto op : {proto::plan::OpType::Equal,
                        proto::plan::OpType::NotEqual,
                        proto::plan::OpType::LessThan,
                        proto::plan::OpType::GreaterEqual,
                        proto::plan::OpType::PrefixMatch,
                        proto::plan::OpType::InnerMatch}) {
            filters.push_back(std::make_shared<expr::UnaryRangeFilterExpr>(
                column,
                op,
                op == proto::plan::OpType::Equal ? empty : foo,
                std::vector<proto::plan::GenericValue>{}));
        }
        filters.push_back(std::make_shared<expr::TermFilterExpr>(
            column, std::vector<proto::plan::GenericValue>{empty, foo}, false));
        filters.push_back(std::make_shared<expr::BinaryRangeFilterExpr>(
            column, empty, foo, true, true));
        for (const auto& filter : filters) {
            SCOPED_TRACE(::testing::Message() << "legacy=" << old << " filter="
                                              << filter->ToString());
            auto negated = std::make_shared<expr::LogicalUnaryExpr>(
                expr::LogicalUnaryExpr::OpType::LogicalNot, filter);
            for (bool null_rejecting : {false, true}) {
                CheckJsonStatsReads(fixture, filter, {}, null_rejecting, old);
                CheckJsonStatsReads(fixture, negated, {}, null_rejecting, old);
            }
        }
        auto exists = std::make_shared<expr::ExistsExpr>(column);
        CheckJsonStatsReads(
            fixture,
            exists,
            old ? legacy_exists_unresolved : new_exists_unresolved,
            true,
            false);
    }
}

TEST(JsonStatsEmptyStringTest, NegatedExistsTracksPolarity) {
    DisableExprCache disable_cache;
    std::vector<std::string> raw(17, R"({"a":"foo","n":1})");
    raw[12] = R"({"a":"","n":1})";
    raw[13] = R"({"a":"bar","n":1})";
    raw[14] = R"({"n":1})";
    raw[15] = R"({"a":null,"n":1})";
    auto legacy = raw;
    legacy[12] = R"({"a":null,"n":1})";
    auto negate = [](const expr::TypedExprPtr& input) {
        return std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, input);
    };
    for (bool old : {false, true}) {
        auto fixture = MakeJsonStatsReadFixture(
            raw, old ? legacy : raw, {0xff, 0xff, 0x00}, old);
        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
        auto negative = negate(exists);
        // EXISTS resolves unresolved rows (including explicit JSON null) in
        // both polarities; new stats resolve empty strings without raw reads.
        const auto unresolved = old ? std::vector<int64_t>{12, 14, 15, 16}
                                    : std::vector<int64_t>{14, 15, 16};
        CheckJsonStatsReads(fixture, exists, unresolved);
        CheckJsonStatsReads(fixture, negative, unresolved);

        // Boolean combinations preserve exact EXISTS results in both
        // polarities.
        for (auto op : {expr::LogicalBinaryExpr::OpType::And,
                        expr::LogicalBinaryExpr::OpType::Or}) {
            proto::plan::GenericValue value;
            value.set_int64_val(op == expr::LogicalBinaryExpr::OpType::And ? 1
                                                                           : 2);
            auto scalar = std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(fixture.fid, DataType::JSON, {"n"}),
                proto::plan::OpType::Equal,
                value,
                std::vector<proto::plan::GenericValue>{});
            auto combined =
                std::make_shared<expr::LogicalBinaryExpr>(op, exists, scalar);
            CheckJsonStatsReads(fixture, combined, unresolved);
            CheckJsonStatsReads(fixture, negate(combined), unresolved);
            CheckJsonStatsReads(fixture, negate(negate(combined)), unresolved);
            CheckJsonStatsReads(fixture, negate(negate(negative)), unresolved);

            auto mixed =
                std::make_shared<expr::LogicalBinaryExpr>(op, exists, negative);
            CheckJsonStatsReads(fixture, mixed, unresolved, false, false, 2);
        }
    }
}

TEST(JsonStatsEmptyStringTest, LegacyExistsStopsRecheckingAfterCancellation) {
    DisableExprCache disable_cache;
    constexpr int64_t batch = DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE;
    milvus::test::ExprBatchSizeGuard batch_size_guard(batch);
    // Keep enough nonempty strings to create a legacy shredded string column.
    // The unresolved suffix requires one full raw batch and a tail.
    constexpr int64_t rows = 5 * batch + 1;
    std::vector<std::string> raw(rows, R"({"a":"hit"})");
    auto legacy = raw;
    for (int64_t row = 4 * batch; row < rows; ++row) {
        raw[row] = R"({"a":""})";
        legacy[row] = R"({"a":null})";
    }
    auto fixture = MakeJsonStatsReadFixture(
        raw, legacy, std::vector<uint8_t>((rows + 7) / 8, 0xff), true);
    auto exists = std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
    auto negated = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, exists);
    folly::CancellationSource cancel;
    OpContext op_context;
    op_context.cancellation_token = cancel.getToken();
    fixture.column->cancel_on_take = &cancel;
    exec::QueryContext query(
        DEAFULT_QUERY_ID, fixture.segment.get(), rows, MAX_TIMESTAMP);
    query.set_op_context(&op_context);
    query.set_read_snapshot(fixture.snapshot);
    exec::ExecContext exec_context(&query);
    auto compiled =
        exec::CompileExpressions({negated}, &exec_context, {}, false);
    exec::EvalCtx eval_context(&exec_context);
    VectorPtr result;
    EXPECT_THROW(compiled[0]->Eval(eval_context, result),
                 folly::FutureCancellation);
    EXPECT_EQ(fixture.column->batch_sizes, std::vector<int64_t>{batch});
    EXPECT_EQ(fixture.column->rows.size(), batch);
    EXPECT_EQ(fixture.column->scans, 0);
}

TEST(JsonStatsEmptyStringTest, ScalarParentIgnoresLegacyStringDescendants) {
    DisableExprCache disable_cache;
    std::vector<std::string> raw(17, R"({"a":{"b":"child"}})");
    // The uncommon /a strings stay in lossless shared BSON; only /a/b is
    // shredded. Include an empty descendant and an empty shared parent string.
    raw[12] = R"({"a":{"b":""}})";
    raw[13] = R"({"a":"foo"})";
    raw[14] = R"({"a":"zoo"})";
    raw[15] = R"({"a":""})";
    raw[16] = R"({"a":null})";
    auto legacy = raw;
    legacy[12] = R"({"a":{"b":null}})";
    auto fixture =
        MakeJsonStatsReadFixture(raw, legacy, {0xff, 0xff, 0x01}, true);
    auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
    ASSERT_TRUE(stats->GetShreddingField("/a", JSONType::STRING).empty());
    ASSERT_FALSE(stats->GetShreddingField("/a/b", JSONType::STRING).empty());
    EXPECT_TRUE(stats->CanUseForPath("/a", false));
    EXPECT_FALSE(stats->CanUseForPath("/a", true));
    auto column = expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"});
    for (const auto* text : {"foo", ""}) {
        proto::plan::GenericValue value;
        value.set_string_val(text);
        for (auto op :
             {proto::plan::OpType::Equal, proto::plan::OpType::GreaterThan}) {
            auto filter = std::make_shared<expr::UnaryRangeFilterExpr>(
                column, op, value, std::vector<proto::plan::GenericValue>());
            exec::PhyUnaryRangeFilterExpr probe({},
                                                filter,
                                                "legacy-parent",
                                                nullptr,
                                                fixture.segment.get(),
                                                raw.size(),
                                                raw.size(),
                                                0);
            EXPECT_EQ(probe.GetExecPath(), exec::ExprExecPath::JsonStats);
            CheckJsonStatsReads(fixture, filter, {});
            CheckJsonStatsReads(
                fixture,
                std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, filter),
                {});
        }
    }
}

TEST(JsonStatsEmptyStringTest, ExistsRechecksOnlyUnresolvedRows) {
    DisableExprCache disable_cache;
    // Keep unresolved sets sparse (<= 25%) with multiple Take batches and an
    // odd tail so this test exercises exact offset-based recheck.
    constexpr int64_t n = 3 * DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE + 11;
    std::vector<std::string> raw, legacy;
    std::vector<uint8_t> valid((n + 7) / 8, 0);
    std::vector<int64_t> parent_unresolved, leaf_unresolved, new_unresolved;
    for (int64_t row = 0; row < n; ++row) {
        const auto kind = row % 32;
        nlohmann::json parent = nlohmann::json::object();
        if (kind < 24) {
            parent["b"] = "hit";
            parent["n"] = 1;
            if (kind < 12) {
                parent["arr"] = nlohmann::json::array({nullptr});
            }
        } else if (kind == 24 || kind == 26 || kind == 27 || kind == 28 ||
                   kind == 29) {
            parent["b"] = "";
        } else if (kind == 25) {
            parent["b"] = nullptr;
        } else if (kind == 31) {
            parent["b"] = nlohmann::json::object();
        }
        if (kind == 26)
            parent["n"] = 1;
        if (kind == 27)
            // Shredded empty-by-legacy array still resolves parent existence
            // via validity alone without falling back to raw Take.
            parent["arr"] = nlohmann::json::array({nullptr});
        if (kind == 28)
            parent["shared"] = 1;
        raw.push_back(nlohmann::json({{"a", parent}}).dump());
        if (parent.contains("b") && parent["b"] == "")
            parent["b"] = nullptr;
        legacy.push_back(nlohmann::json({{"a", parent}}).dump());
        if (kind != 29)
            valid[row / 8] |= 1 << (row % 8);
        if (kind >= 24)
            leaf_unresolved.push_back(row);
        if (kind == 24 || kind == 25 || kind >= 29)
            parent_unresolved.push_back(row);
        if (kind == 25 || kind >= 29)
            new_unresolved.push_back(row);
    }
    constexpr int64_t kTestBatchSize = 37;
    ASSERT_GT(new_unresolved.size(), static_cast<size_t>(kTestBatchSize));
    ASSERT_NE(new_unresolved.size() % kTestBatchSize, 0u);
    ASSERT_GT(parent_unresolved.size(), new_unresolved.size());
    ASSERT_NE(parent_unresolved.size() % kTestBatchSize, 0u);
    ASSERT_GT(leaf_unresolved.size(), parent_unresolved.size());
    ASSERT_LE(leaf_unresolved.size(), static_cast<size_t>(n) / 4);
    ASSERT_NE(leaf_unresolved.size() % kTestBatchSize, 0u);
    for (bool old : {false, true}) {
        auto fixture =
            MakeJsonStatsReadFixture(raw, old ? legacy : raw, valid, old);
        auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
        ASSERT_FALSE(
            stats->GetShreddingField("/a/b", JSONType::STRING).empty());
        ASSERT_FALSE(stats->GetShreddingField("/a/n", JSONType::INT64).empty());
        ASSERT_FALSE(
            stats->GetShreddingField("/a/arr", JSONType::ARRAY).empty());
        ASSERT_TRUE(stats->GetShreddingFields("/a/shared").empty());
        for (bool leaf : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "legacy=" << old << " leaf=" << leaf);
            auto exists = std::make_shared<expr::ExistsExpr>(
                expr::ColumnInfo(fixture.fid,
                                 DataType::JSON,
                                 leaf ? std::vector<std::string>{"a", "b"}
                                      : std::vector<std::string>{"a"}));
            exec::PhyExistsFilterExpr probe({},
                                            exists,
                                            "legacy-exists",
                                            nullptr,
                                            fixture.segment.get(),
                                            n,
                                            37,
                                            0);
            EXPECT_EQ(probe.GetExecPath(), exec::ExprExecPath::JsonStats);
            const auto& expected =
                old ? (leaf ? leaf_unresolved : parent_unresolved)
                    : new_unresolved;
            CheckJsonStatsReads(fixture, exists, expected);
            CheckJsonStatsReads(
                fixture,
                std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, exists),
                expected);
        }
    }
    // Legacy strings trigger the capability check, but complementary scalar
    // descendants resolve every row: no raw-column access is needed at all.
    std::vector<std::string> all_resolved;
    for (int i = 0; i < 17; ++i) {
        all_resolved.push_back(i % 2 ? R"({"a":{"b":"hit"}})"
                                     : R"({"a":{"n":1}})");
    }
    auto fixture = MakeJsonStatsReadFixture(
        all_resolved, all_resolved, {0xff, 0xff, 0x01}, true);
    auto exists = std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
    CheckJsonStatsReads(fixture, exists, {});
    CheckJsonStatsReads(fixture,
                        std::make_shared<expr::LogicalUnaryExpr>(
                            expr::LogicalUnaryExpr::OpType::LogicalNot, exists),
                        {});
}

TEST(JsonStatsExistsTest, ShreddedEmptyArraysResolveWithoutRawReads) {
    DisableExprCache disable_cache;
    // Segment containing only shredded empty/null/empty-object arrays must
    // resolve via validity alone without touching the raw JSON column.
    const std::vector<std::string> only_empty_arrays{
        R"({"a":[]})",
        R"({"a":[null]})",
        R"({"a":[{}]})",
        R"({"a":[null,{},[]]})",
        R"({"a":[]})",
        R"({"a":[null,null]})",
        R"({"a":[{}]})",
        R"({"a":[[]]})",
    };
    auto all_valid = std::vector<uint8_t>{0xff};
    auto fixture = MakeJsonStatsReadFixture(
        only_empty_arrays, only_empty_arrays, all_valid, false);
    auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
    ASSERT_FALSE(stats->GetShreddingField("/a", JSONType::ARRAY).empty());
    auto exists = std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
    CheckJsonStatsReads(fixture, exists, {});
    CheckJsonStatsReads(fixture,
                        std::make_shared<expr::LogicalUnaryExpr>(
                            expr::LogicalUnaryExpr::OpType::LogicalNot, exists),
                        {});

    // When a few rows are missing or SQL NULL, only those rows are rechecked
    // via sparse Take; none of the empty-array rows trigger raw reads.
    auto mixed = only_empty_arrays;
    mixed.push_back(R"({})");
    mixed.push_back(R"({"a":[]})");  // SQL NULL
    std::vector<uint8_t> mixed_valid{0xff, 0x01};
    auto mixed_fixture =
        MakeJsonStatsReadFixture(mixed, mixed, mixed_valid, false);
    auto mixed_stats =
        mixed_fixture.segment->GetJsonStats(nullptr, mixed_fixture.fid);
    ASSERT_FALSE(mixed_stats->GetShreddingField("/a", JSONType::ARRAY).empty());
    auto mixed_exists = std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(mixed_fixture.fid, DataType::JSON, {"a"}));
    CheckJsonStatsReads(mixed_fixture, mixed_exists, {8, 9});
}

TEST(JsonStatsEmptyStringTest,
     ExistsUsesSequentialScanForAbsentAndDenseUnresolved) {
    DisableExprCache disable_cache;
    // 1) Completely unresolved (absent path) and dense unresolved (1% present,
    //    99% unresolved) must use sequential Scan instead of Take.
    {
        constexpr int64_t rows = 300;
        std::vector<std::string> raw;
        raw.reserve(rows);
        for (int64_t i = 0; i < rows; ++i) {
            if (i % 100 == 0) {
                raw.push_back(R"({"present":1,"rare":1})");
            } else if (i % 100 == 50) {
                raw.push_back(R"({"present":1,"rare":null})");
            } else {
                raw.push_back(R"({"present":1})");
            }
        }
        std::vector<uint8_t> valid((rows + 7) / 8, 0xff);
        auto fixture = MakeJsonStatsReadFixture(raw, raw, valid, false);
        auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
        ASSERT_FALSE(
            stats->GetShreddingField("/present", JSONType::INT64).empty());
        ASSERT_TRUE(stats->GetShreddingFields("/rare").empty());
        ASSERT_TRUE(stats->GetShreddingFields("/absent").empty());

        // Absent path: 0% resolved -> straight sequential Scan, no Take.
        auto absent_exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"absent"}));
        std::vector<int64_t> all_rows(rows);
        std::iota(all_rows.begin(), all_rows.end(), 0);
        CheckJsonStatsReads(fixture, absent_exists, all_rows);
        EXPECT_EQ(fixture.column->scans, 1);
        EXPECT_TRUE(fixture.column->rows.empty());

        // 1% resolved in stats, 99% unresolved -> dense masked sequential Scan.
        auto rare_exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"rare"}));
        std::vector<int64_t> rare_unresolved;
        for (int64_t i = 0; i < rows; ++i) {
            if (i % 100 != 0) {
                rare_unresolved.push_back(i);
            }
        }
        CheckJsonStatsReads(fixture, rare_exists, rare_unresolved);
        EXPECT_EQ(fixture.column->scans, 1);
        EXPECT_TRUE(fixture.column->rows.empty());
    }

    // 2) Dense unresolved set with all-resolved leading and trailing regions
    //    skips both ends via start_offset and early exit on masked scan.
    {
        constexpr int64_t rows = 450;
        std::vector<std::string> raw;
        raw.reserve(rows);
        std::vector<int64_t> unresolved;
        for (int64_t i = 0; i < rows; ++i) {
            if (i < 100 || i >= 350) {
                raw.push_back(R"({"a":1})");
            } else if (i % 2 == 0) {
                raw.push_back(R"({"a":null})");
                unresolved.push_back(i);
            } else {
                raw.push_back(R"({})");
                unresolved.push_back(i);
            }
        }
        std::vector<uint8_t> valid((rows + 7) / 8, 0xff);
        auto fixture = MakeJsonStatsReadFixture(raw, raw, valid, false);
        auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
        ASSERT_FALSE(stats->GetShreddingField("/a", JSONType::INT64).empty());
        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
        CheckJsonStatsReads(fixture, exists, unresolved);
        EXPECT_EQ(fixture.column->scans, 1);
        EXPECT_TRUE(fixture.column->rows.empty());
        const int64_t scanned_rows =
            std::accumulate(fixture.column->scan_batch_sizes.begin(),
                            fixture.column->scan_batch_sizes.end(),
                            int64_t{0});
        EXPECT_LE(scanned_rows, 250 + 37);
    }

    // 3) Cancellation stops both completely-unresolved scan and dense masked
    //    scan after the first raw batch.
    {
        constexpr int64_t batch = DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE;
        milvus::test::ExprBatchSizeGuard batch_size_guard(batch);
        constexpr int64_t rows = 3 * batch + 1;
        std::vector<std::string> raw(rows, R"({"present":1})");
        for (int64_t i = 0; i < rows; i += 10) {
            raw[i] = R"({"present":1,"rare":1})";
        }
        std::vector<uint8_t> valid((rows + 7) / 8, 0xff);
        auto fixture = MakeJsonStatsReadFixture(raw, raw, valid, false);
        for (const char* path : {"absent", "rare"}) {
            SCOPED_TRACE(path);
            fixture.column->rows.clear();
            fixture.column->batch_sizes.clear();
            fixture.column->scan_batch_sizes.clear();
            fixture.column->scans = 0;
            folly::CancellationSource cancel;
            OpContext op_context;
            op_context.cancellation_token = cancel.getToken();
            fixture.column->cancel_on_scan_batch = &cancel;
            auto reset_guard = folly::makeGuard(
                [&] { fixture.column->cancel_on_scan_batch = nullptr; });

            auto exists = std::make_shared<expr::ExistsExpr>(
                expr::ColumnInfo(fixture.fid, DataType::JSON, {path}));
            exec::QueryContext query(
                DEAFULT_QUERY_ID, fixture.segment.get(), rows, MAX_TIMESTAMP);
            query.set_op_context(&op_context);
            query.set_read_snapshot(fixture.snapshot);
            exec::ExecContext exec_context(&query);
            auto compiled =
                exec::CompileExpressions({exists}, &exec_context, {}, false);
            exec::EvalCtx eval_context(&exec_context);
            VectorPtr result;
            EXPECT_THROW(compiled[0]->Eval(eval_context, result),
                         folly::FutureCancellation);
            EXPECT_EQ(fixture.column->scans, 1);
            EXPECT_EQ(fixture.column->scan_batch_sizes,
                      std::vector<int64_t>{batch});
            EXPECT_TRUE(fixture.column->rows.empty());
        }
    }
}

namespace {

// Multi-chunk raw JSON column that records every upfront PrefetchChunks batch,
// every per-cell GetChunk pin, and Take/Scan counts without altering real
// RawColumnBase::Scan / RawScanCursor behavior.
class MultiChunkPinTrackingJsonColumn : public ChunkedVariableColumn<Json> {
 public:
    using ChunkedVariableColumn<Json>::ChunkedVariableColumn;

    void
    PrefetchChunks(milvus::OpContext* op_ctx,
                   const std::vector<int64_t>& chunk_ids) const override {
        prefetched_batches.push_back(chunk_ids);
        ChunkedVariableColumn<Json>::PrefetchChunks(op_ctx, chunk_ids);
    }

    PinWrapper<Chunk*>
    GetChunk(milvus::OpContext* op_ctx, int64_t chunk_id) const override {
        pinned_chunks.push_back(chunk_id);
        return ChunkedVariableColumn<Json>::GetChunk(op_ctx, chunk_id);
    }

    ScanResult
    Scan(OpContext* ctx, const ScanOptions& options) const override {
        ++scans;
        scan_prefetch_flags.push_back(options.prefetch);
        auto inner = ChunkedVariableColumn<Json>::Scan(
            cancel_on_scan_batch != nullptr ? nullptr : ctx, options);
        if (!inner) {
            return inner;
        }
        class CancelingCursor : public ScanCursor {
         public:
            CancelingCursor(ScanResult inner,
                            folly::CancellationSource* cancel_source)
                : inner_(std::move(inner)), cancel_source_(cancel_source) {
            }

            int64_t
            Position() const override {
                return inner_->Position();
            }

            void
            Seek(int64_t position) override {
                inner_->Seek(position);
            }

            bool
            Next(int64_t length,
                 ScanReadMode read_mode,
                 ScanBatch* out) override {
                const bool ok = inner_->Next(length, read_mode, out);
                if (ok && cancel_source_ != nullptr) {
                    cancel_source_->requestCancellation();
                }
                return ok;
            }

         private:
            ScanResult inner_;
            folly::CancellationSource* cancel_source_;
        };
        return std::make_unique<CancelingCursor>(std::move(inner),
                                                 cancel_on_scan_batch);
    }

    TakeResultPtr
    Take(OpContext* ctx, TakeOptions options) const override {
        ++takes;
        for (int64_t i = 0; i < options.offsets.size; ++i) {
            take_rows.push_back(options.offsets[i]);
        }
        return ChunkedVariableColumn<Json>::Take(ctx, std::move(options));
    }

    void
    ResetCounters() const {
        prefetched_batches.clear();
        pinned_chunks.clear();
        scan_prefetch_flags.clear();
        take_rows.clear();
        scans = 0;
        takes = 0;
    }

    mutable std::vector<std::vector<int64_t>> prefetched_batches;
    mutable std::vector<int64_t> pinned_chunks;
    mutable std::vector<bool> scan_prefetch_flags;
    mutable std::vector<int64_t> take_rows;
    mutable int64_t scans = 0;
    mutable int64_t takes = 0;
    folly::CancellationSource* cancel_on_scan_batch = nullptr;
};

class MultiChunkPinSnapshot : public segcore::SegmentReadSnapshot {
 public:
    MultiChunkPinSnapshot(
        std::shared_ptr<const segcore::SegmentReadSnapshot> source,
        FieldId field,
        std::shared_ptr<MultiChunkPinTrackingJsonColumn> column)
        : source_(std::move(source)),
          field_(field),
          column_(std::move(column)) {
    }

    bool
    HasPkIndex() const override {
        return source_->HasPkIndex();
    }
    bool
    IsPrimaryField(FieldId field_id) const override {
        return source_->IsPrimaryField(field_id);
    }
    bool
    HasIndex(FieldId field_id) const override {
        return source_->HasIndex(field_id);
    }
    std::vector<segcore::IndexRegistration>
    IndexRegistrations(FieldId field_id) const override {
        return source_->IndexRegistrations(field_id);
    }
    std::vector<std::pair<segcore::IndexRegistration,
                          std::optional<segcore::StaticIndexCapability>>>
    PeekIndexCapabilities(FieldId field_id) const override {
        return source_->PeekIndexCapabilities(field_id);
    }
    const FieldMeta&
    GetFieldMeta(FieldId field_id) const override {
        return source_->GetFieldMeta(field_id);
    }
    bool
    HasFieldData(FieldId field_id) const override {
        return source_->HasFieldData(field_id);
    }
    segcore::FieldIndexCapability
    ResolveIndexCapability(
        OpContext* op_ctx,
        FieldId field_id,
        segcore::CapabilityResolveOption option = {}) const override {
        return source_->ResolveIndexCapability(op_ctx, field_id, option);
    }
    index::IIndexReaderBasePtr
    CreateIndexReader(OpContext* op_ctx,
                      const segcore::IndexKey& key) const override {
        return source_->CreateIndexReader(op_ctx, key);
    }
    exec::ExprCacheGenerationPtr
    GetExprCacheGeneration() const override {
        return source_->GetExprCacheGeneration();
    }
    int64_t
    get_row_count() const override {
        return source_->get_row_count();
    }
    std::pair<std::shared_ptr<ColumnInterface>, FieldSkipMetricsView>
    GetDataScanResources(FieldId f) const override {
        auto resources = source_->GetDataScanResources(f);
        if (f == field_) {
            resources.first = column_;
        }
        return resources;
    }
    std::shared_ptr<const IStructElementOffsets>
    GetStructElementOffsets(FieldId f) const override {
        return source_->GetStructElementOffsets(f);
    }

 private:
    std::shared_ptr<const segcore::SegmentReadSnapshot> source_;
    FieldId field_;
    std::shared_ptr<MultiChunkPinTrackingJsonColumn> column_;
};

struct MultiChunkJsonStatsFixture {
    FieldId fid;
    segcore::SegmentSealedUPtr segment;
    segcore::SegmentSealedUPtr raw_segment;
    std::shared_ptr<MultiChunkPinTrackingJsonColumn> column;
    std::shared_ptr<const segcore::SegmentReadSnapshot> snapshot;
};

MultiChunkJsonStatsFixture
MakeMultiChunkJsonStatsFixture(const std::vector<std::string>& raw,
                               const std::vector<uint8_t>& valid,
                               const std::vector<int64_t>& chunk_sizes) {
    static std::atomic<int64_t> next_id{5686400};
    const auto id = next_id++;
    auto schema = std::make_shared<Schema>();
    auto fid = schema->AddDebugField("json", DataType::JSON, true);
    auto values = MakeNullableJsonArray(raw, valid);
    auto make_segment = [&] {
        auto segment = segcore::CreateSealedSegment(schema);
        auto field = std::make_shared<FieldData<Json>>(DataType::JSON, true);
        field->FillFieldData(values);
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        segment->LoadFieldData(
            PrepareSingleFieldInsertBinlog(id, id, id, fid.get(), {field}, cm));
        return segment;
    };
    auto raw_segment = make_segment();
    auto segment = make_segment();
    auto built = BuildJsonStatsIndex(
        raw, fid, TestLocalPath, id, id, id, fid.get(), id, 1, &valid);
    auto* sealed =
        static_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    sealed->SetJsonStatsForTesting(
        fid, MakeTestJsonStatsSlot(LoadBuiltJsonStatsIndex(built)));

    std::vector<std::unique_ptr<Chunk>> chunks;
    int64_t offset = 0;
    for (int64_t sz : chunk_sizes) {
        chunks.push_back(
            create_chunk((*schema)[fid], {values->Slice(offset, sz)}, false));
        offset += sz;
    }
    AssertInfo(offset == static_cast<int64_t>(raw.size()),
               "chunk_sizes sum {} != rows {}",
               offset,
               raw.size());
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::make_unique<TestChunkTranslator>(
            chunk_sizes,
            fmt::format("multi_chunk_exists_pin_{}", id),
            std::move(chunks)),
        nullptr);
    auto column = std::make_shared<MultiChunkPinTrackingJsonColumn>(
        std::move(slot), (*schema)[fid]);
    auto base_snapshot = segment->CaptureReadSnapshot();
    auto snapshot =
        std::make_shared<MultiChunkPinSnapshot>(base_snapshot, fid, column);
    return {fid,
            std::move(segment),
            std::move(raw_segment),
            std::move(column),
            std::move(snapshot)};
}

}  // namespace

TEST(JsonStatsEmptyStringTest,
     ExistsMultiChunkScanAvoidsUnboundedPrefetchAndRespectsBoundary) {
    DisableExprCache disable_cache;
    auto eval_and_verify = [](MultiChunkJsonStatsFixture& fixture,
                              const expr::TypedExprPtr& filter,
                              int64_t batch_size) {
        milvus::test::ExprBatchSizeGuard guard(batch_size);
        const auto rows = fixture.snapshot->get_row_count();
        auto expected = milvus::test::EvalExprInBatches(
                            filter, fixture.raw_segment.get(), rows)
                            .result;
        fixture.column->ResetCounters();
        exec::QueryContext query(
            DEAFULT_QUERY_ID, fixture.segment.get(), rows, MAX_TIMESTAMP);
        query.set_read_snapshot(fixture.snapshot);
        exec::ExecContext exec_context(&query);
        auto compiled =
            exec::CompileExpressions({filter}, &exec_context, {}, false);
        exec::EvalCtx eval_context(&exec_context);
        TargetBitmapView expected_res(expected->GetRawData(), rows);
        int64_t seen = 0;
        while (seen < rows) {
            VectorPtr result;
            compiled[0]->Eval(eval_context, result);
            ASSERT_NE(result, nullptr);
            auto col = milvus::test::GetColumnVectorForTest(result);
            ASSERT_NE(col, nullptr);
            TargetBitmapView actual(col->GetRawData(), col->size());
            TargetBitmapView valid(col->GetValidRawData(), col->size());
            for (int64_t i = 0; i < col->size(); ++i) {
                EXPECT_TRUE(valid[i]) << seen + i;
                EXPECT_EQ(bool(actual[i]), bool(expected_res[seen + i]))
                    << seen + i;
            }
            seen += col->size();
        }
    };

    // 1) Front-loaded 9/32 cells unresolved (28.125% > 25%): dense masked scan
    //    must NOT prefetch the whole suffix and must pin only cells 0..8.
    {
        constexpr int64_t kChunks = 32;
        constexpr int64_t kChunkRows = 32;
        constexpr int64_t kRows = kChunks * kChunkRows;
        std::vector<int64_t> chunk_sizes(kChunks, kChunkRows);
        std::vector<std::string> raw;
        raw.reserve(kRows);
        for (int64_t i = 0; i < kRows; ++i) {
            if (i < 9 * kChunkRows) {
                raw.push_back(i % 2 == 0 ? R"({"a":null})" : R"({})");
            } else {
                raw.push_back(R"({"a":1})");
            }
        }
        std::vector<uint8_t> valid((kRows + 7) / 8, 0xff);
        auto fixture = MakeMultiChunkJsonStatsFixture(raw, valid, chunk_sizes);
        auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
        ASSERT_FALSE(stats->GetShreddingField("/a", JSONType::INT64).empty());
        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
        eval_and_verify(fixture, exists, kChunkRows);
        EXPECT_EQ(fixture.column->scans, 1);
        EXPECT_EQ(fixture.column->takes, 0);
        EXPECT_TRUE(fixture.column->prefetched_batches.empty());
        EXPECT_EQ(fixture.column->scan_prefetch_flags,
                  std::vector<bool>{false});
        EXPECT_EQ(fixture.column->pinned_chunks,
                  (std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7, 8}));
    }

    // 2) Middle Seek skips all-resolved chunks without pinning them.
    {
        constexpr int64_t kChunks = 8;
        constexpr int64_t kChunkRows = 64;
        constexpr int64_t kRows = kChunks * kChunkRows;
        std::vector<int64_t> chunk_sizes(kChunks, kChunkRows);
        std::vector<std::string> raw;
        raw.reserve(kRows);
        for (int64_t c = 0; c < kChunks; ++c) {
            const bool resolved_chunk = (c >= 2 && c <= 5);
            for (int64_t j = 0; j < kChunkRows; ++j) {
                if (resolved_chunk) {
                    raw.push_back(R"({"a":1})");
                } else {
                    raw.push_back(j % 2 == 0 ? R"({"a":null})" : R"({})");
                }
            }
        }
        std::vector<uint8_t> valid((kRows + 7) / 8, 0xff);
        auto fixture = MakeMultiChunkJsonStatsFixture(raw, valid, chunk_sizes);
        auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
        ASSERT_FALSE(stats->GetShreddingField("/a", JSONType::INT64).empty());
        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
        eval_and_verify(fixture, exists, kChunkRows);
        EXPECT_EQ(fixture.column->scans, 1);
        EXPECT_EQ(fixture.column->takes, 0);
        EXPECT_TRUE(fixture.column->prefetched_batches.empty());
        EXPECT_EQ(fixture.column->pinned_chunks,
                  (std::vector<int64_t>{0, 1, 6, 7}));

        // 3) Cancellation after first batch stops both direct scan (absent) and
        //    dense masked scan (/a) without pinning chunks 1..7.
        for (const char* path : {"absent", "a"}) {
            SCOPED_TRACE(path);
            milvus::test::ExprBatchSizeGuard guard(kChunkRows);
            fixture.column->ResetCounters();
            folly::CancellationSource cancel;
            OpContext op_context;
            op_context.cancellation_token = cancel.getToken();
            fixture.column->cancel_on_scan_batch = &cancel;
            auto reset_guard = folly::makeGuard(
                [&] { fixture.column->cancel_on_scan_batch = nullptr; });

            auto pred = std::make_shared<expr::ExistsExpr>(
                expr::ColumnInfo(fixture.fid, DataType::JSON, {path}));
            exec::QueryContext query(
                DEAFULT_QUERY_ID, fixture.segment.get(), kRows, MAX_TIMESTAMP);
            query.set_op_context(&op_context);
            query.set_read_snapshot(fixture.snapshot);
            exec::ExecContext exec_context(&query);
            auto compiled =
                exec::CompileExpressions({pred}, &exec_context, {}, false);
            exec::EvalCtx eval_context(&exec_context);
            VectorPtr result;
            EXPECT_THROW(compiled[0]->Eval(eval_context, result),
                         folly::FutureCancellation);
            EXPECT_EQ(fixture.column->scans, 1);
            EXPECT_EQ(fixture.column->takes, 0);
            EXPECT_TRUE(fixture.column->prefetched_batches.empty());
            EXPECT_EQ(fixture.column->pinned_chunks, std::vector<int64_t>{0});
        }
    }

    // 4) Exact 25% boundary: <= 25% (80/320) uses Take, > 25% (81/320) uses
    //    masked Scan without upfront suffix prefetch.
    for (int64_t unresolved_count : {int64_t{80}, int64_t{81}}) {
        SCOPED_TRACE(unresolved_count);
        constexpr int64_t kChunks = 10;
        constexpr int64_t kChunkRows = 32;
        constexpr int64_t kRows = kChunks * kChunkRows;
        std::vector<int64_t> chunk_sizes(kChunks, kChunkRows);
        std::vector<std::string> raw;
        raw.reserve(kRows);
        for (int64_t i = 0; i < kRows; ++i) {
            if (i < unresolved_count) {
                raw.push_back(i % 2 == 0 ? R"({"a":null})" : R"({})");
            } else {
                raw.push_back(R"({"a":1})");
            }
        }
        std::vector<uint8_t> valid((kRows + 7) / 8, 0xff);
        auto fixture = MakeMultiChunkJsonStatsFixture(raw, valid, chunk_sizes);
        auto stats = fixture.segment->GetJsonStats(nullptr, fixture.fid);
        ASSERT_FALSE(stats->GetShreddingField("/a", JSONType::INT64).empty());
        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fixture.fid, DataType::JSON, {"a"}));
        eval_and_verify(fixture, exists, kChunkRows);
        if (unresolved_count <= kRows / 4) {
            EXPECT_EQ(fixture.column->scans, 0);
            EXPECT_GT(fixture.column->takes, 0);
            EXPECT_EQ(fixture.column->take_rows.size(),
                      static_cast<size_t>(unresolved_count));
        } else {
            EXPECT_EQ(fixture.column->scans, 1);
            EXPECT_EQ(fixture.column->takes, 0);
            EXPECT_TRUE(fixture.column->prefetched_batches.empty());
            // 81 rows cover chunks 0, 1, 2 (96 rows); chunks 3..9 stay unpinned.
            EXPECT_EQ(fixture.column->pinned_chunks,
                      (std::vector<int64_t>{0, 1, 2}));
        }
    }
}

namespace {
struct JsonStatsFlightGate {
    std::atomic<int> computes{0};
    std::promise<void> entered, resume;
    std::shared_future<void> resumed = resume.get_future().share();
};

class GatedJsonStatsFlightSegment : public segcore::ChunkedSegmentSealedImpl {
 public:
    using ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl;
    std::shared_ptr<JsonStatsFlightGate> gate;

    std::shared_ptr<JsonKeyStats>
    GetJsonStats(milvus::OpContext* ctx, FieldId field) const override {
        // Prefetch and reader selection also access stats. Count and block
        // only the actual complete-expression producer, inside ComputeScope.
        if (gate && exec::ExprCacheFlightCoordinator::IsComputing()) {
            if (gate->computes.fetch_add(1) == 0)
                gate->entered.set_value();
            gate->resumed.wait();
        }
        return ChunkedSegmentSealedImpl::GetJsonStats(ctx, field);
    }
};
}  // namespace

TEST(ExprCacheFlightJsonStatsTest, ExistsComputesOnceAndMatchesRawData) {
    using namespace std::chrono_literals;
    auto& manager = exec::ExprResCacheManager::Instance();
    auto& flights = manager.Flights();
    const auto directory =
        std::filesystem::temp_directory_path() /
        ("json-stats-flight-" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()));
    auto cleanup = folly::makeGuard([&] {
        flights.Configure({});
        manager.Clear();
        exec::ExprResCacheManager::SetEnabled(false);
        std::filesystem::remove_all(directory);
    });
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON, true);
    const std::vector<std::string> documents{
        R"({"n":1,"mixed":"x","parent":{"child":1}})",
        R"({"n":2,"mixed":[1,2],"parent":{"child":null}})",
        R"({"n":3,"mixed":null})",
        R"({"other":0})",
        R"({"n":null,"mixed":{"child":2}})",
        R"({"n":6})",
        R"({"n":7,"mixed":true})",
        R"({"n":8})"};
    const std::vector<uint8_t> validity{0x7F};
    const auto rows = documents.size();
    milvus::test::ExprBatchSizeGuard batches(3);
    for (auto mode : {exec::CacheMode::Memory, exec::CacheMode::Disk}) {
        SCOPED_TRACE(static_cast<int>(mode));
        exec::ExprResCacheManager::SetEnabled(false);
        manager.Clear();
        exec::CacheConfig cache;
        cache.mode = mode;
        cache.disk_base_path = directory.string();
        cache.mem_min_eval_duration_us = cache.disk_min_eval_duration_us = 0;
        cache.admission_threshold = 1;
        ASSERT_TRUE(manager.SetConfig(cache));
        exec::ExprCacheFlightConfig config;
        config.enabled = true;
        config.max_wait_ms = 5000;
        ASSERT_TRUE(flights.Configure(config));

        auto stats = BuildAndLoadJsonKeyStats(documents,
                                              field,
                                              TestLocalPath,
                                              1801,
                                              2801,
                                              3801,
                                              field.get(),
                                              5801,
                                              1,
                                              &validity);
        EXPECT_FALSE(
            stats->GetShreddingField(index::JsonPointer({"n"}), JSONType::INT64)
                .empty());
        auto segment = std::make_unique<GatedJsonStatsFlightSegment>(
            schema,
            empty_index_meta,
            segcore::SegcoreConfig::default_config(),
            3801);
        segment->SetJsonStatsForTesting(
            field, MakeTestJsonStatsSlot(std::move(stats)));
        auto raw = segcore::CreateSealedSegment(schema);
        auto data =
            std::make_shared<FieldData<milvus::Json>>(DataType::JSON, true);
        data->FillFieldData(MakeNullableJsonArray(documents, validity));
        milvus::test::expr_index::RawFieldFiles files;
        auto info = files.Prepare(field, {data});
        segment->LoadFieldData(info);
        raw->LoadFieldData(info);

        for (const auto* path : {"n", "mixed", "parent", "missing"}) {
            SCOPED_TRACE(path);
            exec::ExprResCacheManager::SetEnabled(false);
            manager.Clear();
            auto expr = std::make_shared<expr::ExistsExpr>(
                expr::ColumnInfo(field, DataType::JSON, {path}));
            auto expected =
                milvus::test::EvalExprInBatches(expr, raw.get(), rows);
            segment->gate = std::make_shared<JsonStatsFlightGate>();
            exec::ExprResCacheManager::SetEnabled(true);
            std::vector<std::future<milvus::test::ExprBatchEvalResult>>
                requests;
            auto release =
                folly::makeGuard([&] { segment->gate->resume.set_value(); });
            auto evaluate = [&] {
                return milvus::test::EvalExprInBatches(
                    expr, segment.get(), rows);
            };
            requests.push_back(std::async(std::launch::async, evaluate));
            ASSERT_EQ(segment->gate->entered.get_future().wait_for(3s),
                      std::future_status::ready);
            for (int i = 0; i < 3; ++i)
                requests.push_back(std::async(std::launch::async, evaluate));
            auto until = std::chrono::steady_clock::now() + 3s;
            while (flights.GetStats().waiters != 3 &&
                   std::chrono::steady_clock::now() < until)
                std::this_thread::yield();
            EXPECT_EQ(flights.GetStats().waiters, 3);
            EXPECT_EQ(segment->gate->computes.load(), 1);
            segment->gate->resume.set_value();
            release.dismiss();
            auto compare =
                [&](const milvus::test::ExprBatchEvalResult& actual) {
                    EXPECT_EQ(actual.batch_sizes, expected.batch_sizes);
                    TargetBitmapView bits(actual.result->GetRawData(), rows);
                    TargetBitmapView valid(actual.result->GetValidRawData(),
                                           rows);
                    TargetBitmapView wanted(expected.result->GetRawData(),
                                            rows);
                    TargetBitmapView wanted_valid(
                        expected.result->GetValidRawData(), rows);
                    for (size_t i = 0; i < rows; ++i) {
                        EXPECT_EQ(valid[i], wanted_valid[i]) << i;
                        if (wanted_valid[i])
                            EXPECT_EQ(bits[i], wanted[i]) << i;
                    }
                };
            for (auto& request : requests) compare(request.get());
            compare(
                evaluate());  // Warm hit must also retain the complete result.
            EXPECT_EQ(segment->gate->computes.load(), 1);
            EXPECT_EQ(manager.GetEntryCount(), 1);
            EXPECT_EQ(flights.GetStats().flights, 0);
            EXPECT_EQ(flights.GetStats().waiters, 0);
            EXPECT_EQ(manager.GetMaterializationBytes(), 0);
        }
    }
}

TEST(ExprCacheFlightJsonStatsTest,
     ExistsExecuteAllAtOnceRetainsMaterializationLease) {
    auto& manager = exec::ExprResCacheManager::Instance();
    const auto directory =
        std::filesystem::temp_directory_path() /
        ("json-stats-exists-lease-" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()));
    auto cleanup = folly::makeGuard([&] {
        manager.Clear();
        exec::ExprResCacheManager::SetEnabled(false);
        std::filesystem::remove_all(directory);
    });
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON, true);
    const std::vector<std::string> documents{R"({"n":1})",
                                             R"({"n":2})",
                                             R"({"n":null})",
                                             R"({})",
                                             R"({"n":5})",
                                             R"({"n":6})",
                                             R"({"n":7})",
                                             R"({"n":8})"};
    const std::vector<uint8_t> validity{0x7F};
    const auto rows = static_cast<int64_t>(documents.size());

    auto stats = BuildAndLoadJsonKeyStats(documents,
                                          field,
                                          TestLocalPath,
                                          1802,
                                          2802,
                                          3802,
                                          field.get(),
                                          5802,
                                          1,
                                          &validity);
    auto segment = segcore::CreateSealedSegment(schema, empty_index_meta, 3802);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(field,
                                   MakeTestJsonStatsSlot(std::move(stats)));
    auto data = std::make_shared<FieldData<milvus::Json>>(DataType::JSON, true);
    data->FillFieldData(MakeNullableJsonArray(documents, validity));
    milvus::test::expr_index::RawFieldFiles files;
    segment->LoadFieldData(files.Prepare(field, {data}));
    auto expr = std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(field, DataType::JSON, {"n"}));

    for (auto mode : {exec::CacheMode::Memory, exec::CacheMode::Disk}) {
        SCOPED_TRACE(static_cast<int>(mode));
        exec::ExprResCacheManager::SetEnabled(false);
        manager.Clear();
        exec::CacheConfig cache;
        cache.mode = mode;
        cache.disk_base_path = directory.string();
        cache.mem_min_eval_duration_us = cache.disk_min_eval_duration_us = 0;
        cache.admission_threshold = 1;
        ASSERT_TRUE(manager.SetConfig(cache));
        exec::ExprResCacheManager::SetEnabled(true);

        // Warm the cache first.
        auto warm =
            milvus::test::EvalExprInBatches(expr, segment.get(), rows).result;
        ASSERT_EQ(warm->size(), rows);
        ASSERT_EQ(manager.GetEntryCount(), 1);
        ASSERT_EQ(manager.GetMaterializationBytes(), 0u);

        // Execute all-at-once on a cache hit and verify the materialization
        // lease outlives the expression and cache clear until output dies.
        exec::QueryContext query(
            "json-stats-exists-lease", segment.get(), rows, MAX_TIMESTAMP);
        query.set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext context(&query);
        auto compiled = exec::CompileExpressions({expr}, &context, {}, false);
        ASSERT_TRUE(compiled[0]->CanExecuteAllAtOnce());
        compiled[0]->SetExecuteAllAtOnce();
        exec::EvalCtx evaluation(&context);
        VectorPtr output;
        compiled[0]->Eval(evaluation, output);
        auto column = std::dynamic_pointer_cast<ColumnVector>(output);
        ASSERT_NE(column, nullptr);
        ASSERT_EQ(column->size(), rows);
        TargetBitmapView actual(column->GetRawData(), rows);
        TargetBitmapView valid(column->GetValidRawData(), rows);
        for (int64_t i = 0; i < rows; ++i) {
            EXPECT_TRUE(valid[i]) << i;
            EXPECT_EQ(bool(actual[i]), i != 3 && i != 7) << i;
        }
        // Second call must report exhaustion rather than touching moved state.
        VectorPtr tail;
        compiled[0]->Eval(evaluation, tail);
        EXPECT_EQ(tail, nullptr);

        const auto retained = manager.GetMaterializationBytes();
        EXPECT_GT(retained, 0u);
        compiled.clear();
        manager.Clear();
        EXPECT_EQ(manager.GetMaterializationBytes(), retained);
        output.reset();
        column.reset();
        EXPECT_EQ(manager.GetMaterializationBytes(), 0u);
    }
}

TEST(JsonStatsBuildBatchBytesTest, ByteLimitedBuildKeepsRowOrder) {
    // Two row counts: one materialize range uses the serial writer path; more
    // than one range uses the parallel materialize path, which needs at least
    // two executor threads.
    auto* executor = milvus::futures::getJsonStatsBuildExecutor();
    const auto threads = executor->numThreads();
    if (threads < 2) {
        executor->setNumThreads(2);
    }
    auto restore = folly::makeGuard([&] {
        if (threads < 2) {
            executor->setNumThreads(threads);
        }
    });
    int64_t id_offset = 0;
    for (const int64_t rows : {int64_t{5}, int64_t{20000}}) {
        SCOPED_TRACE(rows);
        auto schema = std::make_shared<Schema>();
        auto json_fid = schema->AddDebugField("json", DataType::JSON);
        std::vector<std::string> documents;
        documents.reserve(rows);
        for (int64_t row = 0; row < rows; ++row) {
            documents.push_back(fmt::format(
                R"({{"n": {}, "s": "value-{}", "o": {{"k{}": {}}}}})",
                row,
                row,
                row % 7,
                row));
        }
        ++id_offset;
        auto built_index = BuildJsonStatsIndex(documents,
                                               json_fid,
                                               TestLocalPath,
                                               1300 + id_offset,
                                               2300 + id_offset,
                                               3300 + id_offset,
                                               json_fid.get(),
                                               5300 + id_offset,
                                               1,
                                               nullptr,
                                               1024,
                                               /*max_batch_bytes=*/64);
        auto stats = LoadBuiltJsonStatsIndex(built_index);
        const auto field = stats->GetShreddingField("/n", JSONType::INT64);
        ASSERT_FALSE(field.empty());
        for (const int64_t expected : {int64_t{0}, rows / 2, rows - 1}) {
            const auto result = ReadJsonStatsInt64Equal(
                *stats, field, expected, static_cast<size_t>(rows));
            EXPECT_EQ(result.count(), 1);
            EXPECT_TRUE(result[expected]);
        }
    }
}

TEST(JsonStatsNumericPrecisionTest, SealedJsonStatsPreciseNumericUnaryAndTerm) {
    DisableExprCache disable_cache;
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);

    // /n is shredded across INT64/DOUBLE columns; /mixed mixes numeric and
    // non-numeric values so shared BSON evaluation is also exercised.
    const std::vector<std::string> documents = {
        R"({"n": 9007199254740991, "mixed": 9007199254740991})",  // 0: 2^53 - 1
        R"({"n": 9007199254740992, "mixed": 9007199254740992})",  // 1: 2^53
        R"({"n": 9007199254740993, "mixed": 9007199254740993})",  // 2: 2^53 + 1
        R"({"n": 1, "mixed": 1})",                                // 3: int64 1
        R"({"n": 1.5, "mixed": 1.5})",      // 4: double 1.5
        R"({"n": 1e300, "mixed": "str"})",  // 5: 1e300 / string
        R"({"n": -1e300, "mixed": null})",  // 6: -1e300 / null
        R"({})",                            // 7: missing
    };
    const int64_t N = static_cast<int64_t>(documents.size());

    auto stats = BuildAndLoadJsonKeyStats(documents,
                                          json_fid,
                                          TestLocalPath,
                                          /*collection_id=*/1951,
                                          /*partition_id=*/2951,
                                          /*segment_id=*/3951,
                                          json_fid.get(),
                                          /*build_id=*/5951,
                                          /*version_id=*/1);
    EXPECT_FALSE(
        stats->GetShreddingField(index::JsonPointer({"n"}), JSONType::INT64)
            .empty());

    auto segment = segcore::CreateSealedSegment(schema);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetJsonStatsForTesting(json_fid,
                                   MakeTestJsonStatsSlot(std::move(stats)));

    auto json_field = milvus::test::expr_index::JsonField(documents);
    milvus::test::expr_index::RawFieldFiles files;
    auto load_info = files.Prepare(json_fid, {json_field});
    segment->LoadFieldData(load_info);
    // Drop raw JSON data so every query below MUST execute through JsonStats.
    segment->DropFieldData(json_fid);
    ASSERT_FALSE(segment->HasFieldData(json_fid));

    auto make_double = [](double v) {
        proto::plan::GenericValue val;
        val.set_float_val(v);
        return val;
    };
    auto make_int64 = [](int64_t v) {
        proto::plan::GenericValue val;
        val.set_int64_val(v);
        return val;
    };
    auto eval_expr = [&](const expr::TypedExprPtr& expr) {
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        return query::ExecuteQueryExpr(plan, segment.get(), N, MAX_TIMESTAMP);
    };

    constexpr double kTwoPow53 = 9007199254740992.0;

    for (const std::string& path : {"n", "mixed"}) {
        SCOPED_TRACE(path);
        const bool is_mixed = (path == "mixed");
        auto col = expr::ColumnInfo(json_fid, DataType::JSON, {path});

        auto unary_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            col,
            proto::plan::OpType::Equal,
            make_double(kTwoPow53),
            std::vector<proto::plan::GenericValue>{});
        {
            exec::PhyUnaryRangeFilterExpr phy(
                {}, unary_eq, "unary-stats", nullptr, segment.get(), N, N, 0);
            phy.EnsureExecPathDetermined();
            EXPECT_EQ(phy.GetExecPath(), exec::ExprExecPath::JsonStats);
        }
        auto unary_eq_res = eval_expr(unary_eq);
        EXPECT_FALSE(unary_eq_res[0]);
        EXPECT_TRUE(unary_eq_res[1]);
        EXPECT_FALSE(unary_eq_res[2]);

        auto unary_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            col,
            proto::plan::OpType::GreaterThan,
            make_double(kTwoPow53),
            std::vector<proto::plan::GenericValue>{});
        auto unary_gt_res = eval_expr(unary_gt);
        EXPECT_FALSE(unary_gt_res[0]);
        EXPECT_FALSE(unary_gt_res[1]);
        EXPECT_TRUE(unary_gt_res[2]);
        EXPECT_EQ(unary_gt_res[5], !is_mixed);
        EXPECT_FALSE(unary_gt_res[6]);
        EXPECT_FALSE(unary_gt_res[7]);

        auto unary_ne = std::make_shared<expr::UnaryRangeFilterExpr>(
            col,
            proto::plan::OpType::NotEqual,
            make_double(kTwoPow53),
            std::vector<proto::plan::GenericValue>{});
        auto unary_ne_res = eval_expr(unary_ne);
        EXPECT_TRUE(unary_ne_res[0]);
        EXPECT_FALSE(unary_ne_res[1]);
        EXPECT_TRUE(unary_ne_res[2]);
        EXPECT_EQ(unary_ne_res[5], !is_mixed);
        EXPECT_EQ(unary_ne_res[6], !is_mixed);
        EXPECT_FALSE(unary_ne_res[7]);

        auto double_term = std::make_shared<expr::TermFilterExpr>(
            col,
            std::vector<proto::plan::GenericValue>{make_double(1.5),
                                                   make_double(kTwoPow53)},
            false);
        {
            exec::PhyTermFilterExpr phy({},
                                        double_term,
                                        "term-stats",
                                        nullptr,
                                        segment.get(),
                                        N,
                                        MAX_TIMESTAMP,
                                        N,
                                        0);
            phy.EnsureExecPathDetermined();
            EXPECT_EQ(phy.GetExecPath(), exec::ExprExecPath::JsonStats);
        }
        auto double_term_res = eval_expr(double_term);
        EXPECT_FALSE(double_term_res[0]);
        EXPECT_TRUE(double_term_res[1]);
        EXPECT_FALSE(double_term_res[2]);
        EXPECT_TRUE(double_term_res[4]);
        EXPECT_FALSE(double_term_res[5]);
        EXPECT_FALSE(double_term_res[6]);
        EXPECT_FALSE(double_term_res[7]);

        auto not_double_term = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, double_term);
        auto not_double_term_res = eval_expr(not_double_term);
        EXPECT_TRUE(not_double_term_res[0]);
        EXPECT_FALSE(not_double_term_res[1]);
        EXPECT_TRUE(not_double_term_res[2]);
        EXPECT_TRUE(not_double_term_res[3]);
        EXPECT_FALSE(not_double_term_res[4]);
        EXPECT_EQ(not_double_term_res[5], !is_mixed);
        EXPECT_EQ(not_double_term_res[6], !is_mixed);
        EXPECT_FALSE(not_double_term_res[7]);

        auto int_term = std::make_shared<expr::TermFilterExpr>(
            col,
            std::vector<proto::plan::GenericValue>{make_int64(1),
                                                   make_int64(2)},
            false);
        auto not_int_term = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, int_term);
        auto not_int_term_res = eval_expr(not_int_term);
        EXPECT_FALSE(not_int_term_res[3]);
        EXPECT_TRUE(not_int_term_res[4]);
        EXPECT_EQ(not_int_term_res[5], !is_mixed);
        EXPECT_EQ(not_int_term_res[6], !is_mixed);
        EXPECT_FALSE(not_int_term_res[7]);
    }
}
