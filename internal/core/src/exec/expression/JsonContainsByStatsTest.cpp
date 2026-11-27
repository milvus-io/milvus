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
#include <folly/ScopeGuard.h>
#include <memory>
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
#include "common/Json.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "exec/expression/BinaryRangeExpr.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "exec/expression/ExistsExpr.h"
#include "exec/expression/JsonContainsExpr.h"
#include "exec/expression/ExprCacheFlight.h"
#include "index/Meta.h"
#include "exec/expression/TermExpr.h"
#include "exec/expression/UnaryExpr.h"
#include "exec/operator/FilterBitsNode.h"
#include "exec/Task.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "storage/artifact/ArtifactStats.h"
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
#include "segcore/SegmentSealed.h"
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
#include "exec/operator/FilterBitsExecution.h"
#include "exec/plan/ExprCompiler.h"
#include "exec/predicate/IndexNode.h"
#include "exec/access/ReaderInput.h"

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
                    int64_t max_shredding_columns = 1024) {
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

    auto builder =
        std::make_shared<JsonKeyStats>(ctx, false, max_shredding_columns);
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

    void
    PrefetchFrom(OpContext* ctx,
                 int64_t start,
                 const milvus::detail::ColumnFilterPtr& filter) const override {
        started.set_value();
        release_.wait();
        TestMetricsColumn::PrefetchFrom(ctx, start, filter);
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
CheckStringPredicatePrefetch(StatsLoadFailure failure) {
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
    ASSERT_NO_THROW(predicate->WaitPrefetch());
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
    auto built = BuildJsonStatsIndex(
        {R"({"a":1,"tags":[1,2]})", R"({"a":9,"tags":[5]})", R"({})"},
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

        auto bitmap = std::dynamic_pointer_cast<ColumnVector>(rows);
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

TEST(ScalarJsonStatsPlanTest,
     LazyStatsOnlyMatchesRawAndPreservesOffsetsAndNulls) {
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON, true);
    auto segment = segcore::CreateSealedSegment(schema);
    const std::vector<std::string> documents{R"({"n": 1, "rare": 12, "flag": true})",
                                             R"({"n": 12, "flag": false})",
                                             R"({"n": 12.5})",
                                             R"({"n": "12"})",
                                             R"({"n": null})",
                                             R"({})",
                                             R"({"n": 99})",
                                             R"({"n": 9007199254740993})",
                                             R"({"n": 18446744073709551615})",
                                             R"({"n": -3})"};
    const std::vector<uint8_t> valid{0b10111111, 0b00000011};
    auto built = BuildJsonStatsIndex(documents,
                                     field,
                                     TestLocalPath,
                                     1911,
                                     2911,
                                     3911,
                                     field.get(),
                                     5911,
                                     1,
                                     &valid);
    auto counted = MakeCountedJsonStatsSlot(built, field);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_TRUE(sealed);
    sealed->SetJsonStatsForTesting(field, counted.slot);
    auto raw = std::make_shared<FieldData<Json>>(DataType::JSON, true);
    raw->FillFieldData(MakeNullableJsonArray(documents, valid));
    auto manager = storage::RemoteChunkManagerSingleton::GetInstance()
                       .GetRemoteChunkManager();
    auto load = PrepareSingleFieldInsertBinlog(
        1911, 2911, 3911, field.get(), {raw}, manager);
    segment->LoadFieldData(load);
    auto snapshot = segment->CaptureReadSnapshot();
    auto context = std::make_shared<segcore::reader::ReadContext>();
    namespace physical = milvus::exec::plan;
    physical::CompileOptions options;
    options.plan_indexes = true;
    for (const auto& path :
         {std::string("n"), std::string("rare"), std::string("absent")}) {
        for (int64_t threshold : {int64_t(10),
                                  int64_t(9007199254740993),
                                  std::numeric_limits<int64_t>::max()}) {
            for (auto op : {proto::plan::Equal,
                            proto::plan::NotEqual,
                            proto::plan::LessThan,
                            proto::plan::LessEqual,
                            proto::plan::GreaterThan,
                            proto::plan::GreaterEqual}) {
                proto::plan::GenericValue bound;
                bound.set_int64_val(threshold);
                auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
                    expr::ColumnInfo(field, DataType::JSON, {path}, true),
                    op,
                    bound);
                auto compiled =
                    physical::CompileFilter(predicate, nullptr, options);
                ASSERT_TRUE(compiled.supported());
                ASSERT_EQ(compiled.plan->predicates().size(), 1);
                physical::PhysicalPrepareOptions selected;
                selected.bind_index =
                    exec::access::MakeSealedIndexBinding(snapshot, 10, context);
                auto prepared = physical::Prepare(compiled.plan, {}, selected);
                EXPECT_EQ(prepared.predicate_backends()[0],
                          physical::PredicateBackend::JsonStats);
                EXPECT_EQ(prepared.granularity(),
                          physical::ExecutionGranularity::WholeSegment);
                if (path == "n" && op == proto::plan::Equal && threshold == 10)
                    EXPECT_EQ(counted.translator->LoadCount(), 0);
                auto batch = prepared.MakeExecutionBatch(
                    exec::ReadBatchBinding::Offsets({8, 6, 2, 2, 5, 0, 3, 4}));
                auto values = batch->Eval(SelectionView::All(8))[0];
                EXPECT_FALSE(values.IsValid(1));  // SQL NULL
                EXPECT_FALSE(values.IsValid(4));  // missing path
                EXPECT_FALSE(values.IsValid(6));  // wrong JSON type
                EXPECT_FALSE(values.IsValid(7));  // JSON null
                EXPECT_EQ(values.IsValid(2), values.IsValid(3));
                if (values.IsValid(2))
                    EXPECT_EQ(values.ValueAt<bool>(2), values.ValueAt<bool>(3));
                auto stats_filter = exec::FilterBitsExecution::TryCreate(
                    predicate, nullptr, snapshot, 10, 2, context);
                auto raw_filter =
                    exec::FilterBitsExecution::TryCreateWithBinding(
                        predicate,
                        nullptr,
                        exec::access::MakeSealedReaderBinding(snapshot, 10),
                        10,
                        2,
                        context);
                ASSERT_TRUE(stats_filter && raw_filter);
                auto actual = ReadOnlyVectorView::CopyOf(
                    stats_filter->GetOutput()->child(0));
                auto expected = ReadOnlyVectorView::CopyOf(
                    raw_filter->GetOutput()->child(0));
                for (size_t row = 0; row < 10; ++row)
                    EXPECT_EQ(actual.ValueAt<bool>(row),
                              expected.ValueAt<bool>(row))
                        << path << " " << op << " " << row;
            }
        }
    }
    // Exercise the new typed stats descriptors against the raw evaluator,
    // comparing validity as well as TRUE bits (NOT/OR depend on UNKNOWN).
    for (const auto& path : {std::string("n"), std::string("rare")}) {
        for (int kind = 0; kind < 6; ++kind) {
            proto::plan::GenericValue lower, upper;
            if (kind == 0) {
                lower.set_int64_val(1);
                upper.set_int64_val(12);
            }
            if (kind == 1) {
                lower.set_float_val(1.5);
                upper.set_float_val(12.5);
            }
            if (kind == 2) {
                lower.set_string_val("1");
                upper.set_string_val("12");
            }
            if (kind == 4) {
                lower.set_int64_val(9007199254740993);
                upper.set_int64_val(9007199254740995);
            }
            if (kind == 5) {
                lower.set_float_val(0x1p53);
                upper.set_float_val(0x1p53 + 4);
            }
            if (kind == 3) {
                lower.set_bool_val(false);
                upper.set_bool_val(true);
            }
            expr::ColumnInfo column(
                field, DataType::JSON, {kind == 3 ? "flag" : path}, true);
            std::vector<expr::TypedExprPtr> predicates;
            for (auto op : {proto::plan::Equal,
                            proto::plan::NotEqual,
                            proto::plan::LessThan,
                            proto::plan::LessEqual,
                            proto::plan::GreaterThan,
                            proto::plan::GreaterEqual})
                predicates.push_back(
                    std::make_shared<expr::UnaryRangeFilterExpr>(
                        column, op, lower));
            if (kind != 3)
                predicates.push_back(
                    std::make_shared<expr::BinaryRangeFilterExpr>(
                        column, lower, upper, true, false));
            predicates.push_back(std::make_shared<expr::TermFilterExpr>(
                column, std::vector{lower, upper}));
            for (const auto& predicate : predicates) {
                auto stats_filter = exec::FilterBitsExecution::TryCreate(
                    predicate, nullptr, snapshot, 10, 2, context);
                auto raw_filter =
                    exec::FilterBitsExecution::TryCreateWithBinding(
                        predicate,
                        nullptr,
                        exec::access::MakeSealedReaderBinding(snapshot, 10),
                        10,
                        2,
                        context);
                ASSERT_TRUE(stats_filter && raw_filter);
                ASSERT_EQ(stats_filter->prepared().predicate_backends()[0],
                          physical::PredicateBackend::JsonStats);
                const auto binding = exec::ReadBatchBinding::Offsets(
                    {9, 2, 6, 3, 2, 4, 5, 0, 8, 7});
                auto actual_batch =
                    stats_filter->prepared().MakeExecutionBatch(binding);
                auto expected_batch =
                    raw_filter->prepared().MakeExecutionBatch(binding);
                auto actual = actual_batch->Eval(SelectionView::All(10))[0];
                auto expected = expected_batch->Eval(SelectionView::All(10))[0];
                for (size_t row = 0; row < 10; ++row) {
                    EXPECT_EQ(actual.IsValid(row), expected.IsValid(row))
                        << kind << " " << row;
                    if (actual.IsValid(row) && expected.IsValid(row))
                        EXPECT_EQ(actual.ValueAt<bool>(row),
                                  expected.ValueAt<bool>(row))
                            << kind << " " << row;
                }
            }
        }
    }
    EXPECT_EQ(counted.translator->LoadCount(), 1);
    segment->DropFieldData(field);
    proto::plan::GenericValue bound;
    bound.set_int64_val(10);
    auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(field, DataType::JSON, {"n"}, true),
        proto::plan::GreaterThan,
        bound);
    auto execution = exec::FilterBitsExecution::TryCreate(
        predicate, nullptr, segment->CaptureReadSnapshot(), 10, 2, context);
    ASSERT_TRUE(execution);
    EXPECT_EQ(execution->prepared().granularity(),
              physical::ExecutionGranularity::WholeSegment);
    physical::PhysicalPrepareOptions disabled;
    disabled.bind_index = exec::access::MakeSealedIndexBinding(
        segment->CaptureReadSnapshot(), 10, context, false);
    EXPECT_FALSE(exec::FilterBitsExecution::TryCreateWithBinding(
        predicate,
        nullptr,
        exec::access::MakeSealedReaderBinding(segment->CaptureReadSnapshot(),
                                              10),
        10,
        2,
        context,
        disabled));
    // A later published generation may drop stats. The prepared reader keeps
    // the original resource and must not re-resolve the live segment.
    sealed->SetJsonStatsForTesting(field, nullptr);
    EXPECT_FALSE(segment->CaptureReadSnapshot()->GetJsonStatsResource(field));
    ASSERT_TRUE(execution->GetOutput());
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

TEST(ScalarJsonStatsPlanTest, CollectionsAndExistenceMatchRawAcrossDomains) {
    namespace physical = milvus::exec::plan;
    namespace reader = milvus::segcore::reader;
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("json", DataType::JSON, true);
    auto segment = segcore::CreateSealedSegment(schema);
    std::vector<std::string> documents{R"({"a":[1,1.0,true,"x",[1,"x"]]})",
                                       R"({"a":[2]})",
                                       R"({"a":[]})",
                                       R"({"a":[null,{},[]]})",
                                       R"({"a":[false,""]})",
                                       R"({"a":[9007199254740993]})",
                                       R"({"a":[9007199254740992.0]})",
                                       R"({"a":[1.5]})",
                                       R"({"a":[[1.0,"x"]]})",
                                       R"({"a":[[1,"x"]]})",
                                       R"({"a":[[],[null]]})",
                                       R"({"a":[9223372036854775807]})",
                                       R"({"a":[18446744073709551615]})",
                                       R"({"a":[{"x":0}]})",
                                       R"({"a":null})",
                                       R"({})",
                                       R"({"a":"wrong"})",
                                       R"({"a":{}})",
                                       R"({"a":{"x":null,"y":[]}})",
                                       R"({"a":[1]})"};
    for (size_t i = 0; i < documents.size(); ++i) {
        auto object = nlohmann::json::parse(documents[i]);
        if (i < 2)
            object["rare"] = object["a"];
        if (object.contains("a"))
            object["k/a~b"] = object["a"];
        // An object may have both a shredded child and shared BSON children.
        object["o"]["hot"] =
            i < 10 ? nlohmann::json(i) : nlohmann::json(nullptr);
        if (i == 0)
            object["o"]["rare"] = nlohmann::json::array();
        if (i == 1)
            object["o"]["rare"] = nlohmann::json::array({0});
        if (i != 6) {
            const std::vector<std::string> texts{
                "北京", "北X京", "a%b", "x\n北京", ""};
            object["s"] = texts[i % texts.size()];
            if (i == 4)
                object["s"] = 42;
            if (i == 5)
                object["s"] = nullptr;
            object["k/s~b"] = object["s"];
            if (i < 2)
                object["rare_s"] = object["s"];
        }
        const std::vector<nlohmann::json> numbers{0,
                                                  1,
                                                  -1,
                                                  2,
                                                  INT64_MIN,
                                                  INT64_MAX,
                                                  int64_t(9007199254740993),
                                                  3.5,
                                                  -4.5,
                                                  1e100,
                                                  UINT64_MAX,
                                                  0.0,
                                                  -0.0,
                                                  -1.0,
                                                  nullptr,
                                                  nullptr,
                                                  "wrong",
                                                  true,
                                                  nlohmann::json::array({1}),
                                                  1};
        if (i != 15) {
            object["n"] = numbers[i];
            object["k/n~b"] = numbers[i];
            if (i < 2)
                object["rare_n"] = numbers[i];
        }
        object["numeric_keys"]["0"] = i % 3 == 0 ? "" : "x";
        if (i == 18)
            object["a"] = nlohmann::json{{"0", ""}};
        documents[i] = object.dump();
    }
    const int64_t count = documents.size();
    const std::vector<uint8_t> validity{255, 255, 0b00000111};
    auto built = BuildJsonStatsIndex(documents,
                                     field,
                                     TestLocalPath,
                                     1912,
                                     2912,
                                     3912,
                                     field.get(),
                                     5912,
                                     1,
                                     &validity);
    auto counted = MakeCountedJsonStatsSlot(built, field);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_TRUE(sealed);
    sealed->SetJsonStatsForTesting(field, counted.slot);
    auto raw = std::make_shared<FieldData<Json>>(DataType::JSON, true);
    raw->FillFieldData(MakeNullableJsonArray(documents, validity));
    auto manager = storage::RemoteChunkManagerSingleton::GetInstance()
                       .GetRemoteChunkManager();
    segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
        1912, 2912, 3912, field.get(), {raw}, manager));
    auto snapshot = segment->CaptureReadSnapshot();
    auto context = std::make_shared<reader::ReadContext>();
    using V = proto::plan::GenericValue;
    auto integer = [](int64_t n) {
        V v;
        v.set_int64_val(n);
        return v;
    };
    auto floating = [](double n) {
        V v;
        v.set_float_val(n);
        return v;
    };
    V text, flag, nested, empty;
    text.set_string_val("x");
    flag.set_bool_val(true);
    *nested.mutable_array_val()->add_array() = integer(1);
    *nested.mutable_array_val()->add_array() = text;
    empty.mutable_array_val();
    const std::vector<std::vector<V>> terms{{integer(1)},
                                            {floating(1)},
                                            {flag},
                                            {text},
                                            {nested},
                                            {empty},
                                            {integer(9007199254740993)},
                                            {floating(0x1p53)},
                                            {integer(INT64_MAX)},
                                            {integer(1), integer(1)},
                                            {integer(1), text, flag, nested},
                                            {integer(9007199254740993), text}};
    std::vector<expr::TypedExprPtr> predicates;
    for (const auto& path : {"a", "rare", "absent", "k/a~b"}) {
        expr::ColumnInfo column(field, DataType::JSON, {path}, true);
        predicates.push_back(std::make_shared<expr::ExistsExpr>(column));
        for (auto op : {proto::plan::Equal,
                        proto::plan::NotEqual,
                        proto::plan::LessThan,
                        proto::plan::LessEqual,
                        proto::plan::GreaterThan,
                        proto::plan::GreaterEqual}) {
            for (const auto& bound : {integer(-1),
                                      integer(0),
                                      integer(2),
                                      floating(2.5),
                                      integer(INT64_MAX)}) {
                auto length =
                    std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
                        column,
                        op,
                        proto::plan::ArrayLength,
                        bound,
                        integer(0));
                predicates.push_back(length);
                predicates.push_back(std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, length));
            }
        }

        for (const auto& values : terms) {
            const bool same_type =
                std::all_of(values.begin(), values.end(), [&](const auto& v) {
                    return v.val_case() == values.front().val_case();
                });
            for (auto op : {proto::plan::JSONContainsExpr_JSONOp_Contains,
                            proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
                            proto::plan::JSONContainsExpr_JSONOp_ContainsAll}) {
                auto root = std::make_shared<expr::JsonContainsExpr>(
                    column, op, same_type, values);
                predicates.push_back(root);
                predicates.push_back(std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, root));
            }
        }
    }
    predicates.push_back(std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(field, DataType::JSON, {"o"}, true)));
    predicates.push_back(std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(field, DataType::JSON, {"o", "hot"}, true)));
    for (const auto& path : {"n", "rare_n", "absent_n", "k/n~b"}) {
        for (auto operation : {proto::plan::Add,
                               proto::plan::Sub,
                               proto::plan::Mul,
                               proto::plan::Div,
                               proto::plan::Mod}) {
            for (auto comparison : {proto::plan::Equal,
                                    proto::plan::NotEqual,
                                    proto::plan::LessThan,
                                    proto::plan::LessEqual,
                                    proto::plan::GreaterThan,
                                    proto::plan::GreaterEqual}) {
                for (const auto& constants : std::vector<std::pair<V, V>>{
                         {integer(2), integer(3)},
                         {integer(INT64_MAX), integer(INT64_MAX)},
                         {floating(2.5), floating(3.5)},
                         {floating(-1.0), floating(1.0)}}) {
                    auto arithmetic =
                        std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
                            expr::ColumnInfo(
                                field, DataType::JSON, {path}, true),
                            comparison,
                            operation,
                            constants.second,
                            constants.first);
                    predicates.push_back(arithmetic);
                    predicates.push_back(
                        std::make_shared<expr::LogicalUnaryExpr>(
                            expr::LogicalUnaryExpr::OpType::LogicalNot,
                            arithmetic));
                }
            }
        }
    }
    const auto first_string = predicates.size();
    for (const auto& path : {"s", "rare_s", "missing_s", "k/s~b"}) {
        for (auto [op, pattern] :
             std::vector<std::pair<proto::plan::OpType, std::string>>{
                 {proto::plan::PrefixMatch, "北"},
                 {proto::plan::PostfixMatch, "京"},
                 {proto::plan::InnerMatch, "北京"},
                 {proto::plan::Match, "北_"},
                 {proto::plan::Match, "a\\%b"},
                 {proto::plan::RegexMatch, "北.京"},
                 {proto::plan::Match, "%"},
                 {proto::plan::InnerMatch, ""}}) {
            V value;
            value.set_string_val(pattern);
            auto match = std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(field, DataType::JSON, {path}, true),
                op,
                value);
            predicates.push_back(match);
            predicates.push_back(std::make_shared<expr::LogicalUnaryExpr>(
                expr::LogicalUnaryExpr::OpType::LogicalNot, match));
        }
    }
    auto compare = [](const ReadOnlyVectorView& actual,
                      const ReadOnlyVectorView& expected,
                      SelectionView rows) {
        rows.ForEachSelected([&](size_t row) {
            EXPECT_EQ(actual.IsValid(row), expected.IsValid(row)) << row;
            if (actual.IsValid(row) && expected.IsValid(row))
                EXPECT_EQ(actual.ValueAt<bool>(row),
                          expected.ValueAt<bool>(row))
                    << row;
        });
    };
    size_t p = 0;
    for (const auto& predicate : predicates) {
        SCOPED_TRACE(p++);
        auto indexed = exec::FilterBitsExecution::TryCreate(
            predicate, nullptr, snapshot, count, 3, context);
        auto original = exec::FilterBitsExecution::TryCreateWithBinding(
            predicate,
            nullptr,
            exec::access::MakeSealedReaderBinding(snapshot, count),
            count,
            3,
            context);
        ASSERT_TRUE(indexed && original);
        ASSERT_EQ(indexed->prepared().predicate_backends()[0],
                  physical::PredicateBackend::JsonStats);
        const bool pattern = p > first_string;
        ASSERT_EQ(indexed->prepared().predicate_routes()[0],
                  pattern ? physical::PredicateRoute::Refine
                          : physical::PredicateRoute::ExactIndex);
        ASSERT_EQ(indexed->prepared().granularity(),
                  pattern ? physical::ExecutionGranularity::Batch
                          : physical::ExecutionGranularity::WholeSegment);
        const auto offsets = exec::ReadBatchBinding::Offsets(
            {19, 0, 3, 0, 14, 12, 5, 2, 18, 9, 1});
        auto a = indexed->prepared().MakeExecutionBatch(offsets);
        auto b = original->prepared().MakeExecutionBatch(offsets);
        a->Eval(SelectionView::None(offsets.size()));
        if (p == 1)
            EXPECT_EQ(counted.translator->LoadCount(), 0);
        auto sparse = OwnedSelection::FromIndices(offsets.size(), {1, 3, 6});
        compare(a->Eval(sparse.view())[0],
                b->Eval(sparse.view())[0],
                sparse.view());
        compare(a->Eval(SelectionView::All(offsets.size()))[0],
                b->Eval(SelectionView::All(offsets.size()))[0],
                SelectionView::All(offsets.size()));
        const auto range = exec::ReadBatchBinding::Range(0, count);
        auto ar = indexed->prepared().MakeExecutionBatch(range);
        auto br = original->prepared().MakeExecutionBatch(range);
        compare(ar->Eval(SelectionView::All(count))[0],
                br->Eval(SelectionView::All(count))[0],
                SelectionView::All(count));
    }
    EXPECT_EQ(counted.translator->LoadCount(), 1);
    // Verify both storage branches were actually exercised.
    auto pin = SemiInlineGet(counted.slot->PinCells(nullptr, {0}));
    EXPECT_FALSE(pin->get_cell_of(0)
                     ->GetShreddingField("/a", index::JSONType::ARRAY)
                     .empty());
    EXPECT_TRUE(pin->get_cell_of(0)
                    ->GetShreddingField("/rare", index::JSONType::ARRAY)
                    .empty());
    EXPECT_FALSE(pin->get_cell_of(0)
                     ->GetShreddingField("/s", index::JSONType::STRING)
                     .empty());
    EXPECT_TRUE(pin->get_cell_of(0)
                    ->GetShreddingField("/rare_s", index::JSONType::STRING)
                    .empty());
    EXPECT_FALSE(pin->get_cell_of(0)
                     ->GetShreddingField("/n", index::JSONType::INT64)
                     .empty());
    EXPECT_FALSE(pin->get_cell_of(0)
                     ->GetShreddingField("/n", index::JSONType::DOUBLE)
                     .empty());
    EXPECT_TRUE(pin->get_cell_of(0)
                    ->GetShreddingField("/rare_n", index::JSONType::INT64)
                    .empty());
    // Real shredded/shared arrays, numeric object keys, sparse incremental
    // selection and duplicated offsets use the same exact kernel as Raw.
    for (const auto& path :
         std::vector<std::vector<std::string>>{{"a", "0"},
                                               {"a", "1"},
                                               {"a", "4", "1"},
                                               {"a", "0", "x"},
                                               {"a", "99"},
                                               {"rare", "0"},
                                               {"k/a~b", "0"},
                                               {"numeric_keys", "0"}}) {
        auto column = expr::ColumnInfo(field, DataType::JSON, path, true);
        std::vector<expr::TypedExprPtr> roots;
        for (const auto& value : {integer(1),
                                  integer(9007199254740993LL),
                                  floating(1),
                                  text,
                                  flag}) {
            roots.push_back(std::make_shared<expr::UnaryRangeFilterExpr>(
                column, proto::plan::Equal, value));
            roots.push_back(std::make_shared<expr::TermFilterExpr>(
                column, std::vector<V>{value}, false));
        }
        roots.push_back(std::make_shared<expr::BinaryRangeFilterExpr>(
            column, integer(0), integer(2), true, true));
        roots.push_back(std::make_shared<expr::JsonContainsExpr>(
            column,
            proto::plan::JSONContainsExpr_JSONOp_Contains,
            true,
            std::vector<V>{integer(1)}));
        roots.push_back(std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            column,
            proto::plan::GreaterThan,
            proto::plan::ArrayLength,
            integer(0),
            integer(0)));
        for (const auto& root : roots) {
            SCOPED_TRACE(root->ToString());
            auto indexed = exec::FilterBitsExecution::TryCreate(
                root, nullptr, snapshot, count, 3, context);
            auto raw = exec::FilterBitsExecution::TryCreateWithBinding(
                root,
                nullptr,
                exec::access::MakeSealedReaderBinding(snapshot, count),
                count,
                3,
                context);
            ASSERT_TRUE(indexed && raw);
            ASSERT_EQ(indexed->prepared().predicate_backends(),
                      std::vector{physical::PredicateBackend::JsonStats});
            auto offsets = exec::ReadBatchBinding::Offsets(
                {19, 0,  1,  0,  4,  5,  6,  7,  8, 9, 10,
                 11, 12, 13, 14, 15, 16, 17, 18, 3, 2});
            for (const auto& binding :
                 {offsets, exec::ReadBatchBinding::Range(0, count)}) {
                auto a = indexed->prepared().MakeExecutionBatch(binding);
                auto b = raw->prepared().MakeExecutionBatch(binding);
                auto sparse =
                    OwnedSelection::FromIndices(binding.size(), {0, 2, 3, 5});
                compare(a->Eval(sparse.view())[0],
                        b->Eval(sparse.view())[0],
                        sparse.view());
                compare(a->Eval(SelectionView::All(binding.size()))[0],
                        b->Eval(SelectionView::All(binding.size()))[0],
                        SelectionView::All(binding.size()));
            }
        }
    }
    {
        auto column = expr::ColumnInfo(field, DataType::JSON, {"a", "0"}, true);
        for (auto root : std::vector<expr::TypedExprPtr>{
                 std::make_shared<expr::TermFilterExpr>(
                     column, std::vector<V>{}, false),
                 std::make_shared<expr::JsonContainsExpr>(
                     column,
                     proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
                     true,
                     std::vector<V>{})}) {
            auto execution = exec::FilterBitsExecution::TryCreate(
                root, nullptr, snapshot, count, 3, context);
            ASSERT_TRUE(execution);
            EXPECT_TRUE(execution->prepared().predicate_routes().empty());
            auto values = execution->prepared()
                              .MakeExecutionBatch(
                                  exec::ReadBatchBinding::Offsets({19, 0, 19}))
                              ->Eval(SelectionView::All(3))[0];
            for (size_t row = 0; row < 3; ++row) {
                EXPECT_TRUE(values.IsValid(row));
                EXPECT_FALSE(values.ValueAt<bool>(row));
            }
        }
    }
    auto selected0 = OwnedSelection::FromIndices(3, {0});
    auto selected1 = OwnedSelection::FromIndices(3, {1});
    auto selected2 = OwnedSelection::FromIndices(3, {2});
    // Row-sensitive arithmetic uses stats but evaluates only selected positions.
    for (auto [operation, operand] :
         std::vector<std::pair<proto::plan::ArithOpType, V>>{
             {proto::plan::Div, integer(-1)},
             {proto::plan::Mod, integer(-1)},
             {proto::plan::Div, integer(0)},
             {proto::plan::Mod, floating(0)},
             {proto::plan::BitAnd, integer(1)},
             {proto::plan::BitOr, integer(1)},
             {proto::plan::BitXor, integer(1)},
             {proto::plan::Shr, integer(1)},
             {proto::plan::Shl, integer(1)}}) {
        auto root = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(field, DataType::JSON, {"n"}, true),
            proto::plan::Equal,
            operation,
            operand.has_int64_val() ? integer(0) : floating(0),
            operand);
        physical::PhysicalPrepareOptions indexed_options;
        indexed_options.bind_index =
            exec::access::MakeSealedIndexBinding(snapshot, count, context);
        auto execution = exec::FilterBitsExecution::TryCreateWithBinding(
            root,
            nullptr,
            [](const auto&) -> std::shared_ptr<const reader::ColumnReader> {
                ADD_FAILURE()
                    << "numeric selected stats must not bind raw JSON";
                return nullptr;
            },
            count,
            3,
            context,
            indexed_options);
        ASSERT_TRUE(execution);
        EXPECT_EQ(execution->prepared().granularity(),
                  physical::ExecutionGranularity::Batch);
        ASSERT_EQ(execution->prepared().predicate_backends(),
                  std::vector{physical::PredicateBackend::JsonStats});
        auto batch = execution->prepared().MakeExecutionBatch(
            exec::ReadBatchBinding::Offsets({0, 4, 9}));
        EXPECT_NO_THROW(batch->Eval(SelectionView::None(3)));
        if (operation == proto::plan::Div || operation == proto::plan::Mod) {
            if (operand.has_int64_val() && operand.int64_val() == -1) {
                EXPECT_NO_THROW(batch->Eval(selected0.view()));
                EXPECT_THROW(batch->Eval(selected1.view()), SegcoreError);
            } else {
                EXPECT_THROW(batch->Eval(SelectionView::All(3)), SegcoreError);
            }
        } else {
            EXPECT_NO_THROW(batch->Eval(selected0.view()));
            EXPECT_THROW(batch->Eval(selected2.view()), SegcoreError);
        }
    }
    // Prove the route reduces actual raw requests, including duplicate offsets.
    physical::CompileOptions options;
    options.plan_indexes = true;
    auto compiled =
        physical::CompileExpressions({predicates[first_string]}, options);
    ASSERT_TRUE(compiled.supported());
    physical::PhysicalPrepareOptions physical_options;
    physical_options.bind_index =
        exec::access::MakeSealedIndexBinding(snapshot, count, context);
    auto bind = exec::access::MakeSealedReaderBinding(snapshot, count);
    std::vector<size_t> loaded_positions;
    auto prepared = physical::Prepare(
        compiled.plan,
        [&](const auto& dependency) {
            auto input =
                exec::access::PrepareReaderInput(bind(dependency), context);
            input.read_values = [load = input.read_values, &loaded_positions](
                                    const auto& binding, SelectionView rows) {
                rows.ForEachSelected(
                    [&](size_t row) { loaded_positions.push_back(row); });
                return load(binding, rows);
            };
            input.make_loaders = [factory = input.make_loaders,
                                  &loaded_positions](const auto& binding) {
                auto loaders = factory(binding);
                loaders.values = [load = loaders.values,
                                  &loaded_positions](SelectionView rows) {
                    rows.ForEachSelected(
                        [&](size_t row) { loaded_positions.push_back(row); });
                    return load(rows);
                };
                return loaders;
            };
            return input;
        },
        physical_options);
    auto refined = prepared.MakeExecutionBatch(
        exec::ReadBatchBinding::Offsets({2, 0, 9, 4, 2, 19}));
    auto refined_values = refined->Eval(SelectionView::All(6))[0];
    EXPECT_EQ(loaded_positions, (std::vector<size_t>{1, 2, 3, 5}));
    EXPECT_FALSE(refined_values.ValueAt<bool>(0));
    EXPECT_TRUE(refined_values.ValueAt<bool>(1));
    EXPECT_TRUE(refined_values.IsValid(2));  // Empty string, not NULL.
    EXPECT_FALSE(refined_values.ValueAt<bool>(2));
    EXPECT_FALSE(refined_values.IsValid(3));  // Wrong type.
    EXPECT_FALSE(refined_values.IsValid(5));  // SQL NULL.
    // Invalid patterns remain lazy barriers on the stats + refine path.
    for (auto [op, pattern, code] :
         std::vector<std::tuple<proto::plan::OpType, std::string, ErrorCode>>{
             {proto::plan::Match, "abc\\", ExprInvalid},
             {proto::plan::RegexMatch, "[", InvalidParameter}}) {
        V value;
        value.set_string_val(pattern);
        auto bad = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(field, DataType::JSON, {"s"}, true), op, value);
        auto no = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(field, DataType::JSON, {"a"}, true),
            proto::plan::LessThan,
            proto::plan::ArrayLength,
            integer(0),
            integer(0));
        for (bool bad_first : {false, true}) {
            auto root = std::make_shared<expr::LogicalBinaryExpr>(
                expr::LogicalBinaryExpr::OpType::And,
                bad_first ? expr::TypedExprPtr(bad) : expr::TypedExprPtr(no),
                bad_first ? expr::TypedExprPtr(no) : expr::TypedExprPtr(bad));
            auto execution = exec::FilterBitsExecution::TryCreate(
                root, nullptr, snapshot, count, 3, context);
            ASSERT_TRUE(execution);
            auto batch = execution->prepared().MakeExecutionBatch(
                exec::ReadBatchBinding::Offsets({0, 0}));
            EXPECT_NO_THROW(batch->Eval(SelectionView::None(2)));
            if (!bad_first) {
                auto result = batch->Eval(SelectionView::All(2))[0];
                EXPECT_TRUE(result.IsValid(0));
                EXPECT_FALSE(result.ValueAt<bool>(0));
            } else {
                try {
                    batch->Eval(SelectionView::All(2));
                    FAIL() << "pattern must throw";
                } catch (const SegcoreError& error) {
                    EXPECT_EQ(error.get_error_code(), code);
                }
            }
        }
    }
    // A failed load or cancellation must not publish a cached predicate.
    reader::TypedIndexQuery contains_query{};
    contains_query.op = reader::ScalarIndexOp::ContainsAny;
    contains_query.type = DataType::ARRAY;
    contains_query.pointer = "/a";
    contains_query.terms = {integer(1)};
    int loads = 0;
    auto retry_reader = std::make_shared<reader::JsonStatsReader>(
        [&](const reader::ReadContext&) {
            if (++loads == 1)
                ThrowInfo(FileReadFailed, "injected stats load failure");
            return std::shared_ptr<index::JsonKeyStats>(pin,
                                                        pin->get_cell_of(0));
        },
        count,
        reader::JsonStatsQuery{"/a", proto::plan::Equal, 0, contains_query});
    exec::predicate::IndexNode retry(retry_reader, context);
    auto binding = exec::ReadBatchBinding::Offsets({19, 0, 3, 0});
    retry.Eval(binding, SelectionView::None(4));
    EXPECT_EQ(loads, 0);
    try {
        retry.Eval(binding, SelectionView::All(4));
        FAIL() << "expected stats source failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FileReadFailed);
    }
    auto retried = retry.Eval(binding, SelectionView::All(4));
    EXPECT_EQ(loads, 2);
    EXPECT_FALSE(retried.IsValid(0));
    EXPECT_TRUE(retried.ValueAt<bool>(1));
    EXPECT_FALSE(retried.ValueAt<bool>(2));
    EXPECT_TRUE(retried.ValueAt<bool>(3));
    retry.Eval(binding, SelectionView::All(4));
    EXPECT_EQ(loads, 2);
    auto cancelled_context = std::make_shared<reader::ReadContext>();
    int checkpoints = 0, cancel_at = 5;
    cancelled_context->checkpoint = [&] {
        if (++checkpoints == cancel_at)
            ThrowInfo(FollyCancel, "injected stats cancellation");
    };
    exec::predicate::IndexNode cancelled(retry_reader, cancelled_context);
    try {
        cancelled.Eval(binding, SelectionView::All(4));
        FAIL() << "expected stats cancellation";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), FollyCancel);
    }
    const int loads_after_cancel = loads;
    cancel_at = 0;
    compare(cancelled.Eval(binding, SelectionView::All(4)),
            retried,
            SelectionView::All(4));
    EXPECT_EQ(loads, loads_after_cancel + 1);
    segment->DropFieldData(field);
    snapshot = segment->CaptureReadSnapshot();
    for (size_t i = 0; i < predicates.size(); ++i) {
        auto no_raw = exec::FilterBitsExecution::TryCreate(
            predicates[i], nullptr, snapshot, count - 1, 3, context);
        if (i >= first_string) {
            EXPECT_FALSE(no_raw);
        } else {
            ASSERT_TRUE(no_raw);
            EXPECT_EQ(no_raw->GetOutput()->size(), count - 1);
        }
    }
    physical::PhysicalPrepareOptions disabled;
    disabled.bind_index =
        exec::access::MakeSealedIndexBinding(snapshot, count, context, false);
    EXPECT_FALSE(exec::FilterBitsExecution::TryCreateWithBinding(
        predicates.front(),
        nullptr,
        exec::access::MakeSealedReaderBinding(snapshot, count),
        count,
        3,
        context,
        disabled));
    for (const auto& path :
         std::vector<std::vector<std::string>>{{}, {"a", "0"}}) {
        auto unsupported = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(field, DataType::JSON, path, true));
        EXPECT_FALSE(exec::FilterBitsExecution::TryCreate(
            unsupported, nullptr, snapshot, count, 3, context));
    }
    // Empty contains is a constant even on missing/NULL documents and needs
    // neither the JSON payload nor stats.
    auto empty_contains = std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(field, DataType::JSON, {"a"}, true),
        proto::plan::JSONContainsExpr_JSONOp_ContainsAll,
        true,
        std::vector<V>{});
    auto constant = exec::FilterBitsExecution::TryCreateWithBinding(
        empty_contains, nullptr, {}, count, 3, context, disabled);
    ASSERT_TRUE(constant);
    auto result = ReadOnlyVectorView::CopyOf(constant->GetOutput()->child(0));
    for (int64_t row = 0; row < count; ++row)
        EXPECT_FALSE(result.ValueAt<bool>(row));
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

TEST(JsonContainsByStatsTest, GroupByReaderRetainsEmptyStringRawFallback) {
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
    EXPECT_FALSE(reader->Get(0).has_value());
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
    f.segment = segcore::CreateSealedSegment(f.schema);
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

class JsonStatsExistsOrderTest : public ::testing::TestWithParam<bool> {};

TEST_P(JsonStatsExistsOrderTest, ResolvedParentSkipsRemainingColumns) {
    DisableExprCache disable_cache;
    milvus::test::ExprBatchSizeGuard batch_size(7);
    constexpr int64_t n =
        17;  // Exercise a partial bitmap word and final batch.
    const bool array_first = GetParam();
    const std::string scalar_key = array_first ? "z" : "a";
    enum LastRow { Scalar, ComplementaryScalars, Array, Shared, Empty };
    for (auto last_row : {Scalar, ComplementaryScalars, Array, Shared, Empty}) {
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
                } else if (last_row == Shared) {
                    parent["c"] = 1;
                }
            }
            // Resolved rows can have NULL array entries too. Skipping their
            // cells must not read validity or erase the scalar's true result.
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
            EXPECT_EQ(bool(result[i]), i != n - 1 || last_row != Empty) << i;
            EXPECT_EQ(bool(result[i]),
                      Json(simdjson::padded_string(rows[i])).exist("/parent"))
                << i;
        }
        const bool scalars_resolve =
            last_row == Scalar || last_row == ComplementaryScalars;
        EXPECT_EQ(array_b->array_scans, scalars_resolve ? 0 : 1);
        EXPECT_EQ(array_d->array_scans,
                  scalars_resolve || last_row == Array ? 0 : 1);
        EXPECT_EQ(shared->shared_reads == 0,
                  scalars_resolve || last_row == Array);
        EXPECT_EQ(
            array_b->pinned_chunks,
            scalars_resolve ? std::vector<int64_t>{} : std::vector<int64_t>{2});
        EXPECT_EQ(array_d->pinned_chunks,
                  scalars_resolve || last_row == Array
                      ? std::vector<int64_t>{}
                      : std::vector<int64_t>{2});
    }
}

INSTANTIATE_TEST_SUITE_P(JsonStatsFieldNameOrder,
                         JsonStatsExistsOrderTest,
                         ::testing::Bool());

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
        {R"({"parent":{"a":[]}})", false, false},
        {R"({"parent":{"a":[null]}})", false, false},
        {R"({"parent":{"a":[null,null]}})", false, false},
        {R"({"parent":{"a":[[]]}})", false, false},
        {R"({"parent":{"a":[{}, {"x":null}]}})", false, false},
        {R"({"parent":{"a":[null,[],{}]}})", false, false},
        {R"({"parent":{"a":[{"x":[null,{}]}]}})", false, false},
        {R"({"parent":{"a":[0]}})", true, true},
        {R"({"parent":{"a":[false]}})", true, true},
        {R"({"parent":{"a":[""]}})", true, true},
        {R"({"parent":{"a":[null,[],{"x":1}]}})", true, true},
        {R"({"parent":{"a":null}})", false, false},
        {R"({"parent":{"a":{}}})", false, false},
        {R"({"parent":{}})", false, false},
        {R"({"parent":null})", false, false},
        {R"({"parent2":{"a":[1]}})", false, false},
        {R"({"parent":{"a":0}})", true, true},
        {R"({"parent":{"a":false}})", true, true},
        {R"({"parent":{"a":"value"}})", true, true},
        // Shared empty siblings must not erase a shredded nonempty child.
        {R"({"parent":{"a":[1],"empty":null}})", true, true},
        {R"({"parent":{"a":[1],"empty":{}}})", true, true},
        // A shared nonempty sibling makes the parent exist, not the array.
        {R"({"parent":{"a":[],"other":1}})", false, true},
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
        segment->DropFieldData(field);
        ASSERT_FALSE(segment->HasFieldData(field));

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
