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
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <simdjson.h>
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <future>
#include <filesystem>
#include <thread>
#include <folly/ScopeGuard.h>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "bitset/bitset.h"
#include "bitset/detail/element_vectorized.h"
#include "cachinglayer/Manager.h"
#include "cachinglayer/Translator.h"
#include "common/ChunkWriter.h"
#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/Json.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "exec/expression/BinaryRangeExpr.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/ExistsExpr.h"
#include "exec/expression/JsonContainsExpr.h"
#include "index/IndexFactory.h"
#include "index/JsonScalarIndexWrapper.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "exec/expression/ExprCacheFlight.h"
#include "index/Meta.h"
#include "exec/expression/TermExpr.h"
#include "exec/expression/UnaryExpr.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "index/IndexStats.h"
#include "index/json_stats/JsonKeyStats.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/metadata.h"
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
#include "test_utils/GenExprProto.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::index;

class JsonStatsProjectionTestAccessor {
 public:
    static std::shared_ptr<ChunkedColumnInterface>&
    ShreddingColumn(JsonKeyStats& stats, const std::string& field_name) {
        return stats.shredding_columns_.at(field_name);
    }

    static void
    SetShreddingColumn(JsonKeyStats& stats,
                       const std::string& name,
                       std::shared_ptr<ChunkedColumnInterface> column) {
        stats.shredding_columns_[name] = std::move(column);
    }

    static std::shared_ptr<ChunkedColumnInterface>&
    SharedColumn(JsonKeyStats& stats) {
        return stats.shared_column_;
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
                         std::shared_ptr<ChunkedColumnInterface> source)
        : ChunkedVariableColumn<std::string>(std::move(slot), meta),
          source_(std::move(source)) {
    }

    void
    BulkRawBsonAt(OpContext* ctx,
                  std::function<void(BsonView, uint32_t, uint32_t)> fn,
                  const uint32_t* rows,
                  const uint32_t* offsets,
                  int64_t count) const override {
        ++shared_reads;
        source_->BulkRawBsonAt(ctx, std::move(fn), rows, offsets, count);
    }

    mutable int64_t shared_reads = 0;

 private:
    std::shared_ptr<ChunkedColumnInterface> source_;
};

// Record payload and validity reads through the 3.0 chunk interfaces.
class CountingExistsArrayColumn : public ChunkedVariableColumn<std::string> {
 public:
    using ChunkedVariableColumn<std::string>::ChunkedVariableColumn;

    PinWrapper<Chunk*>
    GetChunk(OpContext* ctx, int64_t chunk_id) const override {
        if (fail_pin) {
            throw std::runtime_error("resolved chunk must not be read");
        }
        pinned_chunks.push_back(chunk_id);
        return ChunkedVariableColumn<std::string>::GetChunk(ctx, chunk_id);
    }

    PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
    StringViews(OpContext* ctx,
                int64_t chunk_id,
                std::optional<std::pair<int64_t, int64_t>> range =
                    std::nullopt) const override {
        if (fail_pin) {
            throw std::runtime_error("resolved chunk must not be read");
        }
        pinned_chunks.push_back(chunk_id);
        ++array_reads;
        return ChunkedVariableColumn<std::string>::StringViews(
            ctx, chunk_id, range);
    }

    mutable std::vector<int64_t> pinned_chunks;
    mutable int64_t array_reads = 0;
    bool fail_pin = false;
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
        return JsonStatsTranslator::get_cells(ctx, cids);
    }

    int64_t
    LoadCount() const {
        return load_count_.load(std::memory_order_relaxed);
    }

 private:
    std::atomic<int64_t> load_count_{0};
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
                    size_t max_batch_bytes = kJsonStatsMaxBatchBytes,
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

    storage::StorageConfig storage_config;
    storage_config.storage_type = "local";
    storage_config.root_path = root_path;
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
        /*json_stats_write_batch_size=*/81920,
        TANTIVY_INDEX_LATEST_VERSION,
        max_batch_bytes);
    builder->Build(build_config);

    auto create_index_result = builder->Upload(build_config);
    auto index_files = create_index_result->GetIndexFiles();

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
    const CountingJsonStatsTranslator* translator;  // Owned by slot.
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
    struct InspectableUnaryExpr : exec::PhyUnaryRangeFilterExpr {
        using exec::PhyUnaryRangeFilterExpr::PhyUnaryRangeFilterExpr;

        exec::ExprExecPath
        GetExecPath() const {
            return exec_path_;
        }
    };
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
    auto field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, false);
    field->FillFieldData(MakeNullableJsonArray(rows, {0xff}));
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
            InspectableUnaryExpr phy({},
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
class ShreddedOnlyGroupBySegment : public segcore::ChunkedSegmentSealedImpl {
 public:
    ShreddedOnlyGroupBySegment(SchemaPtr schema,
                               std::shared_ptr<JsonKeyStats> stats)
        : ChunkedSegmentSealedImpl(schema,
                                   empty_index_meta,
                                   segcore::SegcoreConfig::default_config(),
                                   66),
          stats_(std::move(stats)) {
    }

    bool
    HasFieldData(FieldId) const override {
        return true;
    }

    int64_t
    get_row_count() const override {
        return stats_->Count();
    }

    std::shared_ptr<JsonKeyStats>
    GetJsonStats(milvus::OpContext*, FieldId) const override {
        return stats_;
    }

    std::pair<int64_t, int64_t>
    get_chunk_by_offset(FieldId,
                        int64_t,
                        milvus::OpContext* = nullptr) const override {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "valid shredded group-by must not access raw JSON");
    }

 private:
    std::shared_ptr<JsonKeyStats> stats_;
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
    ShreddedOnlyGroupBySegment segment(schema, std::move(stats));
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
    ASSERT_TRUE(reader->Get(nullptr, 0).has_value());
    EXPECT_EQ(std::get<std::string>(*reader->Get(nullptr, 0)), "");
    ASSERT_TRUE(reader->Get(nullptr, 1).has_value());
    EXPECT_EQ(std::get<std::string>(*reader->Get(nullptr, 1)), "value");
    EXPECT_FALSE(reader->Get(nullptr, 2).has_value());
    EXPECT_FALSE(reader->Get(nullptr, 3).has_value());
    Json raw{simdjson::padded_string(documents[0])};
    EXPECT_EQ(raw.at<std::string_view>("/s").value(), "");
}

namespace {

class UnaryExecPathProbe : public exec::PhyUnaryRangeFilterExpr {
 public:
    using exec::PhyUnaryRangeFilterExpr::PhyUnaryRangeFilterExpr;
    exec::ExprExecPath
    Path() {
        EnsureExecPathDetermined();
        return exec_path_;
    }
};

class TermExecPathProbe : public exec::PhyTermFilterExpr {
 public:
    using exec::PhyTermFilterExpr::PhyTermFilterExpr;
    exec::ExprExecPath
    Path() {
        EnsureExecPathDetermined();
        return exec_path_;
    }
};

template <typename Phy>
class ExecPathProbe : public Phy {
 public:
    using Phy::Phy;
    exec::ExprExecPath
    Path() {
        this->EnsureExecPathDetermined();
        return this->exec_path_;
    }
};

std::string
NextExecPathCacheKey() {
    static std::atomic<int64_t> seq{0};
    return fmt::format("json_stats_exec_path_{}", seq++);
}

// Build an INVERTED JSON path index with a double-valued cast ("DOUBLE" or
// "ARRAY_DOUBLE") over `json_field` and load it into `segment` for `path`.
void
LoadJsonDoublePathIndex(
    segcore::SegmentSealed& segment,
    FieldId json_fid,
    const std::shared_ptr<FieldData<milvus::Json>>& json_field,
    const std::string& path,
    const std::string& cast = "DOUBLE") {
    auto file_manager_ctx = storage::FileManagerContext();
    file_manager_ctx.fieldDataMeta.field_schema.set_data_type(
        milvus::proto::schema::JSON);
    file_manager_ctx.fieldDataMeta.field_schema.set_fieldid(json_fid.get());
    file_manager_ctx.fieldDataMeta.field_id = json_fid.get();
    auto cast_type = JsonCastType::FromString(cast);
    auto inv_index = index::IndexFactory::GetInstance().CreateJsonIndex(
        index::CreateIndexInfo{
            .index_type = index::INVERTED_INDEX_TYPE,
            .json_cast_type = cast_type,
            .json_path = path,
        },
        file_manager_ctx);
    auto json_index = std::unique_ptr<index::JsonInvertedIndex<double>>(
        static_cast<index::JsonInvertedIndex<double>*>(inv_index.release()));
    json_index->BuildWithFieldData({json_field});
    json_index->finish();
    json_index->create_reader(milvus::index::SetBitsetSealed);

    segcore::LoadIndexInfo load_index_info;
    load_index_info.field_id = json_fid.get();
    load_index_info.field_type = DataType::JSON;
    load_index_info.index_params = {{JSON_PATH, path},
                                    {JSON_CAST_TYPE, cast_type.ToString()}};
    load_index_info.cache_index =
        CreateTestCacheIndex(NextExecPathCacheKey(), std::move(json_index));
    segment.LoadIndex(load_index_info);
}

// A sealed segment over `rows` with raw JSON loaded and, when `with_stats`,
// JSON shredding stats attached.
struct ExecPathFixture {
    SchemaPtr schema;
    FieldId json_fid;
    std::unique_ptr<segcore::SegmentSealed> segment;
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
    std::vector<milvus::Json> jsons;
    jsons.reserve(rows.size());
    for (const auto& row : rows) {
        jsons.emplace_back(simdjson::padded_string(row));
    }
    f.json_field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, false);
    f.json_field->add_json_data(jsons);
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

void
ExpectRows(const BitsetType& result,
           const std::function<bool(int64_t)>& expected,
           const std::string& what) {
    for (int64_t i = 0; i < static_cast<int64_t>(result.size()); ++i) {
        EXPECT_EQ(bool(result[i]), expected(i)) << what << " row " << i;
    }
}

proto::plan::GenericValue
Int64Value(int64_t v) {
    proto::plan::GenericValue value;
    value.set_int64_val(v);
    return value;
}

}  // namespace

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

    std::vector<milvus::Json> jsons;
    jsons.reserve(N);
    for (const auto& s : json_raw_data) {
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
        UnaryExecPathProbe phy(
            {}, unary_expr, "unary-probe", nullptr, segment.get(), N, N, 0);
        return phy.Path();
    };
    const auto term_path = [&]() {
        TermExecPathProbe phy({},
                              term_expr,
                              "term-probe",
                              nullptr,
                              segment.get(),
                              N,
                              MAX_TIMESTAMP,
                              N,
                              0);
        return phy.Path();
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
    LoadJsonDoublePathIndex(*segment, json_fid, json_field, "/b");
    EXPECT_EQ(unary_path(), exec::ExprExecPath::JsonStats);
    EXPECT_EQ(term_path(), exec::ExprExecPath::JsonStats);

    // A path index on "/a" is preferred over the shredded scan.
    LoadJsonDoublePathIndex(*segment, json_fid, json_field, "/a");
    EXPECT_EQ(unary_path(), exec::ExprExecPath::ScalarIndex);
    EXPECT_EQ(term_path(), exec::ExprExecPath::ScalarIndex);
    check(evaluate(unary_expr), evaluate(term_expr));

    // The DOUBLE cast does not accept a string operand: no index is pinned
    // and the predicate falls back to the shredded scan, not to a raw scan.
    proto::plan::GenericValue three_str;
    three_str.set_string_val("3");
    auto string_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(
            json_fid, DataType::JSON, std::vector<std::string>{"a"}),
        proto::plan::OpType::Equal,
        three_str,
        std::vector<proto::plan::GenericValue>{});
    UnaryExecPathProbe string_phy(
        {}, string_expr, "string-probe", nullptr, segment.get(), N, N, 0);
    EXPECT_EQ(string_phy.Path(), exec::ExprExecPath::JsonStats);
}

// A typed ARRAY_* JSON path index (INVERTED on this branch) records missing,
// null and non-array targets as valid empty arrays. While JSON stats can
// serve JSON_CONTAINS, it must keep the exact shredded kernel so that NOT
// JSON_CONTAINS leaves those rows UNKNOWN.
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
    auto f = MakeExecPathFixture(rows, true, 1430);
    LoadJsonDoublePathIndex(
        *f.segment, f.json_fid, f.json_field, "/tags", "ARRAY_DOUBLE");

    auto contains = std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(f.json_fid, DataType::JSON, {"tags"}),
        proto::plan::JSONContainsExpr_JSONOp_Contains,
        true,
        std::vector<proto::plan::GenericValue>{Int64Value(1)});
    ExecPathProbe<exec::PhyJsonContainsFilterExpr> phy(
        {}, contains, "contains-probe", nullptr, f.segment.get(), f.n, f.n, 0);
    EXPECT_EQ(phy.Path(), exec::ExprExecPath::ScalarIndex);
    ExpectRows(
        EvaluateFilter(contains, f),
        [](int64_t i) { return i % 5 == 0; },
        "contains(tags, 1)");

    // An int64 literal the DOUBLE index cannot represent exactly is rejected
    // after the pin; the RawData outcome then falls back to JsonStats.
    auto unsafe = std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(f.json_fid, DataType::JSON, {"tags"}),
        proto::plan::JSONContainsExpr_JSONOp_Contains,
        true,
        std::vector<proto::plan::GenericValue>{Int64Value(9007199254740993)});
    ExecPathProbe<exec::PhyJsonContainsFilterExpr> unsafe_phy(
        {}, unsafe, "contains-probe", nullptr, f.segment.get(), f.n, f.n, 0);
    EXPECT_EQ(unsafe_phy.Path(), exec::ExprExecPath::JsonStats);
}

TEST(JsonStatsExistsTest, ResolvedCellsNeverPinPayloadOrValidity) {
    const int64_t first_rows = DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE + 3;
    const int64_t rows = first_rows + 5 + 7;
    for (bool nullable : {false, true}) {
        for (int mode : {0, 1, 2, 3}) {
            SCOPED_TRACE(testing::Message()
                         << "nullable=" << nullable << " mode=" << mode);
            const auto ValidRow = [](int64_t row) { return row % 7 != 1; };
            arrow::BinaryBuilder builder;
            for (int64_t row = 0; row < rows; ++row) {
                ASSERT_TRUE((nullable && !ValidRow(row)
                                 ? builder.AppendNull()
                                 : builder.Append("payload"))
                                .ok());
            }
            std::shared_ptr<arrow::Array> values;
            ASSERT_TRUE(builder.Finish(&values).ok());
            FieldMeta meta(FieldName("test_path"),
                           FieldId(101),
                           DataType::STRING,
                           nullable,
                           std::nullopt);
            const std::vector<int64_t> chunk_rows{first_rows, 5, 7};
            std::vector<std::unique_ptr<Chunk>> chunks;
            int64_t offset = 0;
            for (auto count : chunk_rows) {
                chunks.push_back(
                    create_chunk(meta, {values->Slice(offset, count)}, false));
                offset += count;
            }
            auto slot =
                cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
                    std::make_unique<TestChunkTranslator>(
                        chunk_rows,
                        fmt::format("exists_executor_{}_{}", nullable, mode),
                        std::move(chunks)),
                    nullptr);
            auto column = std::make_shared<CountingExistsArrayColumn>(
                std::move(slot), meta);
            storage::FileManagerContext ctx;
            ctx.fieldDataMeta = {1, 2, 3, 101, {}};
            ctx.fieldDataMeta.field_schema.set_data_type(
                proto::schema::DataType::JSON);
            ctx.indexMeta = {3, 101, 5559430, 1};
            auto stats = std::make_unique<JsonKeyStats>(ctx, /*is_load=*/true);
            JsonStatsProjectionTestAccessor::SetShreddingColumn(
                *stats, "test_path", column);
            // 0: none resolved, 1: all resolved, 2/3: a single unresolved
            // valid/invalid row in the middle cell. Both end cells can skip.
            TargetBitmap resolved(rows, mode != 0);
            if (mode >= 2) {
                int64_t unresolved = first_rows;
                while (ValidRow(unresolved) != (mode == 2)) {
                    ++unresolved;
                }
                ASSERT_LT(unresolved, first_rows + 5);
                resolved[unresolved] = false;
            }
            auto original = resolved.clone();
            TargetBitmap result(rows, false), valid(rows, true);
            int64_t parsed_rows = 0;
            auto predicate = [&](const std::string_view* data,
                                 ValidityView validity,
                                 int64_t size,
                                 TargetBitmapView res,
                                 TargetBitmapView valid_res,
                                 TargetBitmapView resolved_rows) {
                EXPECT_LE(size, DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE);
                auto resolved_batch = resolved_rows.view(res.offset(), size);
                for (int64_t i = 0; i < size; ++i) {
                    if (resolved_batch[i]) {
                        continue;
                    }
                    valid_res[i] = !validity || validity[i];
                    if (!valid_res[i]) {
                        continue;
                    }
                    ++parsed_rows;
                    res[i] = data[i] == "payload";
                }
            };
            column->fail_pin = mode == 1;
            EXPECT_EQ(
                stats->ExecutorForUnresolvedShreddingData<std::string_view>(
                    nullptr,
                    "test_path",
                    predicate,
                    TargetBitmapView(result),
                    TargetBitmapView(valid),
                    TargetBitmapView(resolved)),
                rows);
            const auto& pins = column->pinned_chunks;
            if (mode == 1) {
                EXPECT_TRUE(pins.empty());
            } else if (mode >= 2) {
                EXPECT_EQ(pins, (std::vector<int64_t>{1}));
                EXPECT_EQ(parsed_rows, mode == 2 || !nullable ? 1 : 0);
            } else {
                EXPECT_NE(std::find(pins.begin(), pins.end(), 0), pins.end());
                EXPECT_NE(std::find(pins.begin(), pins.end(), 1), pins.end());
                EXPECT_NE(std::find(pins.begin(), pins.end(), 2), pins.end());
            }
            for (int64_t i = 0; i < rows; ++i) {
                EXPECT_EQ(resolved[i], original[i]);
                EXPECT_EQ(result[i],
                          !resolved[i] && (!nullable || ValidRow(i)));
                EXPECT_EQ(valid[i], resolved[i] || !nullable || ValidRow(i));
            }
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
        auto wrap = [&](std::shared_ptr<ChunkedColumnInterface>& column) {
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
            column->Prepare(nullptr);
            arrow::BinaryBuilder binary;
            for (int64_t chunk_id = 0; chunk_id < column->num_chunks();
                 ++chunk_id) {
                auto pinned = column->StringViews(nullptr, chunk_id);
                const auto& [data, validity] = pinned.get();
                for (int64_t i = 0; i < column->chunk_row_nums(chunk_id); ++i) {
                    if (validity && !validity[i]) {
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
        auto field = std::make_shared<FieldData<Json>>(DataType::JSON, false);
        arrow::BinaryBuilder field_builder;
        for (const auto& row : rows) {
            ASSERT_TRUE(field_builder.Append(row).ok());
        }
        std::shared_ptr<arrow::Array> field_values;
        ASSERT_TRUE(field_builder.Finish(&field_values).ok());
        field->FillFieldData(field_values);
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        segment->LoadFieldData(PrepareSingleFieldInsertBinlog(
            55594, 55594, id, fid.get(), {field}, cm));

        auto exists = std::make_shared<expr::ExistsExpr>(
            expr::ColumnInfo(fid, DataType::JSON, {"parent"}));
        ExecPathProbe<exec::PhyExistsFilterExpr> probe(
            {}, exists, "exists-probe", nullptr, segment.get(), n, n, 0);
        ASSERT_EQ(probe.Path(), exec::ExprExecPath::JsonStats);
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
        EXPECT_EQ(array_b->array_reads, scalars_resolve ? 0 : 1);
        EXPECT_EQ(array_d->array_reads,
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
                                         kJsonStatsMaxBatchBytes,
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
                        // This fixture has JSON stats and raw data only;
                        // only the stats path can evaluate all rows at once.
                        ASSERT_EQ(physical->CanExecuteAllAtOnce(), use_stats);
                        ASSERT_FALSE(physical->UseIndexCursor());
                    }
                    exec::EvalCtx eval_context(&exec_context);
                    size_t seen = 0;
                    while (seen < rows.size()) {
                        VectorPtr result;
                        compiled[0]->Eval(eval_context, result);
                        ASSERT_NE(result, nullptr);
                        auto column =
                            std::dynamic_pointer_cast<ColumnVector>(result);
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

TEST(JsonStatsExecPathTest, CachedOutputsKeepLeaseWithoutChangingBatches) {
    using namespace exec;
    auto& manager = ExprResCacheManager::Instance();
    const auto directory =
        std::filesystem::temp_directory_path() / NextExecPathCacheKey();
    auto cleanup = folly::makeGuard([&] {
        manager.Clear();
        ExprResCacheManager::SetEnabled(false);
        std::filesystem::remove_all(directory);
    });
    const std::vector<std::string> documents{R"({"n":1,"tags":[1,2]})",
                                             R"({"n":2,"tags":[2]})",
                                             R"({"n":3,"tags":[3]})",
                                             R"({"other":0})",
                                             R"({"n":null,"tags":null})",
                                             R"({"n":6,"tags":1})",
                                             R"({"n":7,"tags":[]})",
                                             R"({"n":8,"tags":[1]})"};
    milvus::test::ExprBatchSizeGuard batches(3);
    constexpr int64_t pair_bytes = 16;
    for (bool indexed_exists : {false, true}) {
        SCOPED_TRACE(indexed_exists);
        auto fixture = MakeExecPathFixture(
            documents, !indexed_exists, indexed_exists ? 1490 : 1480);
        if (indexed_exists) {
            LoadJsonDoublePathIndex(
                *fixture.segment, fixture.json_fid, fixture.json_field, "/n");
        }
        fixture.segment->DropFieldData(fixture.json_fid);
        const expr::ColumnInfo number(fixture.json_fid, DataType::JSON, {"n"});
        std::vector<expr::TypedExprPtr> predicates{
            std::make_shared<expr::ExistsExpr>(number)};
        if (!indexed_exists) {
            predicates.push_back(std::make_shared<expr::UnaryRangeFilterExpr>(
                number,
                proto::plan::OpType::GreaterThan,
                Int64Value(2),
                std::vector<proto::plan::GenericValue>{}));
            predicates.push_back(std::make_shared<expr::BinaryRangeFilterExpr>(
                number, Int64Value(2), Int64Value(7), true, false));
            predicates.push_back(std::make_shared<expr::TermFilterExpr>(
                number,
                std::vector<proto::plan::GenericValue>{Int64Value(1),
                                                       Int64Value(7)},
                false));
            for (auto op : {proto::plan::JSONContainsExpr_JSONOp_Contains,
                            proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
                            proto::plan::JSONContainsExpr_JSONOp_ContainsAll}) {
                predicates.push_back(std::make_shared<expr::JsonContainsExpr>(
                    expr::ColumnInfo(
                        fixture.json_fid, DataType::JSON, {"tags"}),
                    op,
                    true,
                    std::vector<proto::plan::GenericValue>{Int64Value(1)}));
            }
        }
        for (auto mode : {CacheMode::Memory, CacheMode::Disk}) {
            SCOPED_TRACE(static_cast<int>(mode));
            for (size_t p = 0; p < predicates.size(); ++p) {
                SCOPED_TRACE(p);
                ExprResCacheManager::SetEnabled(false);
                manager.Clear();
                CacheConfig config;
                config.mode = mode;
                config.disk_base_path = directory.string();
                config.mem_min_eval_duration_us =
                    config.disk_min_eval_duration_us = 0;
                config.admission_threshold = 1;
                config.materialization_max_bytes = pair_bytes;
                ASSERT_TRUE(manager.SetConfig(config));
                const auto& logical = predicates[p];
                auto expected = milvus::test::EvalExprInBatches(
                    logical, fixture.segment.get(), fixture.n);
                ASSERT_EQ(expected.batch_sizes,
                          (std::vector<int64_t>{3, 3, 2}));
                ExprResCacheManager::SetEnabled(true);

                // Keep the actual columns after the evaluator/context dies;
                // combining them into a new bitmap would hide a lost lease.
                auto evaluate = [&](bool whole,
                                    std::vector<ColumnVectorPtr>& outputs) {
                    QueryContext query(DEAFULT_QUERY_ID,
                                       fixture.segment.get(),
                                       fixture.n,
                                       MAX_TIMESTAMP);
                    query.set_read_snapshot(
                        fixture.segment->CaptureReadSnapshot());
                    ExecContext exec(&query);
                    auto compiled =
                        CompileExpressions({logical}, &exec, {}, false);
                    if (whole)
                        compiled[0]->SetExecuteAllAtOnce();
                    EvalCtx context(&exec);
                    int64_t offset = 0;
                    while (offset < fixture.n) {
                        VectorPtr output;
                        compiled[0]->Eval(context, output);
                        auto column =
                            std::dynamic_pointer_cast<ColumnVector>(output);
                        ASSERT_NE(column, nullptr);
                        ASSERT_GT(column->size(), 0);
                        offset += column->size();
                        ASSERT_LE(offset, fixture.n);
                        outputs.push_back(std::move(column));
                    }
                    if (!whole) {
                        // Repeated EOF calls must not produce empty columns
                        // or touch the retained batch outputs.
                        for (int attempt = 0; attempt < 2; ++attempt) {
                            VectorPtr exhausted;
                            compiled[0]->Eval(context, exhausted);
                            EXPECT_EQ(exhausted, nullptr);
                        }
                    }
                };
                auto check = [&](const std::vector<ColumnVectorPtr>& outputs,
                                 const std::vector<int64_t>& sizes) {
                    ASSERT_EQ(outputs.size(), sizes.size());
                    TargetBitmapView expected_bits(
                        expected.result->GetRawData(), fixture.n);
                    TargetBitmapView expected_valid(
                        expected.result->GetValidRawData(), fixture.n);
                    size_t offset = 0;
                    for (size_t i = 0; i < outputs.size(); ++i) {
                        ASSERT_EQ(outputs[i]->size(), sizes[i]);
                        TargetBitmapView bits(outputs[i]->GetRawData(),
                                              sizes[i]);
                        TargetBitmapView valid(outputs[i]->GetValidRawData(),
                                               sizes[i]);
                        for (int64_t j = 0; j < sizes[i]; ++j, ++offset) {
                            EXPECT_EQ(bits[j], expected_bits[offset]) << offset;
                            EXPECT_EQ(valid[j], expected_valid[offset])
                                << offset;
                        }
                    }
                };

                // Cold evaluation populates the cache. Warm batches retain
                // copied slices, so the full materialization can be released.
                for (int attempt = 0; attempt < 2; ++attempt) {
                    std::vector<ColumnVectorPtr> outputs;
                    evaluate(false, outputs);
                    check(outputs, {3, 3, 2});
                    EXPECT_EQ(manager.GetEntryCount(), 1);
                    EXPECT_EQ(manager.GetMaterializationBytes(), 0);
                }
                std::vector<ColumnVectorPtr> outputs;
                evaluate(true, outputs);
                check(outputs, {fixture.n});
                EXPECT_EQ(manager.GetMaterializationBytes(), pair_bytes);
                EXPECT_FALSE(
                    manager.TryAcquireMaterialization(fixture.n).has_value());
                outputs.clear();
                EXPECT_EQ(manager.GetMaterializationBytes(), 0);
                EXPECT_TRUE(
                    manager.TryAcquireMaterialization(fixture.n).has_value());

                // Exercise the production task boundary too. Disable the
                // whole-filter cache so the leaf's moved output is returned.
                RowVectorPtr task_output;
                {
                    auto context =
                        std::make_shared<QueryContext>(DEAFULT_QUERY_ID,
                                                       fixture.segment.get(),
                                                       fixture.n,
                                                       MAX_TIMESTAMP);
                    context->set_read_snapshot(
                        fixture.segment->CaptureReadSnapshot());
                    context->set_enable_expr_cache(false);
                    context->set_enable_sub_expr_cache_write(true);
                    plan::PlanFragment fragment(
                        std::make_shared<plan::FilterBitsNode>(
                            DEFAULT_PLANNODE_ID, logical));
                    task_output = query::ExecPlanNodeVisitor::ExecuteTask(
                        fragment, context);
                }
                ASSERT_NE(task_output, nullptr);
                EXPECT_EQ(manager.GetMaterializationBytes(), pair_bytes);
                manager.Clear();
                EXPECT_EQ(manager.GetMaterializationBytes(), pair_bytes);
                auto column = std::dynamic_pointer_cast<ColumnVector>(
                    task_output->child(0));
                ASSERT_NE(column, nullptr);
                ASSERT_EQ(column->size(), fixture.n);
                TargetBitmapView filtered(column->GetRawData(), fixture.n);
                TargetBitmapView expected_bits(expected.result->GetRawData(),
                                               fixture.n);
                TargetBitmapView expected_valid(
                    expected.result->GetValidRawData(), fixture.n);
                for (int64_t i = 0; i < fixture.n; ++i)
                    EXPECT_EQ(filtered[i],
                              !(expected_bits[i] && expected_valid[i]))
                        << i;
                column.reset();
                task_output.reset();
                EXPECT_EQ(manager.GetMaterializationBytes(), 0);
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
                           std::shared_ptr<ChunkedColumnInterface> source)
        : ChunkedVariableColumn<Json>(std::move(slot), meta),
          source_(std::move(source)) {
    }

    PinWrapper<std::pair<std::vector<std::string_view>, FixedVector<bool>>>
    StringViewsByOffsets(OpContext* ctx,
                         int64_t chunk_id,
                         const FixedVector<int32_t>& offsets) const override {
        batch_sizes.push_back(offsets.size());
        const auto first_row = source_->GetNumRowsUntilChunk(chunk_id);
        for (size_t i = 0; i < offsets.size(); ++i) {
            rows.push_back(first_row + offsets[i]);
        }
        if (cancel_on_take != nullptr) {
            // Finish this read so the recheck loop observes cancellation
            // before starting the next raw batch.
            auto result =
                source_->StringViewsByOffsets(nullptr, chunk_id, offsets);
            cancel_on_take->requestCancellation();
            return result;
        }
        return source_->StringViewsByOffsets(ctx, chunk_id, offsets);
    }

    PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
    StringViews(
        OpContext* ctx,
        int64_t chunk_id,
        std::optional<std::pair<int64_t, int64_t>> offset_len) const override {
        ++scans;
        return source_->StringViews(ctx, chunk_id, offset_len);
    }

    mutable std::vector<int64_t> rows;
    mutable std::vector<int64_t> batch_sizes;
    mutable int64_t scans = 0;
    folly::CancellationSource* cancel_on_take = nullptr;

 private:
    std::shared_ptr<ChunkedColumnInterface> source_;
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
    HasIndex(FieldId field_id) const override {
        return source_->HasIndex(field_id);
    }

    std::shared_ptr<const SkipIndex>
    GetSkipIndex() const override {
        return source_->GetSkipIndex();
    }

    bool
    HasJsonIndex(FieldId field_id) const override {
        return source_->HasJsonIndex(field_id);
    }

    cachinglayer::PinWrapper<index::TextMatchIndex*>
    GetTextIndex(OpContext* op_ctx, FieldId field_id) const override {
        return source_->GetTextIndex(op_ctx, field_id);
    }

    const FieldMeta&
    GetFieldMeta(FieldId field_id) const override {
        return source_->GetFieldMeta(field_id);
    }

    cachinglayer::PinWrapper<index::NgramInvertedIndex*>
    GetNgramIndex(OpContext* op_ctx, FieldId field_id) const override {
        return source_->GetNgramIndex(op_ctx, field_id);
    }

    cachinglayer::PinWrapper<index::NgramInvertedIndex*>
    GetNgramIndexForJson(OpContext* op_ctx,
                         FieldId field_id,
                         const std::string& nested_path) const override {
        return source_->GetNgramIndexForJson(op_ctx, field_id, nested_path);
    }

    bool
    HasRawData(FieldId field_id) const override {
        return source_->HasRawData(field_id);
    }

    std::vector<cachinglayer::PinWrapper<const index::IndexBase*>>
    PinJsonIndex(OpContext* op_ctx,
                 FieldId field_id,
                 const std::string& path,
                 DataType data_type,
                 bool any_type,
                 bool is_array) const override {
        return source_->PinJsonIndex(
            op_ctx, field_id, path, data_type, any_type, is_array);
    }

    bool
    HasFieldData(FieldId field_id) const override {
        return source_->HasFieldData(field_id);
    }

    std::vector<cachinglayer::PinWrapper<const index::IndexBase*>>
    PinIndex(OpContext* op_ctx,
             FieldId field_id,
             bool include_ngram) const override {
        return source_->PinIndex(op_ctx, field_id, include_ngram);
    }
    exec::ExprCacheGenerationPtr
    GetExprCacheGeneration() const override {
        return source_->GetExprCacheGeneration();
    }
    int64_t
    get_row_count() const override {
        return source_->get_row_count();
    }
    int64_t
    chunk_size(FieldId f, int64_t c, OpContext* ctx = nullptr) const override {
        return source_->chunk_size(f, c, ctx);
    }
    int64_t
    num_rows_until_chunk(FieldId f,
                         int64_t c,
                         OpContext* ctx = nullptr) const override {
        return source_->num_rows_until_chunk(f, c, ctx);
    }
    std::pair<int64_t, int64_t>
    get_chunk_by_offset(FieldId f,
                        int64_t offset,
                        OpContext* ctx = nullptr) const override {
        return source_->get_chunk_by_offset(f, offset, ctx);
    }
    int64_t
    num_chunk_data(FieldId f, OpContext* ctx = nullptr) const override {
        return source_->num_chunk_data(f, ctx);
    }
    SchemaPtr
    get_schema_snapshot() const override {
        return source_->get_schema_snapshot();
    }
    std::shared_ptr<ChunkedColumnInterface>
    GetDataScanResources(FieldId f) const override {
        return f == field_ ? column_ : source_->GetDataScanResources(f);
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
    // The base class only needs row metadata; reads delegate to the loaded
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
        std::move(slot), (*schema)[fid], snapshot->GetDataScanResources(fid));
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
                    bool allow_false_negatives = false) {
    const auto rows = fixture.snapshot->get_row_count();
    milvus::test::ExprBatchSizeGuard batch_size(37);
    auto expected =
        milvus::test::EvalExprInBatches(filter, fixture.raw_segment.get(), rows)
            .result;
    fixture.column->rows.clear();
    fixture.column->batch_sizes.clear();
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
        auto column = std::dynamic_pointer_cast<ColumnVector>(result);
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
    EXPECT_EQ(fixture.column->scans, 0);
    EXPECT_EQ(fixture.column->rows, expected_reads);
    std::vector<int64_t> expected_batches;
    for (int64_t remaining = expected_reads.size(); remaining > 0;) {
        const auto size =
            std::min(remaining, DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE);
        expected_batches.push_back(size);
        remaining -= size;
    }
    EXPECT_EQ(fixture.column->batch_sizes, expected_batches);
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
    for (int64_t row = 0; row < n; ++row) {
        const auto kind = row % pattern.size();
        raw.push_back(pattern[kind]);
        legacy.push_back(kind == 4 || kind == 9 ? R"({"a":null})"
                                                : pattern[kind]);
        if (kind != 8) {
            valid[row / 8] |= 1 << (row % 8);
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
        CheckJsonStatsReads(fixture, exists, {}, true, old);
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
        const auto repairs =
            old ? std::vector<int64_t>{12, 14, 15, 16} : std::vector<int64_t>{};
        CheckJsonStatsReads(fixture, exists, {}, false, old);
        CheckJsonStatsReads(fixture, negative, repairs);

        // AND/OR preserve the enclosing polarity; each NOT reverses it.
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
            CheckJsonStatsReads(fixture, combined, {}, false, old);
            CheckJsonStatsReads(fixture, negate(combined), repairs);
            CheckJsonStatsReads(
                fixture, negate(negate(combined)), {}, false, old);
            CheckJsonStatsReads(fixture, negate(negate(negative)), repairs);

            auto mixed =
                std::make_shared<expr::LogicalBinaryExpr>(op, exists, negative);
            CheckJsonStatsReads(fixture, mixed, repairs, false, old);
        }
    }
}

TEST(JsonStatsEmptyStringTest, LegacyExistsStopsRecheckingAfterCancellation) {
    DisableExprCache disable_cache;
    constexpr int64_t batch = DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE;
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
    // More than one default-sized batch of unresolved rows and an odd tail.
    constexpr int64_t n = 3 * DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE + 11;
    std::vector<std::string> raw, legacy;
    std::vector<uint8_t> valid((n + 7) / 8, 0);
    std::vector<int64_t> parent_unresolved, leaf_unresolved;
    for (int64_t row = 0; row < n; ++row) {
        const auto kind = row % 12;
        nlohmann::json parent = {{"arr", nlohmann::json::array({nullptr})}};
        if (kind < 4) {
            parent["b"] = "hit";
            parent["n"] = 1;
        } else if (kind == 4 || kind == 6 || kind == 7 || kind == 8 ||
                   kind == 9) {
            parent["b"] = "";
        } else if (kind == 5) {
            parent["b"] = nullptr;
        } else if (kind == 11) {
            parent["b"] = nlohmann::json::object();
        }
        if (kind == 6)
            parent["n"] = 1;
        if (kind == 7)
            parent["arr"] = nlohmann::json::array({1});
        if (kind == 8)
            parent["shared"] = 1;
        raw.push_back(nlohmann::json({{"a", parent}}).dump());
        if (parent.contains("b") && parent["b"] == "")
            parent["b"] = nullptr;
        legacy.push_back(nlohmann::json({{"a", parent}}).dump());
        if (kind != 9)
            valid[row / 8] |= 1 << (row % 8);
        if (kind >= 4)
            leaf_unresolved.push_back(row);
        if (kind == 4 || kind == 5 || kind >= 9)
            parent_unresolved.push_back(row);
    }
    ASSERT_GT(parent_unresolved.size(), DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE);
    ASSERT_NE(parent_unresolved.size() % DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE, 0);
    ASSERT_NE(leaf_unresolved.size() % DEFAULT_EXEC_EVAL_EXPR_BATCH_SIZE, 0);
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
            const auto expected =
                old ? (leaf ? leaf_unresolved : parent_unresolved)
                    : std::vector<int64_t>{};
            CheckJsonStatsReads(fixture, exists, {}, false, old);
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
        auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        auto info = PrepareSingleFieldInsertBinlog(
            1801, 2801, 3801, field.get(), {data}, cm);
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

TEST(JsonStatsBuildBatchBytesTest, ByteLimitedBuildKeepsRowOrder) {
    // A 64-byte limit closes a batch after every row or two, so the stats are
    // written as many row groups and must still read back in row order.
    constexpr int64_t kRows = 2000;
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    std::vector<std::string> documents;
    documents.reserve(kRows);
    for (int64_t row = 0; row < kRows; ++row) {
        documents.push_back(
            fmt::format(R"({{"n": {}, "s": "value-{}", "o": {{"k{}": {}}}}})",
                        row,
                        row,
                        row % 7,
                        row));
    }
    auto built_index = BuildJsonStatsIndex(documents,
                                           json_fid,
                                           TestLocalPath,
                                           1901,
                                           2901,
                                           3901,
                                           json_fid.get(),
                                           5901,
                                           1,
                                           nullptr,
                                           /*max_batch_bytes=*/64);
    auto stats = LoadBuiltJsonStatsIndex(built_index);
    const auto field = stats->GetShreddingField("/n", JSONType::INT64);
    ASSERT_FALSE(field.empty());
    for (const int64_t expected : {int64_t{0}, kRows / 2, kRows - 1}) {
        const auto result = ReadJsonStatsInt64Equal(
            *stats, field, expected, static_cast<size_t>(kRows));
        EXPECT_EQ(result.count(), 1);
        EXPECT_TRUE(result[expected]);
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

    std::vector<milvus::Json> jsons;
    jsons.reserve(documents.size());
    for (const auto& doc : documents) {
        jsons.emplace_back(simdjson::padded_string(doc));
    }
    auto json_field =
        std::make_shared<FieldData<milvus::Json>>(DataType::JSON, false);
    json_field->add_json_data(jsons);
    auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info = PrepareSingleFieldInsertBinlog(
        1951, 2951, 3951, json_fid.get(), {json_field}, cm);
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
