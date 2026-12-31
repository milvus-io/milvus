// Copyright(C) 2019 - 2020 Zilliz.All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <arrow/api.h>
#include <boost/filesystem/operations.hpp>
#include <fmt/core.h>
#include <folly/FBVector.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <simdjson.h>
#include <stddef.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>
#include "segcore/default_fs.h"

#include "bitset/bitset.h"
#include "cachinglayer/TieredStorageConfig.h"
#include "cachinglayer/CacheSlot.h"
#include "common/init_c.h"
#include "common/Consts.h"
#include "common/FieldDataInterface.h"
#include "common/Json.h"
#include "common/Tracer.h"
#include "common/TracerBase.h"
#include "common/Types.h"
#include "common/bson_view.h"
#include "common/protobuf_utils.h"
#include "futures/Executor.h"
#include "futures/future_c.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/json_stats/bson_inverted.h"
#include "segcore/json_stats/utils.h"
#include "segcore/json_stats/JsonStatsBuildMemoryBudget.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "segcore/storagev2translator/JsonStatsTranslator.h"
#include "segcore/json_stats/BsonInvertedIndexTranslator.h"
#include "storage/LoadConfig.h"
#include "simdjson/padded_string.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/InsertData.h"
#include "storage/EntryStreamUtils.h"
#include "storage/VoeStream.h"
#include "storage/LocalFileIOPool.h"
#include "storage/PayloadReader.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "test_utils/AsyncLoadTestUtils.h"
#include "test_utils/Constants.h"
#include "common/FieldDataJson.h"

using namespace milvus::index;
using namespace milvus;
using milvus::cachinglayer::PinWrapper;

class BuildKeyStatsAccessor {
 public:
    static void
    Prepare(JsonKeyStats& stats,
            const std::map<JsonKey, JsonKeyLayoutType>& key_types,
            int64_t num_rows) {
        stats.num_rows_ = num_rows;
        stats.key_types_ = key_types;
        stats.shared_keys_.clear();
        stats.column_keys_.clear();
        for (const auto& [key, layout] : key_types) {
            if (layout == JsonKeyLayoutType::SHARED) {
                stats.shared_keys_.insert(key);
            } else {
                stats.column_keys_.insert(key);
            }
        }

        auto remote_prefix =
            stats.disk_file_manager_->GetRemoteJsonStatsShreddingPrefix();
        auto writer_context =
            ParquetWriterFactory::CreateContext(key_types, remote_prefix);
        stats.parquet_writer_->Init(std::move(writer_context));
    }

    static void
    CallLegacy(JsonKeyStats& stats,
               const std::vector<JsonStatsRowRange>& row_ranges,
               bool nullable) {
        stats.BuildKeyStats(row_ranges, nullable);
    }

    static void
    CallParallel(JsonKeyStats& stats,
                 const std::vector<JsonStatsRowRange>& row_ranges,
                 bool nullable) {
        stats.BuildKeyStatsParallel(row_ranges, nullable);
    }

    static size_t
    EstimateMaterializeReservationBytes(const JsonStatsRowRange& range,
                                        const arrow::Schema& schema) {
        return JsonKeyStats::EstimateJsonStatsMaterializeReservationBytes(
            range, schema);
    }

    static void
    Finish(JsonKeyStats& stats) {
        auto status = stats.parquet_writer_->Close();
        AssertInfo(status.ok(),
                   "failed to close json stats test writer: {}",
                   status.ToString());
        stats.bson_inverted_index_->BuildIndex();
    }

    static std::vector<std::string>
    GetParquetFiles(const JsonKeyStats& stats) {
        std::vector<std::string> files;
        for (const auto& [path, size] :
             stats.parquet_writer_->GetPathsToSize()) {
            if (size > 0) {
                files.push_back(path);
            }
        }
        return files;
    }

    static storage::ArtifactStats
    UploadBsonIndex(JsonKeyStats& stats) {
        return stats.bson_inverted_index_->UploadIndex();
    }
};

int64_t
GenerateRandomInt64(int64_t min, int64_t max) {
    static std::random_device rd;
    static std::mt19937_64 gen(rd());

    std::uniform_int_distribution<int64_t> dist(min, max);
    return dist(gen);
}

TEST(JsonStatsTranslatorTest, AggregatesWarmupAndUsesZeroOuterBudget) {
    using milvus::segcore::storagev2translator::JsonStatsLoadInfo;
    using milvus::segcore::storagev2translator::JsonStatsTranslator;
    auto& tiered = cachinglayer::TieredStorageConfig::GetInstance();
    const auto saved = tiered.warmup_policies();
    auto restore = folly::makeGuard([&] { tiered.SetWarmupPolicies(saved); });

    struct Case {
        CacheWarmupPolicy columns;
        CacheWarmupPolicy bson;
        CacheWarmupPolicy outer;
    };
    using Policy = CacheWarmupPolicy;
    constexpr auto disabled = Policy::CacheWarmupPolicy_Disable;
    constexpr auto async = Policy::CacheWarmupPolicy_Async;
    constexpr auto sync = Policy::CacheWarmupPolicy_Sync;
    const std::array<Case, 9> cases{{
        {disabled, disabled, disabled},
        {disabled, async, async},
        {disabled, sync, sync},
        {async, disabled, async},
        {async, async, async},
        {async, sync, sync},
        {sync, disabled, sync},
        {sync, async, sync},
        {sync, sync, sync},
    }};

    auto info = std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
    info->set_fieldid(101);
    info->set_buildid(1001);
    info->set_version(1);
    for (const auto& test_case : cases) {
        auto policies = saved;
        policies.scalarFieldCacheWarmupPolicy = test_case.columns;
        policies.scalarIndexCacheWarmupPolicy = test_case.bson;
        tiered.SetWarmupPolicies(policies);
        JsonStatsTranslator translator(
            JsonStatsLoadInfo{/*segment_instance_uid=*/42,
                              /*segment_id=*/3,
                              "json-stats-policy-test"},
            info,
            nullptr,
            nullptr);
        EXPECT_EQ(translator.meta()->cache_warmup_policy, test_case.outer);
    }

    auto policies = saved;
    policies.scalarFieldCacheWarmupPolicy = disabled;
    policies.scalarIndexCacheWarmupPolicy = disabled;
    tiered.SetWarmupPolicies(policies);
    auto explicit_info =
        std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>(*info);
    explicit_info->set_warmup_policy("sync");
    JsonStatsTranslator explicit_policy(
        JsonStatsLoadInfo{43, 3, "json-stats-policy-test"},
        std::move(explicit_info),
        nullptr,
        nullptr);
    EXPECT_EQ(explicit_policy.meta()->cache_warmup_policy, sync);
    EXPECT_FALSE(explicit_policy.meta()->support_eviction);
    EXPECT_EQ(explicit_policy.num_cells(), 1);
    const auto [payload, private_overhead, shared_overhead] =
        explicit_policy.estimated_loading_usage({0});
    const auto overhead = private_overhead + shared_overhead;
    EXPECT_EQ(payload, cachinglayer::ResourceUsage(0, 0));
    EXPECT_EQ(overhead, cachinglayer::ResourceUsage(0, 0));
    EXPECT_EQ(explicit_policy.cells_storage_bytes({0}), 0);
}

static std::vector<milvus::Json>
GenerateJsons(int size) {
    std::vector<Json> jsons;
    std::default_random_engine random(42);
    std::normal_distribution<> distr(0, 1);
    for (int i = 0; i < size; i++) {
        std::string str;
        if (i % 10 < 2) {
            str = R"({"int_shared":)" + std::to_string(random()) +
                  R"(,"double_shared":)" +
                  std::to_string(static_cast<double>(random())) +
                  R"(,"string_shared":")" + std::to_string(random()) +
                  R"(","bool_shared": true)" + R"(, "array_shared": [1,2,3])" +
                  "}";
        } else {
            str = R"({"int":)" + std::to_string(random()) + R"(,"double":)" +
                  std::to_string(static_cast<double>(random())) +
                  R"(,"string":")" + std::to_string(random()) +
                  R"(","bool": true)" + R"(, "array": [1,2,3])" + "}";
        }
        jsons.push_back(milvus::Json(simdjson::padded_string(str)));
    }
    return jsons;
}

namespace {

milvus::FieldDataPtr
CreateMaterializeJsonFieldData(const std::vector<std::string>& json_rows) {
    auto field_data = milvus::storage::CreateFieldData(
        milvus::DataType::JSON, milvus::DataType::NONE, false);
    if (json_rows.empty()) {
        return field_data;
    }

    std::vector<milvus::Json> rows;
    rows.reserve(json_rows.size());
    for (const auto& json : json_rows) {
        rows.emplace_back(simdjson::padded_string(json));
    }
    field_data->FillFieldData(rows.data(), rows.size());
    return field_data;
}

milvus::FieldDataPtr
CreateNullableMaterializeJsonFieldData(
    const std::vector<std::string>& json_rows,
    const std::vector<bool>& valid_rows) {
    AssertInfo(json_rows.size() == valid_rows.size(),
               "json rows and validity rows must have the same size");
    auto field_data = milvus::storage::CreateFieldData(
        milvus::DataType::JSON, milvus::DataType::NONE, true);
    if (json_rows.empty()) {
        return field_data;
    }

    std::vector<milvus::Json> rows;
    rows.reserve(json_rows.size());
    for (const auto& json : json_rows) {
        rows.emplace_back(simdjson::padded_string(json));
    }

    std::vector<uint8_t> valid_bitmap((valid_rows.size() + 7) / 8, 0);
    for (size_t i = 0; i < valid_rows.size(); ++i) {
        if (valid_rows[i]) {
            valid_bitmap[i / 8] |= static_cast<uint8_t>(1U << (i % 8));
        }
    }
    field_data->FillFieldData(rows.data(), valid_bitmap.data(), rows.size(), 0);
    return field_data;
}

struct MaterializeTestIndex {
    std::shared_ptr<storage::ChunkManager> chunk_manager;
    milvus_storage::ArrowFileSystemPtr fs;
    storage::FileManagerContext context;
    std::unique_ptr<JsonKeyStats> stats;
};

MaterializeTestIndex
CreateMaterializeTestIndex(bool nullable,
                           int64_t write_batch_size,
                           bool fallback_fs = false) {
    static std::atomic<int64_t> next_id{900000};
    const auto id = next_id.fetch_add(1);

    proto::schema::FieldSchema field_schema;
    field_schema.set_data_type(proto::schema::DataType::JSON);
    field_schema.set_nullable(nullable);
    storage::FieldDataMeta field_meta{11, 12, id, 101, field_schema};
    storage::IndexMeta index_meta{id, 101, id, 1};

    auto storage_config = std::make_shared<milvus_storage::api::Properties>();
    (*storage_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*storage_config)[PROPERTY_FS_ROOT_PATH] = std::string(TestLocalPath);
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);
    storage::FileManagerContext ctx(
        field_meta, index_meta, chunk_manager, fallback_fs ? nullptr : fs);
    auto stats =
        std::make_unique<JsonKeyStats>(ctx, false, 1024, 0.3, write_batch_size);

    return MaterializeTestIndex{
        chunk_manager,
        fs,
        ctx,
        std::move(stats),
    };
}

TEST(JsonStatsMaterializeTest, VoeWaitsForPhysicalJsonColumn) {
    auto missing = CreateMaterializeTestIndex(true, 1001);
    Config config;
    config[INSERT_FILES_KEY] = std::vector<std::string>{};
    config[INDEX_NUM_ROWS_KEY] = 2;
    EXPECT_TRUE(missing.stats->Build(config, TestLocalPath).empty());

    auto physical = CreateMaterializeTestIndex(true, 1001, true);
    auto data =
        CreateNullableMaterializeJsonFieldData({"{}", "{}"}, {false, false});
    const auto files =
        physical.stats->BuildWithFieldData({data}, true, TestLocalPath);
    ASSERT_EQ(files.size(), 1);
    EXPECT_TRUE(physical.fs->DeleteFile(files.front()).ok());
}

TEST(JsonStatsMaterializeTest, VoeTracksTypedArraysAndOriginalValidity) {
    auto& budget = JsonStatsBuildMemoryBudget::VoeBuffers();
    const auto capacity = budget.CapacityBytes();
    auto restore_budget =
        folly::makeGuard([&]() { budget.SetCapacityBytes(capacity); });
    auto original = milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(static_cast<int>(original));
    });
    const auto array = JsonKey("/a", JSONType::ARRAY).ToColumnName();
    for (int threads : {1, 3}) {
        executor_set_json_stats_build_thread_num(threads);
        const int64_t rows = threads == 1 ? 21 : 32775;
        const std::string values[] = {
            R"({"d":[1],"d":[],"o":{"b":[]},"o":{"b":[1]}})",
            R"({"a":null,"d":[],"o":{"b":[]}})",
            R"({"a":5,"d":[],"o":{"b":[]}})",
            R"({"a":[]})",
            R"({"a":[null]})",
            R"({"a":[[1],null]})",
            "{}"};
        std::vector<std::string> json;
        std::vector<bool> valid;
        for (int64_t i = 0; i < rows; ++i) {
            // Duplicates in the last window must suppress earlier entries too.
            json.push_back(i % 7 == 0 && i < rows - 7
                               ? R"({"d":[],"o":{"b":[]}})"
                               : values[i % 7]);
            valid.push_back(i % 7 != 6);
        }
        auto data = CreateNullableMaterializeJsonFieldData(json, valid);
        auto test = CreateMaterializeTestIndex(true, 1001);
        // Two bitmap bytes and nine boundaries fit in the first file.
        budget.SetCapacityBytes(threads == 1 ? 74 : capacity);
        const auto paths =
            test.stats->BuildWithFieldData({data}, true, TestLocalPath);
        ASSERT_EQ(budget.InflightBytes(), 0);
        ASSERT_EQ(paths.size(), threads == 1 ? 3 : 1);
        storage::VoeDirectory readers;
        for (const auto& path : paths) {
            const std::filesystem::path file_path(path);
            EXPECT_EQ(file_path.parent_path(),
                      std::filesystem::path(TestLocalPath) / "_voe");
            EXPECT_FALSE(file_path.has_extension());
            readers.AddFile(test.fs, path);
        }
        const auto root =
            storage::VoeStream::Open(readers, "validity/101", rows);
        const auto hits = storage::VoeStream::Open(
            readers, "validity/101/json" + array, rows);
        const auto offsets = storage::VoeStream::Open(
            readers, "offsets/101/json" + array, rows + 1);
        ASSERT_TRUE(root && hits && offsets);
        for (const auto* path : {"/d", "/o/b"}) {
            const auto key = JsonKey(path, JSONType::ARRAY).ToColumnName();
            EXPECT_FALSE(storage::VoeStream::Open(
                readers, "offsets/101/json" + key, rows + 1));
        }
        std::vector<uint8_t> top, bitmap, bytes;
        for (const auto& [stream, data] : {std::pair{&*root, &top},
                                           std::pair{&*hits, &bitmap},
                                           std::pair{&*offsets, &bytes}}) {
            ASSERT_EQ(stream->Cells().size(), paths.size());
            for (const auto& cell : stream->Cells()) {
                const auto part = cell.Read();
                data->insert(data->end(), part.begin(), part.end());
            }
        }
        ASSERT_EQ(bytes.size(), (rows + 1) * sizeof(int64_t));
        ASSERT_EQ(top.size(), (rows + 7) / 8);
        ASSERT_EQ(bitmap.size(), top.size());
        int64_t total = 0;
        for (int64_t i = 0; i < rows; ++i) {
            ASSERT_EQ((top[i / 8] >> (i % 8)) & 1, valid[i]);
            ASSERT_EQ((bitmap[i / 8] >> (i % 8)) & 1, i % 7 >= 3 && i % 7 < 6);
            total += i % 7 == 4 ? 1 : i % 7 == 5 ? 2 : 0;
            int64_t boundary;
            std::memcpy(&boundary,
                        bytes.data() + (i + 1) * sizeof(int64_t),
                        sizeof(int64_t));
            ASSERT_EQ(boundary, total);
        }
        for (const auto& path : paths) {
            ASSERT_TRUE(test.fs->DeleteFile(path).ok());
        }
    }
}

struct MaterializedTable {
    std::shared_ptr<arrow::Table> table;
    std::vector<int64_t> row_group_rows;
};

MaterializedTable
ReadMaterializedTable(const milvus_storage::ArrowFileSystemPtr& fs,
                      const std::string& file) {
    auto reader_result = milvus_storage::FileRowGroupReader::Make(fs, file);
    AssertInfo(reader_result.ok(),
               "failed to create json stats parquet test reader: {}",
               reader_result.status().ToString());
    auto reader = reader_result.ValueOrDie();
    auto row_groups = reader->file_metadata()->GetRowGroupMetadataVector();
    AssertInfo(row_groups.size() > 0,
               "json stats parquet test file has no row groups");

    auto status = reader->SetRowGroupOffsetAndCount(
        0, static_cast<int>(row_groups.size()));
    AssertInfo(status.ok(),
               "failed to select json stats parquet row groups: {}",
               status.ToString());

    std::vector<std::shared_ptr<arrow::Table>> tables;
    std::vector<int64_t> row_group_rows;
    tables.reserve(row_groups.size());
    row_group_rows.reserve(row_groups.size());
    for (size_t i = 0; i < row_groups.size(); ++i) {
        std::shared_ptr<arrow::Table> table;
        status = reader->ReadNextRowGroup(&table);
        AssertInfo(status.ok(),
                   "failed to read json stats parquet row group: {}",
                   status.ToString());
        AssertInfo(table != nullptr,
                   "json stats parquet reader returned a null row group");
        tables.push_back(std::move(table));
        row_group_rows.push_back(row_groups.Get(i).row_num());
    }
    status = reader->Close();
    AssertInfo(status.ok(),
               "failed to close json stats parquet test reader: {}",
               status.ToString());

    auto concatenate_result = arrow::ConcatenateTables(tables);
    AssertInfo(concatenate_result.ok(),
               "failed to concatenate json stats parquet tables: {}",
               concatenate_result.status().ToString());
    auto combine_result = concatenate_result.ValueOrDie()->CombineChunks();
    AssertInfo(combine_result.ok(),
               "failed to combine json stats parquet chunks: {}",
               combine_result.status().ToString());
    return MaterializedTable{
        combine_result.ValueOrDie(),
        std::move(row_group_rows),
    };
}

struct MaterializeSnapshot {
    MaterializedTable parquet;
    std::map<std::string, std::vector<std::pair<uint32_t, uint32_t>>> postings;
};

MaterializeSnapshot
BuildMaterializeSnapshot(const std::vector<JsonStatsRowRange>& row_ranges,
                         const std::map<JsonKey, JsonKeyLayoutType>& key_types,
                         const std::vector<std::string>& shared_paths,
                         bool nullable,
                         bool parallel,
                         int64_t write_batch_size = 5) {
    int64_t num_rows = 0;
    for (const auto& range : row_ranges) {
        num_rows += range.row_count;
    }

    auto test_index = CreateMaterializeTestIndex(nullable, write_batch_size);
    BuildKeyStatsAccessor::Prepare(*test_index.stats, key_types, num_rows);
    if (parallel) {
        BuildKeyStatsAccessor::CallParallel(
            *test_index.stats, row_ranges, nullable);
    } else {
        BuildKeyStatsAccessor::CallLegacy(
            *test_index.stats, row_ranges, nullable);
    }
    BuildKeyStatsAccessor::Finish(*test_index.stats);

    auto files = BuildKeyStatsAccessor::GetParquetFiles(*test_index.stats);
    if (num_rows == 0) {
        AssertInfo(files.empty(),
                   "empty json stats build unexpectedly produced {} parquet "
                   "files",
                   files.size());
        return MaterializeSnapshot{
            MaterializedTable{nullptr, {}},
            {},
        };
    }
    AssertInfo(files.size() == 1,
               "expected one json stats parquet file, got {}",
               files.size());

    MaterializeSnapshot snapshot{
        ReadMaterializedTable(test_index.fs, files.front()),
        {},
    };
    auto bson_stats = BuildKeyStatsAccessor::UploadBsonIndex(*test_index.stats);
    auto load_disk_file_manager =
        std::make_shared<storage::DiskFileManagerImpl>(test_index.context);
    BsonInvertedIndex loaded_bson_index(load_disk_file_manager);
    std::vector<std::string> bson_files;
    for (const auto& file : bson_stats.Files()) {
        bson_files.push_back(file.file_name);
    }
    storage::V1RemoteSource bson_source(
        test_index.context,
        bson_files,
        {},
        storage::ArtifactStorageNamespace::Index,
        storage::V1SourceLayout::DiskFiles);
    folly::coro::blockingWait(
        loaded_bson_index.LoadIndex(bson_source, {}, false));
    for (const auto& path : shared_paths) {
        loaded_bson_index.TermQuery(
            path,
            [&](const uint32_t* row_ids,
                const uint32_t* offsets,
                int64_t count) {
                for (int64_t i = 0; i < count; ++i) {
                    snapshot.postings[path].emplace_back(row_ids[i],
                                                         offsets[i]);
                }
            });
    }
    return snapshot;
}

void
ExpectMaterializeSnapshotsEqual(const MaterializeSnapshot& expected,
                                const MaterializeSnapshot& actual,
                                bool compare_row_groups = false) {
    ASSERT_EQ(expected.parquet.table == nullptr,
              actual.parquet.table == nullptr);
    if (expected.parquet.table == nullptr) {
        EXPECT_EQ(actual.postings, expected.postings);
        return;
    }

    EXPECT_TRUE(expected.parquet.table->Equals(*actual.parquet.table, false))
        << "expected:\n"
        << expected.parquet.table->ToString() << "\nactual:\n"
        << actual.parquet.table->ToString();
    ASSERT_EQ(expected.parquet.table->num_columns(),
              actual.parquet.table->num_columns());
    for (int column = 0; column < expected.parquet.table->num_columns();
         ++column) {
        EXPECT_TRUE(expected.parquet.table->field(column)->Equals(
            *actual.parquet.table->field(column), true));
    }
    if (compare_row_groups) {
        EXPECT_EQ(actual.parquet.row_group_rows,
                  expected.parquet.row_group_rows);
    }
    EXPECT_EQ(actual.postings, expected.postings);
}

struct MixedMaterializeDataset {
    std::vector<FieldDataPtr> field_datas;
    std::map<JsonKey, JsonKeyLayoutType> key_types;
    std::vector<std::string> shared_paths;
    int64_t row_count;
    int64_t expected_dense_postings;
};

MixedMaterializeDataset
CreateMixedMaterializeDataset() {
    constexpr int64_t kRowCount = 97;
    std::vector<std::string> rows;
    rows.reserve(kRowCount);
    for (int64_t i = 0; i < kRowCount; ++i) {
        nlohmann::json row;
        row["id"] = i % 2 == 0 ? i : -i;
        row["flag"] = i % 3 == 0;
        row["mixed"] = i % 2 == 0 ? nlohmann::json(i * 10)
                                  : nlohmann::json(fmt::format("mixed-{}", i));
        row["dense"] = fmt::format("dense-{}-雪", i);
        row["nested"]["value"] = i * 100;
        row["a/b"]["~key"] = fmt::format("escaped-{}", i);
        if (i % 2 == 0) {
            row["text"] = i % 10 == 0 ? "" : fmt::format("text-{}\nline", i);
        }
        if (i % 3 != 0) {
            row["score"] = static_cast<double>(i) + 0.125;
        }
        if (i % 4 == 0) {
            row["arr"] = nlohmann::json::array(
                {i, fmt::format("item-{}", i), i % 8 == 0});
        }
        if (i % 10 == 0) {
            row["empty_obj"] = nlohmann::json::object();
        }
        if (i % 13 == 0) {
            row["nullv"] = nullptr;
        }
        rows.push_back(row.dump());
    }

    for (auto row : {5, 44, 96}) {
        rows[row].clear();
    }

    std::vector<bool> valid_rows(kRowCount, true);
    constexpr int64_t kNullableBegin = 19;
    constexpr int64_t kNullableEnd = 67;
    for (int64_t row = kNullableBegin; row < kNullableEnd; ++row) {
        if (row % 11 == 0) {
            valid_rows[row] = false;
        }
    }

    int64_t expected_dense_postings = 0;
    for (int64_t row = 0; row < kRowCount; ++row) {
        if (valid_rows[row] && !rows[row].empty()) {
            ++expected_dense_postings;
        }
    }

    std::vector<std::string> first(rows.begin(), rows.begin() + kNullableBegin);
    std::vector<std::string> nullable(rows.begin() + kNullableBegin,
                                      rows.begin() + kNullableEnd);
    std::vector<bool> nullable_valid(valid_rows.begin() + kNullableBegin,
                                     valid_rows.begin() + kNullableEnd);
    std::vector<std::string> last(rows.begin() + kNullableEnd, rows.end());

    return MixedMaterializeDataset{
        {
            CreateMaterializeJsonFieldData(first),
            CreateMaterializeJsonFieldData({}),
            CreateNullableMaterializeJsonFieldData(nullable, nullable_valid),
            CreateMaterializeJsonFieldData(last),
        },
        {
            {JsonKey("/id", JSONType::INT64), JsonKeyLayoutType::TYPED},
            {JsonKey("/flag", JSONType::BOOL),
             JsonKeyLayoutType::TYPED_NOT_ALL},
            {JsonKey("/text", JSONType::STRING),
             JsonKeyLayoutType::TYPED_NOT_ALL},
            {JsonKey("/score", JSONType::DOUBLE),
             JsonKeyLayoutType::TYPED_NOT_ALL},
            {JsonKey("/arr", JSONType::ARRAY),
             JsonKeyLayoutType::TYPED_NOT_ALL},
            {JsonKey("/mixed", JSONType::INT64), JsonKeyLayoutType::DYNAMIC},
            {JsonKey("/mixed", JSONType::STRING), JsonKeyLayoutType::DYNAMIC},
            {JsonKey("/dense", JSONType::STRING), JsonKeyLayoutType::SHARED},
            {JsonKey("/nested/value", JSONType::INT64),
             JsonKeyLayoutType::SHARED},
            {JsonKey("/a~1b/~0key", JSONType::STRING),
             JsonKeyLayoutType::SHARED},
            {JsonKey("/empty_obj", JSONType::OBJECT),
             JsonKeyLayoutType::SHARED},
            {JsonKey("/nullv", JSONType::NONE), JsonKeyLayoutType::SHARED},
        },
        {
            "/dense",
            "/nested",
            "/nested/value",
            "/a~1b",
            "/a~1b/~0key",
            "/empty_obj",
            "/nullv",
        },
        kRowCount,
        expected_dense_postings,
    };
}

}  // namespace

TEST(JsonStatsMemoryBudgetTest, CapacityUpdateWakesBlockedBuild) {
    auto& budget = JsonStatsBuildMemoryBudget::GetInstance();
    ASSERT_EQ(budget.InflightBytes(), 0);
    auto original_capacity = budget.CapacityBytes();
    auto restore_capacity = folly::makeGuard([&]() {
        executor_set_json_stats_build_max_inflight_bytes(
            static_cast<int64_t>(original_capacity));
    });

    executor_set_json_stats_build_max_inflight_bytes(1);
    EXPECT_EQ(budget.CapacityBytes(), 1);
    budget.Acquire(1);
    auto release_budget = folly::makeGuard([&]() { budget.Release(1); });

    auto waiter = std::async(std::launch::async, [&]() {
        budget.Acquire(1);
        budget.Release(1);
    });
    EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);

    executor_set_json_stats_build_max_inflight_bytes(2);
    EXPECT_EQ(budget.CapacityBytes(), 2);
    EXPECT_EQ(waiter.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    waiter.get();

    executor_set_json_stats_build_max_inflight_bytes(-1);
    EXPECT_EQ(budget.CapacityBytes(), 0);
}

TEST(JsonStatsMemoryBudgetTest,
     MaterializeReservationAccountsForSparseArrowColumns) {
    constexpr int64_t kRowCount = 16 * 1024;
    constexpr size_t kShreddingColumnCount = 1024;
    constexpr size_t kBudgetBytes = 512UL * 1024 * 1024;

    auto field_data = CreateMaterializeJsonFieldData(
        std::vector<std::string>(kRowCount, "{}"));
    auto ranges = CreateJsonStatsRowRanges({field_data}, kRowCount);
    ASSERT_EQ(ranges.size(), 1);

    std::vector<std::shared_ptr<arrow::Field>> fields;
    fields.reserve(kShreddingColumnCount + 1);
    for (size_t i = 0; i < kShreddingColumnCount; ++i) {
        fields.push_back(
            arrow::field(fmt::format("int64_{}", i), arrow::int64(), true));
    }
    fields.push_back(arrow::field("shared", arrow::binary(), true));
    auto schema = arrow::schema(std::move(fields));

    const auto reservation =
        BuildKeyStatsAccessor::EstimateMaterializeReservationBytes(
            ranges.front(), *schema);
    const auto validity_bytes = static_cast<size_t>((kRowCount + 7) / 8);
    const auto shredding_buffer_bytes =
        kShreddingColumnCount *
        (static_cast<size_t>(kRowCount) * sizeof(int64_t) + validity_bytes);
    const auto shared_buffer_bytes =
        validity_bytes + (static_cast<size_t>(kRowCount) + 1) *
                             sizeof(arrow::BinaryType::offset_type);

    EXPECT_GE(reservation, shredding_buffer_bytes + shared_buffer_bytes);
    EXPECT_GT(reservation, kBudgetBytes / 4);
}

TEST(JsonStatsMaterializeTest, NonPositiveWriterBatchUsesDefault) {
    constexpr int64_t kRowCount = 16 * 1024 + 1;
    constexpr int64_t kDefaultWriteBatchRows = 81920;

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore_threads = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
    });

    const std::string value(512, 'x');
    std::vector<std::string> rows;
    rows.reserve(kRowCount);
    for (int64_t row = 0; row < kRowCount; ++row) {
        rows.push_back(fmt::format(R"({{"int":{},"text":"{}"}})", row, value));
    }
    auto field_data = CreateMaterializeJsonFieldData(rows);

    auto build = [&](int64_t write_batch_size) {
        // Pass the request value directly to the native constructor, as an
        // older coordinator can bypass the Go configuration formatter.
        auto test_index = CreateMaterializeTestIndex(false, write_batch_size);
        test_index.stats->BuildWithFieldData({field_data}, false);
        auto files = BuildKeyStatsAccessor::GetParquetFiles(*test_index.stats);
        EXPECT_EQ(files.size(), 1);
        return ReadMaterializedTable(test_index.fs, files.at(0));
    };

    for (int worker_count : {1, 4}) {
        SCOPED_TRACE(::testing::Message() << "worker_count=" << worker_count);
        executor_set_json_stats_build_thread_num(worker_count);
        auto expected = build(kDefaultWriteBatchRows);
        ASSERT_NE(expected.table, nullptr);
        ASSERT_EQ(expected.table->num_rows(), kRowCount);

        for (int64_t batch_size :
             {int64_t{0}, int64_t{-1}, std::numeric_limits<int64_t>::min()}) {
            SCOPED_TRACE(::testing::Message() << "batch_size=" << batch_size);
            auto actual = build(batch_size);
            ASSERT_NE(actual.table, nullptr);
            EXPECT_TRUE(expected.table->Equals(*actual.table));
            EXPECT_EQ(expected.row_group_rows, actual.row_group_rows);
        }
    }
}

TEST(JsonStatsMaterializeTest, SmallWriterBatchPreservesParquetRowGroupSizing) {
    constexpr int64_t kMaterializeRangeRows = 16 * 1024;
    constexpr int64_t kWriteBatchRows = 1024;
    constexpr int kWorkerCount = 4;

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore_threads = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
    });
    executor_set_json_stats_build_thread_num(kWorkerCount);

    // One row beyond the fixed 16,384-row range forces the production build
    // down the parallel materialization path. A 512-byte value makes correctly
    // accounted Parquet row groups span multiple 1,024-row writer batches.
    const std::string value(512, 'x');
    const std::string json = fmt::format(R"({{"text":"{}"}})", value);
    auto field_data = CreateMaterializeJsonFieldData(
        std::vector<std::string>(kMaterializeRangeRows + 1, json));
    auto test_index = CreateMaterializeTestIndex(false, kWriteBatchRows);

    test_index.stats->BuildWithFieldData({field_data}, false);

    auto files = BuildKeyStatsAccessor::GetParquetFiles(*test_index.stats);
    ASSERT_EQ(files.size(), 1);
    auto materialized = ReadMaterializedTable(test_index.fs, files.front());
    ASSERT_NE(materialized.table, nullptr);
    EXPECT_EQ(materialized.table->num_rows(), kMaterializeRangeRows + 1);
    ASSERT_FALSE(materialized.row_group_rows.empty());
    EXPECT_GT(*std::max_element(materialized.row_group_rows.begin(),
                                materialized.row_group_rows.end()),
              kWriteBatchRows);
}

TEST(JsonStatsMaterializeTest,
     ParallelMatchesLegacyAcrossRangesAndWriterBatches) {
    std::map<JsonKey, JsonKeyLayoutType> key_types = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED_NOT_ALL},
        {JsonKey("/double", JSONType::DOUBLE),
         JsonKeyLayoutType::TYPED_NOT_ALL},
        {JsonKey("/bool", JSONType::BOOL), JsonKeyLayoutType::TYPED_NOT_ALL},
        {JsonKey("/text", JSONType::STRING), JsonKeyLayoutType::TYPED_NOT_ALL},
        {JsonKey("/arr", JSONType::ARRAY), JsonKeyLayoutType::TYPED_NOT_ALL},
        {JsonKey("/mixed", JSONType::INT64), JsonKeyLayoutType::DYNAMIC},
        {JsonKey("/mixed", JSONType::STRING), JsonKeyLayoutType::DYNAMIC},
        {JsonKey("/rare", JSONType::STRING), JsonKeyLayoutType::SHARED},
        {JsonKey("/obj", JSONType::OBJECT), JsonKeyLayoutType::SHARED},
        {JsonKey("/nullv", JSONType::NONE), JsonKeyLayoutType::SHARED},
        {JsonKey("/nested/value", JSONType::DOUBLE), JsonKeyLayoutType::SHARED},
    };

    std::vector<FieldDataPtr> field_datas = {
        CreateMaterializeJsonFieldData({
            R"({"int":1,"double":1.5,"bool":true,"text":"one","arr":[1,2],"mixed":1,"rare":"first"})",
            "",
        }),
        CreateNullableMaterializeJsonFieldData(
            {
                R"({"int":2,"double":2.5,"bool":false,"text":"two","arr":[],"mixed":"two","nested":{"value":2.25}})",
                R"({"int":300,"double":300.5,"bool":true,"text":"invalid-row","arr":[300],"mixed":300,"rare":"ignored"})",
                R"({})",
                R"({"int":5,"double":5.5,"bool":false,"text":"escaped\nvalue","arr":[{"x":1}],"mixed":5,"obj":{},"nullv":null})",
                R"({"int":6,"double":6.5,"bool":true,"text":"six","arr":[6],"mixed":"six","rare":"middle"})",
            },
            {true, false, true, true, true}),
        CreateMaterializeJsonFieldData({
            R"({"int":7,"double":7.5,"bool":false,"text":"seven","arr":[7,8],"mixed":7})",
            R"({"int":8,"double":8.5,"bool":true,"text":"eight","arr":[],"mixed":"eight","rare":"last","nested":{"value":8.25}})",
            R"({"int":9,"double":9.5,"bool":false,"text":"nine","arr":[9],"mixed":9,"obj":{}})",
            R"({"int":10,"double":10.5,"bool":true,"text":"ten","arr":[10],"mixed":"ten","nullv":null})",
        }),
    };
    auto row_ranges = CreateJsonStatsRowRanges(field_datas, 3);
    ASSERT_EQ(row_ranges.size(), 4);
    ASSERT_EQ(row_ranges[0].slices.size(), 2);
    ASSERT_EQ(row_ranges[2].slices.size(), 2);

    const std::vector<std::string> shared_paths = {
        "/rare", "/obj", "/nullv", "/nested", "/nested/value"};
    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore_threads = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
    });

    auto legacy = BuildMaterializeSnapshot(
        row_ranges, key_types, shared_paths, true, false);
    EXPECT_EQ(legacy.parquet.table->num_rows(), 11);
    EXPECT_FALSE(legacy.parquet.row_group_rows.empty());

    for (int worker_count : {1, 2, 4}) {
        SCOPED_TRACE(::testing::Message() << "worker_count=" << worker_count);
        executor_set_json_stats_build_thread_num(worker_count);
        auto parallel = BuildMaterializeSnapshot(
            row_ranges, key_types, shared_paths, true, true);
        ExpectMaterializeSnapshotsEqual(legacy, parallel, true);
    }
}

TEST(JsonStatsMaterializeTest,
     ParallelPreservesNonNulTerminatedJsonViewLength) {
    const std::string json = R"({"int":7,"shared":"value"})";
    std::string buffer = json;
    buffer.append(simdjson::SIMDJSON_PADDING, '\xAB');

    auto field_data = std::dynamic_pointer_cast<milvus::FieldDataJsonImpl>(
        milvus::storage::CreateFieldData(
            milvus::DataType::JSON, milvus::DataType::NONE, false));
    ASSERT_NE(field_data, nullptr);
    field_data->add_json_data({milvus::Json(buffer.data(), json.size())});

    std::map<JsonKey, JsonKeyLayoutType> key_types = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED},
        {JsonKey("/shared", JSONType::STRING), JsonKeyLayoutType::SHARED},
    };
    auto ranges = CreateJsonStatsRowRanges({field_data}, 1);
    auto legacy = BuildMaterializeSnapshot(
        ranges, key_types, {"/shared"}, false, false, 1);
    auto parallel = BuildMaterializeSnapshot(
        ranges, key_types, {"/shared"}, false, true, 1);

    ASSERT_NE(parallel.parquet.table, nullptr);
    EXPECT_EQ(parallel.parquet.table->num_rows(), 1);
    ExpectMaterializeSnapshotsEqual(legacy, parallel, true);
}

TEST(JsonStatsMaterializeTest, ParallelMatchesLegacyForEmptyInput) {
    std::vector<FieldDataPtr> field_datas = {
        CreateMaterializeJsonFieldData({}),
        CreateNullableMaterializeJsonFieldData({}, {}),
    };
    auto row_ranges = CreateJsonStatsRowRanges(field_datas, 3);
    ASSERT_TRUE(row_ranges.empty());

    std::map<JsonKey, JsonKeyLayoutType> key_types = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED},
        {JsonKey("/rare", JSONType::STRING), JsonKeyLayoutType::SHARED},
    };
    auto legacy =
        BuildMaterializeSnapshot(row_ranges, key_types, {}, true, false, 3);
    ASSERT_EQ(legacy.parquet.table, nullptr);

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore_threads = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
    });
    for (int worker_count : {1, 4}) {
        SCOPED_TRACE(::testing::Message() << "worker_count=" << worker_count);
        executor_set_json_stats_build_thread_num(worker_count);
        auto parallel =
            BuildMaterializeSnapshot(row_ranges, key_types, {}, true, true, 1);
        ExpectMaterializeSnapshotsEqual(legacy, parallel);
    }
}

TEST(JsonStatsMaterializeTest,
     ParallelMatchesLegacyForNullLikeRowsAndEmptyFieldData) {
    std::map<JsonKey, JsonKeyLayoutType> key_types = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED},
        {JsonKey("/text", JSONType::STRING), JsonKeyLayoutType::TYPED_NOT_ALL},
        {JsonKey("/rare", JSONType::STRING), JsonKeyLayoutType::SHARED},
    };
    std::vector<FieldDataPtr> field_datas = {
        CreateMaterializeJsonFieldData({}),
        CreateMaterializeJsonFieldData({"", "{}", "   "}),
        CreateNullableMaterializeJsonFieldData(
            {
                R"({"int":99,"text":"ignored","rare":"ignored"})",
                "",
                "{}",
                R"({"rare":"also-ignored"})",
            },
            {false, true, true, false}),
        CreateMaterializeJsonFieldData({}),
    };
    auto legacy_ranges = CreateJsonStatsRowRanges(field_datas, 2);
    auto legacy = BuildMaterializeSnapshot(
        legacy_ranges, key_types, {"/rare"}, true, false, 3);
    ASSERT_NE(legacy.parquet.table, nullptr);
    EXPECT_EQ(legacy.parquet.table->num_rows(), 7);
    EXPECT_TRUE(legacy.postings.empty());

    struct Scenario {
        int64_t range_rows;
        int64_t write_batch_rows;
        int worker_count;
    };
    const std::vector<Scenario> scenarios = {
        {1, 1, 1},
        {3, 2, 2},
        {64, 16, 4},
    };

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore_threads = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
    });
    for (const auto& scenario : scenarios) {
        SCOPED_TRACE(::testing::Message()
                     << "range_rows=" << scenario.range_rows
                     << ", write_batch_rows=" << scenario.write_batch_rows
                     << ", worker_count=" << scenario.worker_count);
        executor_set_json_stats_build_thread_num(scenario.worker_count);
        auto row_ranges =
            CreateJsonStatsRowRanges(field_datas, scenario.range_rows);
        auto parallel = BuildMaterializeSnapshot(row_ranges,
                                                 key_types,
                                                 {"/rare"},
                                                 true,
                                                 true,
                                                 scenario.write_batch_rows);
        ExpectMaterializeSnapshotsEqual(legacy, parallel);
    }
}

TEST(JsonStatsMaterializeTest,
     ParallelMatchesLegacyAcrossRangeAndWriterBatchMatrix) {
    auto dataset = CreateMixedMaterializeDataset();
    auto legacy_ranges = CreateJsonStatsRowRanges(dataset.field_datas, 9);
    auto legacy = BuildMaterializeSnapshot(
        legacy_ranges, dataset.key_types, dataset.shared_paths, true, false, 5);
    ASSERT_NE(legacy.parquet.table, nullptr);
    EXPECT_EQ(legacy.parquet.table->num_rows(), dataset.row_count);
    ASSERT_TRUE(legacy.postings.find("/dense") != legacy.postings.end());
    const auto& dense_postings = legacy.postings.at("/dense");
    ASSERT_EQ(dense_postings.size(), dataset.expected_dense_postings);
    for (size_t i = 1; i < dense_postings.size(); ++i) {
        EXPECT_LT(dense_postings[i - 1].first, dense_postings[i].first);
    }

    struct Scenario {
        int64_t range_rows;
        int64_t write_batch_rows;
        int worker_count;
    };
    const std::vector<Scenario> scenarios = {
        {1, 1, 4},
        {2, 17, 2},
        {7, 3, 4},
        {16, 64, 3},
        {128, 5, 4},
    };

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore_threads = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
    });
    for (const auto& scenario : scenarios) {
        SCOPED_TRACE(::testing::Message()
                     << "range_rows=" << scenario.range_rows
                     << ", write_batch_rows=" << scenario.write_batch_rows
                     << ", worker_count=" << scenario.worker_count);
        executor_set_json_stats_build_thread_num(scenario.worker_count);
        auto row_ranges =
            CreateJsonStatsRowRanges(dataset.field_datas, scenario.range_rows);
        auto parallel = BuildMaterializeSnapshot(row_ranges,
                                                 dataset.key_types,
                                                 dataset.shared_paths,
                                                 true,
                                                 true,
                                                 scenario.write_batch_rows);
        ExpectMaterializeSnapshotsEqual(legacy, parallel);
    }
}

TEST(JsonStatsMaterializeTest, ParallelMatchesLegacyWithSharedOnlySchema) {
    auto dataset = CreateMixedMaterializeDataset();
    for (auto& entry : dataset.key_types) {
        entry.second = JsonKeyLayoutType::SHARED;
    }
    dataset.shared_paths = {
        "/id",
        "/flag",
        "/text",
        "/score",
        "/arr",
        "/mixed",
        "/dense",
        "/nested",
        "/nested/value",
        "/a~1b",
        "/a~1b/~0key",
        "/empty_obj",
        "/nullv",
    };

    auto legacy = BuildMaterializeSnapshot(
        CreateJsonStatsRowRanges(dataset.field_datas, 6),
        dataset.key_types,
        dataset.shared_paths,
        true,
        false,
        5);
    ASSERT_NE(legacy.parquet.table, nullptr);
    ASSERT_EQ(legacy.parquet.table->num_columns(), 1);
    ASSERT_EQ(legacy.postings.at("/dense").size(),
              dataset.expected_dense_postings);

    struct Scenario {
        int64_t range_rows;
        int64_t write_batch_rows;
        int worker_count;
    };
    const std::vector<Scenario> scenarios = {
        {1, 1, 1},
        {7, 3, 4},
        {128, 64, 4},
    };

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto restore_threads = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
    });
    for (const auto& scenario : scenarios) {
        SCOPED_TRACE(::testing::Message()
                     << "range_rows=" << scenario.range_rows
                     << ", write_batch_rows=" << scenario.write_batch_rows
                     << ", worker_count=" << scenario.worker_count);
        executor_set_json_stats_build_thread_num(scenario.worker_count);
        auto parallel = BuildMaterializeSnapshot(
            CreateJsonStatsRowRanges(dataset.field_datas, scenario.range_rows),
            dataset.key_types,
            dataset.shared_paths,
            true,
            true,
            scenario.write_batch_rows);
        ASSERT_EQ(parallel.parquet.table->num_columns(), 1);
        ExpectMaterializeSnapshotsEqual(legacy, parallel);
    }
}

TEST(JsonStatsMaterializeTest,
     TinyMemoryBudgetMatchesLegacyForMultipleAndOversizedChunks) {
    auto legacy_dataset = CreateMixedMaterializeDataset();
    auto parallel_dataset = CreateMixedMaterializeDataset();
    auto legacy = BuildMaterializeSnapshot(
        CreateJsonStatsRowRanges(legacy_dataset.field_datas, 8),
        legacy_dataset.key_types,
        legacy_dataset.shared_paths,
        true,
        false,
        5);

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto& budget = JsonStatsBuildMemoryBudget::GetInstance();
    ASSERT_EQ(budget.InflightBytes(), 0);
    auto original_capacity = budget.CapacityBytes();
    auto restore_resources = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
        executor_set_json_stats_build_max_inflight_bytes(
            static_cast<int64_t>(original_capacity));
    });

    executor_set_json_stats_build_thread_num(4);
    executor_set_json_stats_build_max_inflight_bytes(1);

    auto many_chunks = BuildMaterializeSnapshot(
        CreateJsonStatsRowRanges(parallel_dataset.field_datas, 1),
        parallel_dataset.key_types,
        parallel_dataset.shared_paths,
        true,
        true,
        2);
    ExpectMaterializeSnapshotsEqual(legacy, many_chunks);
    EXPECT_EQ(budget.InflightBytes(), 0);

    auto oversized_dataset = CreateMixedMaterializeDataset();
    auto one_oversized_chunk = BuildMaterializeSnapshot(
        CreateJsonStatsRowRanges(oversized_dataset.field_datas,
                                 oversized_dataset.row_count),
        oversized_dataset.key_types,
        oversized_dataset.shared_paths,
        true,
        true,
        64);
    ExpectMaterializeSnapshotsEqual(legacy, one_oversized_chunk);
    EXPECT_EQ(budget.InflightBytes(), 0);
}

TEST(JsonStatsMaterializeTest, ConcurrentBuildsSharingExecutorMatchLegacy) {
    auto legacy_dataset = CreateMixedMaterializeDataset();
    auto first_dataset = CreateMixedMaterializeDataset();
    auto second_dataset = CreateMixedMaterializeDataset();
    auto legacy = BuildMaterializeSnapshot(
        CreateJsonStatsRowRanges(legacy_dataset.field_datas, 8),
        legacy_dataset.key_types,
        legacy_dataset.shared_paths,
        true,
        false,
        5);

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto& budget = JsonStatsBuildMemoryBudget::GetInstance();
    ASSERT_EQ(budget.InflightBytes(), 0);
    auto original_capacity = budget.CapacityBytes();
    auto restore_resources = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
        executor_set_json_stats_build_max_inflight_bytes(
            static_cast<int64_t>(original_capacity));
    });
    executor_set_json_stats_build_thread_num(4);
    executor_set_json_stats_build_max_inflight_bytes(1);

    auto first_future = std::async(std::launch::async, [&]() {
        return BuildMaterializeSnapshot(
            CreateJsonStatsRowRanges(first_dataset.field_datas, 1),
            first_dataset.key_types,
            first_dataset.shared_paths,
            true,
            true,
            2);
    });
    auto second_future = std::async(std::launch::async, [&]() {
        return BuildMaterializeSnapshot(
            CreateJsonStatsRowRanges(second_dataset.field_datas, 13),
            second_dataset.key_types,
            second_dataset.shared_paths,
            true,
            true,
            11);
    });

    ASSERT_EQ(first_future.wait_for(std::chrono::seconds(30)),
              std::future_status::ready);
    ASSERT_EQ(second_future.wait_for(std::chrono::seconds(30)),
              std::future_status::ready);
    auto first = first_future.get();
    auto second = second_future.get();
    ExpectMaterializeSnapshotsEqual(legacy, first);
    ExpectMaterializeSnapshotsEqual(legacy, second);
    ExpectMaterializeSnapshotsEqual(first, second);
    EXPECT_EQ(budget.InflightBytes(), 0);
}

TEST(JsonStatsMaterializeTest,
     EightConcurrentBuildsWithTinyBudgetAndFailuresComplete) {
    constexpr int kWorkerCount = 8;
    constexpr int kConcurrentBuildCount = 8;
    constexpr int kStressRounds = 20;
    constexpr int kRowCount = 33;
    constexpr auto kRoundTimeout = std::chrono::seconds(30);

    const std::map<JsonKey, JsonKeyLayoutType> key_types = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED},
    };

    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto& budget = JsonStatsBuildMemoryBudget::GetInstance();
    ASSERT_EQ(budget.InflightBytes(), 0);
    auto original_capacity = budget.CapacityBytes();
    auto restore_resources = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
        executor_set_json_stats_build_max_inflight_bytes(
            static_cast<int64_t>(original_capacity));
    });
    executor_set_json_stats_build_thread_num(kWorkerCount);
    executor_set_json_stats_build_max_inflight_bytes(1);

    for (int round = 0; round < kStressRounds; ++round) {
        SCOPED_TRACE(::testing::Message() << "round=" << round);
        std::barrier<> start_barrier(kConcurrentBuildCount + 1);
        std::vector<std::future<std::string>> build_futures;
        std::vector<bool> expect_failure;
        build_futures.reserve(kConcurrentBuildCount);
        expect_failure.reserve(kConcurrentBuildCount);

        for (int build = 0; build < kConcurrentBuildCount; ++build) {
            std::vector<std::string> rows;
            rows.reserve(kRowCount);
            for (int row = 0; row < kRowCount; ++row) {
                rows.push_back(fmt::format(R"({{"int":{}}})", row));
            }

            const bool inject_failure = build % 2 != 0;
            if (inject_failure) {
                // Rotate failures across the first, middle, and last ranges so
                // exception cleanup is exercised after different amounts of
                // budget handoff and completed work.
                const int failure_slot = (round + build / 2) % 3;
                const int failure_row = failure_slot == 0   ? 0
                                        : failure_slot == 1 ? kRowCount / 2
                                                            : kRowCount - 1;
                rows[failure_row] = R"({"int":)";
            }
            expect_failure.push_back(inject_failure);

            std::vector<FieldDataPtr> field_datas = {
                CreateMaterializeJsonFieldData(rows),
            };
            auto row_ranges =
                CreateJsonStatsRowRanges(field_datas, 1 + (round + build) % 7);
            build_futures.emplace_back(std::async(
                std::launch::async,
                [&start_barrier,
                 row_ranges = std::move(row_ranges),
                 key_types,
                 write_batch_size = 1 + build % 5]() mutable {
                    start_barrier.arrive_and_wait();
                    auto test_index =
                        CreateMaterializeTestIndex(false, write_batch_size);
                    BuildKeyStatsAccessor::Prepare(
                        *test_index.stats, key_types, kRowCount);
                    try {
                        BuildKeyStatsAccessor::CallParallel(
                            *test_index.stats, row_ranges, false);
                        BuildKeyStatsAccessor::Finish(*test_index.stats);
                        return std::string{};
                    } catch (const std::exception& e) {
                        return std::string(e.what());
                    } catch (...) {
                        return std::string("non-standard exception");
                    }
                }));
        }

        start_barrier.arrive_and_wait();
        const auto deadline = std::chrono::steady_clock::now() + kRoundTimeout;
        for (int build = 0; build < kConcurrentBuildCount; ++build) {
            ASSERT_EQ(build_futures[build].wait_until(deadline),
                      std::future_status::ready)
                << "concurrent json stats build timed out: round=" << round
                << ", build=" << build;
        }

        for (int build = 0; build < kConcurrentBuildCount; ++build) {
            auto error = build_futures[build].get();
            if (expect_failure[build]) {
                EXPECT_NE(error.find("Failed to parse Json"), std::string::npos)
                    << "expected injected parse failure: round=" << round
                    << ", build=" << build << ", error=" << error;
            } else {
                EXPECT_TRUE(error.empty())
                    << "valid concurrent build failed: round=" << round
                    << ", build=" << build << ", error=" << error;
            }
        }
        EXPECT_EQ(budget.InflightBytes(), 0)
            << "transient budget leaked after round " << round;
    }
}

TEST(JsonStatsMaterializeTest, ParallelRethrowsLegacyParseError) {
    std::map<JsonKey, JsonKeyLayoutType> key_types = {
        {JsonKey("/int", JSONType::INT64), JsonKeyLayoutType::TYPED},
    };
    auto original_thread_num =
        milvus::futures::getJsonStatsBuildExecutor()->numThreads();
    auto& budget = JsonStatsBuildMemoryBudget::GetInstance();
    ASSERT_EQ(budget.InflightBytes(), 0);
    auto original_capacity = budget.CapacityBytes();
    auto restore_resources = folly::makeGuard([&]() {
        executor_set_json_stats_build_thread_num(
            static_cast<int>(original_thread_num));
        executor_set_json_stats_build_max_inflight_bytes(
            static_cast<int64_t>(original_capacity));
    });
    executor_set_json_stats_build_max_inflight_bytes(1);

    for (int error_row : {0, 4, 8}) {
        SCOPED_TRACE(::testing::Message() << "error_row=" << error_row);
        std::vector<std::string> rows;
        for (int row = 0; row < 9; ++row) {
            rows.push_back(fmt::format(R"({{"int":{}}})", row));
        }
        rows[error_row] = R"({"int":)";
        std::vector<FieldDataPtr> field_datas = {
            CreateMaterializeJsonFieldData(rows),
        };
        auto row_ranges = CreateJsonStatsRowRanges(field_datas, 2);
        ASSERT_EQ(row_ranges.size(), 5);

        auto capture_error = [&](bool parallel) {
            auto test_index = CreateMaterializeTestIndex(false, 3);
            BuildKeyStatsAccessor::Prepare(*test_index.stats, key_types, 9);
            try {
                if (parallel) {
                    BuildKeyStatsAccessor::CallParallel(
                        *test_index.stats, row_ranges, false);
                } else {
                    BuildKeyStatsAccessor::CallLegacy(
                        *test_index.stats, row_ranges, false);
                }
            } catch (const std::exception& e) {
                return std::string(e.what());
            }
            return std::string{};
        };

        auto legacy_error = capture_error(false);
        ASSERT_FALSE(legacy_error.empty());
        EXPECT_NE(legacy_error.find("Failed to parse Json"), std::string::npos);
        for (int worker_count : {1, 2, 4}) {
            SCOPED_TRACE(::testing::Message()
                         << "worker_count=" << worker_count);
            executor_set_json_stats_build_thread_num(worker_count);
            auto parallel_error = capture_error(true);
            ASSERT_FALSE(parallel_error.empty());
            EXPECT_EQ(parallel_error, legacy_error);
            EXPECT_EQ(budget.InflightBytes(), 0);
        }
    }

    std::vector<FieldDataPtr> valid_field_datas = {
        CreateMaterializeJsonFieldData(
            {R"({"int":1})", R"({"int":2})", R"({"int":3})"}),
    };
    auto valid_ranges = CreateJsonStatsRowRanges(valid_field_datas, 1);
    auto valid_legacy =
        BuildMaterializeSnapshot(valid_ranges, key_types, {}, false, false, 2);
    auto valid_parallel =
        BuildMaterializeSnapshot(valid_ranges, key_types, {}, false, true, 2);
    ExpectMaterializeSnapshotsEqual(valid_legacy, valid_parallel);
    EXPECT_EQ(budget.InflightBytes(), 0);
}

class JsonKeyStatsTest : public ::testing::TestWithParam<bool> {
 protected:
    void
    Init(int64_t collection_id,
         int64_t partition_id,
         int64_t segment_id,
         int64_t field_id,
         int64_t index_build_id,
         int64_t index_version,
         int64_t size) {
        proto::schema::FieldSchema field_schema;
        field_schema.set_data_type(proto::schema::DataType::JSON);
        field_schema.set_nullable(nullable_);
        auto field_meta = storage::FieldDataMeta{
            collection_id, partition_id, segment_id, field_id, field_schema};
        auto index_meta = storage::IndexMeta{
            segment_id, field_id, index_build_id, index_version};

        data_ = GenerateJsons(size);
        auto field_data =
            storage::CreateFieldData(DataType::JSON, DataType::NONE, nullable_);
        if (nullable_) {
            valid_data.reserve(size_);
            for (size_t i = 0; i < size_; i++) {
                if (i % 2 == 0) {
                    valid_data.push_back(true);
                } else {
                    valid_data.push_back(false);
                }
            }

            int byteSize = (size_ + 7) / 8;
            uint8_t* valid_data_ = new uint8_t[byteSize];
            for (int i = 0; i < size_; i++) {
                bool value = valid_data[i];
                int byteIndex = i / 8;
                int bitIndex = i % 8;
                if (value) {
                    valid_data_[byteIndex] |= (1 << bitIndex);
                } else {
                    valid_data_[byteIndex] &= ~(1 << bitIndex);
                }
            }
            field_data->FillFieldData(
                data_.data(), valid_data_, data_.size(), 0);
            delete[] valid_data_;
        } else {
            field_data->FillFieldData(data_.data(), data_.size());
        }

        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        storage::InsertData insert_data(payload_reader);
        insert_data.SetFieldDataMeta(field_meta);
        insert_data.SetTimestamps(0, 100);

        auto serialized_bytes = insert_data.Serialize(storage::Remote);

        auto log_path = fmt::format("/{}/{}/{}/{}/{}/{}",
                                    TestLocalPath,
                                    collection_id,
                                    partition_id,
                                    segment_id,
                                    field_id,
                                    0);
        chunk_manager_->Write(
            log_path, serialized_bytes.data(), serialized_bytes.size());

        storage::FileManagerContext ctx(
            field_meta, index_meta, chunk_manager_, fs_);
        std::vector<std::string> index_files;

        Config config;
        config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};

        auto build_index = std::make_shared<JsonKeyStats>(ctx, false);
        build_index->Build(config);

        const auto upload_stats = build_index->Upload(config);
        ASSERT_GT(upload_stats.MemSize(), 0);
        int64_t serialized_size = 0;
        for (const auto& file : upload_stats.Files()) {
            serialized_size += file.file_size;
            index_files.push_back(file.file_name);
        }
        ASSERT_GT(serialized_size, 0);
        ASSERT_FALSE(index_files.empty());

        config["index_files"] = index_files;
        config[milvus::LOAD_PRIORITY] =
            milvus::proto::common::LoadPriority::HIGH;
        config[milvus::index::ENABLE_MMAP] = true;
        config[milvus::index::MMAP_FILE_PATH] = TestLocalPath + "mmap-file";
        config[STATS_BASE_PATH_KEY] =
            storage::GenRemoteJsonStatsPathPrefix(chunk_manager_,
                                                  index_build_id,
                                                  index_version,
                                                  collection_id,
                                                  partition_id,
                                                  segment_id,
                                                  field_id);
        index_ = std::make_shared<JsonKeyStats>(ctx, true);
        index_->Load(milvus::tracer::TraceContext{}, config);
    }

    void
    SetUp() override {
        nullable_ = GetParam();
        type_ = DataType::JSON;
        int64_t collection_id = 1;
        int64_t partition_id = 2;
        int64_t segment_id = 3;
        field_id_ = 101;
        int64_t index_build_id = GenerateRandomInt64(1, 100000);
        int64_t index_version = 1;
        size_ = 1000;  // Use a larger size for better testing
        auto storage_config =
            std::make_shared<milvus_storage::api::Properties>();
        (*storage_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*storage_config)[PROPERTY_FS_ROOT_PATH] = std::string(TestLocalPath);
        chunk_manager_ = storage::CreateChunkManager(storage_config);

        fs_ = milvus::segcore::GetDefaultArrowFileSystem();

        Init(collection_id,
             partition_id,
             segment_id,
             field_id_,
             index_build_id,
             index_version,
             size_);
    }

    virtual ~JsonKeyStatsTest() override {
    }

 public:
    std::shared_ptr<JsonKeyStats> index_;
    DataType type_;
    bool nullable_;
    size_t size_;
    int64_t field_id_;
    FixedVector<bool> valid_data;
    std::vector<milvus::Json> data_;
    std::vector<std::string> json_col;
    std::shared_ptr<storage::ChunkManager> chunk_manager_;
    milvus_storage::ArrowFileSystemPtr fs_;
};

INSTANTIATE_TEST_SUITE_P(JsonKeyStatsTestSuite,
                         JsonKeyStatsTest,
                         ::testing::Values(true, false));

TEST_P(JsonKeyStatsTest, TestBasicOperations) {
    // Test Count
    EXPECT_EQ(index_->Count(), size_);
}

TEST_P(JsonKeyStatsTest, TestExecuteForSharedData) {
    std::string path = "/int_shared";
    int count = 0;
    PinWrapper<BsonInvertedIndex*> bson_index{nullptr};
    index_->ExecuteForSharedData(
        nullptr,
        bson_index,
        path,
        [&](BsonView bson, uint32_t row_id, uint32_t offset) { count++; });
    std::cout << "count: " << count << std::endl;
    if (nullable_) {
        EXPECT_EQ(count, 100);
    } else {
        EXPECT_EQ(count, 200);
    }
}

TEST_P(JsonKeyStatsTest, TestExecutorForGettingValid) {
    std::string path = "/int";
    TargetBitmap valid_res(size_, true);
    TargetBitmapView valid_res_view(valid_res);
    auto shredding_fields = index_->GetShreddingFields(path);
    for (const auto& field : shredding_fields) {
        auto processed_size =
            index_->ExecutorForGettingValid(nullptr, field, valid_res_view);
        EXPECT_EQ(processed_size, size_);
    }
    std::cout << "can not skip shared" << std::endl;
    PinWrapper<BsonInvertedIndex*> bson_index{nullptr};
    index_->ExecuteForSharedData(
        nullptr,
        bson_index,
        path,
        [&](BsonView bson, uint32_t row_id, uint32_t offset) {
            valid_res[row_id] = true;
        });
    std::cout << "valid_res.count(): " << valid_res.count() << std::endl;
    if (nullable_) {
        EXPECT_EQ(valid_res.count(), 400);
    } else {
        EXPECT_EQ(valid_res.count(), 800);
    }
}

TEST_P(JsonKeyStatsTest, TestExecutorForShreddingData) {
    std::string path = "/int";
    TargetBitmap res(size_);
    TargetBitmap valid_res(size_, true);
    TargetBitmapView res_view(res);
    TargetBitmapView valid_res_view(valid_res);

    auto func = [](const int64_t* data,
                   ValidityView valid_data,
                   const int size,
                   TargetBitmapView res,
                   TargetBitmapView valid_res) {
        for (int i = 0; i < size; i++) {
            if (valid_data[i]) {
                res[i] = true;
                valid_res[i] = true;
            }
        }
    };

    auto field_name = *(index_->GetShreddingFields(path).begin());
    std::cout << "field_name: " << field_name << std::endl;
    int processed_size = index_->ExecutorForShreddingData<int64_t>(
        nullptr, field_name, func, nullptr, res_view, valid_res_view);
    std::cout << "processed_size: " << processed_size << std::endl;
    EXPECT_EQ(processed_size, size_);

    if (nullable_) {
        EXPECT_EQ(res.count(), 400);
    } else {
        EXPECT_EQ(res.count(), 800);
    }

    TargetBitmap skipped_res(size_, true);
    TargetBitmap skipped_valid_res(size_, true);
    processed_size = index_->ExecutorForShreddingData<int64_t>(
        nullptr,
        field_name,
        func,
        [](const SkipIndex&, std::string, int) { return true; },
        TargetBitmapView(skipped_res),
        TargetBitmapView(skipped_valid_res));
    EXPECT_EQ(processed_size, size_);
    const auto expected_valid_count = nullable_ ? 400 : 800;
    EXPECT_EQ(skipped_res.count(), expected_valid_count);
    EXPECT_EQ(skipped_valid_res.count(), expected_valid_count);
}

TEST_P(JsonKeyStatsTest, TestGetShreddingFields) {
    std::string pointer = "/int";
    auto fields = index_->GetShreddingFields(pointer);
    EXPECT_FALSE(fields.empty());

    std::vector<JSONType> types = {JSONType::INT64};
    auto typed_fields = index_->GetShreddingFields(pointer, types);
    EXPECT_FALSE(typed_fields.empty());
}

class JsonKeyStatsUploadLoadTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        collection_id_ = 1;
        partition_id_ = 2;
        segment_id_ = 3;
        field_id_ = 101;
        index_build_id_ = GenerateRandomInt64(1, 100000);
        index_version_ = 10000;
        root_path_ = TestLocalPath;

        auto storage_config =
            std::make_shared<milvus_storage::api::Properties>();
        (*storage_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*storage_config)[PROPERTY_FS_ROOT_PATH] = std::string(root_path_);
        chunk_manager_ = storage::CreateChunkManager(storage_config);

        fs_ = milvus::segcore::GetDefaultArrowFileSystem();
    }

    void
    TearDown() override {
    }

    void
    InitContext() {
        proto::schema::FieldSchema field_schema;
        field_schema.set_data_type(proto::schema::DataType::JSON);
        field_schema.set_nullable(false);
        field_meta_ = storage::FieldDataMeta{collection_id_,
                                             partition_id_,
                                             segment_id_,
                                             field_id_,
                                             field_schema};
        index_meta_ = storage::IndexMeta{
            segment_id_, field_id_, index_build_id_, index_version_};
    }

    void
    PrepareData(const std::vector<std::string>& json_strings) {
        data_.clear();
        for (const auto& str : json_strings) {
            data_.push_back(milvus::Json(simdjson::padded_string(str)));
        }
    }

    void
    BuildAndUpload(int64_t lack_binlog_rows = 0) {
        auto field_data =
            storage::CreateFieldData(DataType::JSON, DataType::NONE, false);
        field_data->FillFieldData(data_.data(), data_.size());

        auto payload_reader =
            std::make_shared<milvus::storage::PayloadReader>(field_data);
        storage::InsertData insert_data(payload_reader);
        insert_data.SetFieldDataMeta(field_meta_);
        insert_data.SetTimestamps(0, 100);

        auto serialized_bytes = insert_data.Serialize(storage::Remote);

        auto log_path = fmt::format("/{}/{}/{}/{}/{}/{}",
                                    root_path_,
                                    collection_id_,
                                    partition_id_,
                                    segment_id_,
                                    field_id_,
                                    0);
        chunk_manager_->Write(
            log_path, serialized_bytes.data(), serialized_bytes.size());

        storage::FileManagerContext ctx(
            field_meta_, index_meta_, chunk_manager_, fs_);

        Config config;
        config[INSERT_FILES_KEY] = std::vector<std::string>{log_path};
        config[INDEX_NUM_ROWS_KEY] =
            static_cast<int64_t>(data_.size()) + lack_binlog_rows;

        build_index_ = std::make_shared<JsonKeyStats>(ctx, false);
        build_index_->Build(config);

        const auto upload_stats = build_index_->Upload(config);
        ASSERT_GT(upload_stats.MemSize(), 0);
        int64_t serialized_size = 0;
        index_files_.clear();
        for (const auto& file : upload_stats.Files()) {
            serialized_size += file.file_size;
            index_files_.push_back(file.file_name);
        }
        ASSERT_GT(serialized_size, 0);
        ASSERT_FALSE(index_files_.empty());
    }

    void
    Load(const std::string& warmup_policy = "",
         OpContext* op_ctx = nullptr,
         std::optional<bool> use_async = std::nullopt) {
        storage::FileManagerContext ctx(
            field_meta_, index_meta_, chunk_manager_, fs_);
        Config config;
        config["index_files"] = index_files_;
        config[milvus::index::ENABLE_MMAP] = true;
        config[milvus::index::MMAP_FILE_PATH] = TestLocalPath + "mmap-file";
        config[milvus::LOAD_PRIORITY] =
            milvus::proto::common::LoadPriority::HIGH;
        if (!warmup_policy.empty()) {
            config[milvus::index::WARMUP] = warmup_policy;
        }
        config[STATS_BASE_PATH_KEY] =
            storage::GenRemoteJsonStatsPathPrefix(chunk_manager_,
                                                  index_build_id_,
                                                  index_version_,
                                                  collection_id_,
                                                  partition_id_,
                                                  segment_id_,
                                                  field_id_);
        ctx.use_async_load = use_async;
        load_index_ = std::make_shared<JsonKeyStats>(ctx, true);
        load_index_->Load(milvus::tracer::TraceContext{}, config, op_ctx);
    }

    void
    VerifyBasicOperations() {
        EXPECT_EQ(load_index_->Count(), data_.size());
        EXPECT_EQ(load_index_->Count(), data_.size());
    }

    void
    VerifyPathInShared(const std::string& path) {
        TargetBitmap bitset(data_.size());
        TargetBitmapView bitset_view(bitset);
        PinWrapper<BsonInvertedIndex*> bson_index{nullptr};
        load_index_->ExecuteForSharedData(
            nullptr,
            bson_index,
            path,
            [&](BsonView bson, uint32_t row_id, uint32_t offset) {
                bitset[row_id] = true;
            });
        EXPECT_GT(bitset.size(), 0);
    }

    void
    VerifyPathInShredding(const std::string& path) {
        auto fields = load_index_->GetShreddingFields(path);
        EXPECT_GT(fields.size(), 0);
    }

    void
    VerifyJsonType(const std::string& path, JSONType expected_type) {
        auto type = load_index_->GetShreddingJsonType(path);
        EXPECT_EQ(int(type), int(expected_type));
    }

 public:
    int64_t collection_id_;
    int64_t partition_id_;
    int64_t segment_id_;
    int64_t field_id_;
    int64_t index_build_id_;
    int64_t index_version_;
    std::string root_path_;
    storage::FieldDataMeta field_meta_;
    storage::IndexMeta index_meta_;
    std::vector<milvus::Json> data_;
    std::shared_ptr<storage::ChunkManager> chunk_manager_;
    std::shared_ptr<JsonKeyStats> build_index_;
    std::shared_ptr<JsonKeyStats> load_index_;
    std::vector<std::string> index_files_;
    milvus_storage::ArrowFileSystemPtr fs_;
};

class JsonStatsAsyncFileSystem : public arrow::fs::SubTreeFileSystem {
 public:
    explicit JsonStatsAsyncFileSystem(milvus_storage::ArrowFileSystemPtr fs)
        : SubTreeFileSystem("", std::move(fs)) {
    }

    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const std::string& path) override {
        if (path.find(JSON_STATS_SHREDDING_DATA_PATH) != std::string::npos)
            ++sync_footer_opens;
        if (auto it = footer_files.find(path); it != footer_files.end())
            return std::static_pointer_cast<arrow::io::RandomAccessFile>(
                it->second);
        return SubTreeFileSystem::OpenInputFile(path);
    }

    arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFileAsync(const std::string& path) override {
        ++async_opens;
        if (on_async_open)
            on_async_open();
        if (held_open.is_valid())
            return held_open;
        return SubTreeFileSystem::OpenInputFileAsync(path);
    }

    std::atomic<size_t> async_opens{0};
    std::map<std::string, std::shared_ptr<test::ControlledDirectReadFile>>
        footer_files;
    std::atomic<size_t> sync_footer_opens{0};
    std::function<void()> on_async_open;
    arrow::Future<std::shared_ptr<arrow::io::RandomAccessFile>> held_open;
};

class JsonStatsPreparationTest : public JsonKeyStatsUploadLoadTest,
                                 public ::testing::WithParamInterface<
                                     std::tuple<bool, bool, std::string>> {
 protected:
    void
    SetUp() override {
        JsonKeyStatsUploadLoadTest::SetUp();
        auto& singleton = storage::LoonFFIPropertiesSingleton::GetInstance();
        previous_backends_ = singleton.GetParquetReaderBackends();
        const auto& backend = std::get<2>(GetParam());
        singleton.SetParquetReaderBackends({backend, backend});
    }

    void
    TearDown() override {
        storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetParquetReaderBackends(previous_backends_);
        JsonKeyStatsUploadLoadTest::TearDown();
    }

    storage::ParquetReaderBackends previous_backends_;
};

TEST_P(JsonStatsPreparationTest, PinsModeAndPreservesLegacyLayout) {
    const auto [use_async, with_meta, reader_backend] = GetParam();
    InitContext();
    PrepareData({R"({"int": 1, "array": [1]})", R"({"int": 2, "array": [2]})"});
    BuildAndUpload();
    const auto prefix = storage::GenRemoteJsonStatsPathPrefix(chunk_manager_,
                                                              index_build_id_,
                                                              index_version_,
                                                              collection_id_,
                                                              partition_id_,
                                                              segment_id_,
                                                              field_id_);
    size_t parquet_files = 0;
    for (const auto& file : index_files_) {
        if (file.find(JSON_STATS_SHREDDING_DATA_PATH) == std::string::npos)
            continue;
        ++parquet_files;
        if (!with_meta) {
            // Emulate old artifacts with layout metadata in the Parquet footer.
            auto input = fs_->OpenInputFile(prefix + "/" + file).ValueOrDie();
            std::unique_ptr<parquet::arrow::FileReader> reader;
            ASSERT_TRUE(parquet::arrow::OpenFile(
                            input, arrow::default_memory_pool(), &reader)
                            .ok());
            std::shared_ptr<arrow::Table> table;
            ASSERT_TRUE(reader->ReadTable(&table).ok());
            auto metadata = std::make_shared<arrow::KeyValueMetadata>();
            metadata->Append(JSON_STATS_META_KEY_LAYOUT_TYPE_MAP,
                             R"({"/int_INT64":"TYPED"})");
            table = table->ReplaceSchemaMetadata(nullptr);
            reader.reset();
            ASSERT_TRUE(input->Close().ok());
            auto output =
                fs_->OpenOutputStream(prefix + "/" + file).ValueOrDie();
            auto writer = parquet::arrow::FileWriter::Open(
                              *table->schema(),
                              arrow::default_memory_pool(),
                              output,
                              parquet::default_writer_properties(),
                              parquet::ArrowWriterProperties::Builder()
                                  .store_schema()
                                  ->build())
                              .ValueOrDie();
            ASSERT_TRUE(writer->AddKeyValueMetadata(metadata).ok());
            ASSERT_TRUE(writer->WriteTable(*table, table->num_rows()).ok());
            ASSERT_TRUE(writer->Close().ok());
            ASSERT_TRUE(output->Close().ok());
        }
    }
    if (!with_meta) {
        std::erase(index_files_, std::string(JSON_STATS_META_FILE_NAME));
    }
    auto fs = std::make_shared<JsonStatsAsyncFileSystem>(fs_);
    for (const auto& name : index_files_) {
        if (name.find(JSON_STATS_SHREDDING_DATA_PATH) == std::string::npos)
            continue;
        auto file = fs_->OpenInputFile(prefix + "/" + name).ValueOrDie();
        auto bytes = file->ReadAt(0, file->GetSize().ValueOrDie()).ValueOrDie();
        fs->footer_files.emplace(
            prefix + "/" + name,
            std::make_shared<test::ControlledDirectReadFile>(
                std::vector<uint8_t>(bytes->data(),
                                     bytes->data() + bytes->size())));
    }
    fs_ = fs;
    const bool previous = milvus::storage::LoadAsyncReadEnabled();
    auto restore = folly::makeGuard(
        [&] { milvus::storage::SetLoadAsyncReadEnabled(previous); });
    // Explicit context mode must survive the opposite global rollout setting.
    milvus::storage::SetLoadAsyncReadEnabled(!use_async);
    OpContext operation;
    operation.runtime_load_priority = LoadSchedulingPriority::Low;
    Load("disable", &operation, use_async);
    EXPECT_EQ(load_index_->Count(), data_.size());
    EXPECT_FALSE(load_index_->GetShreddingFields("/int").empty());
    EXPECT_EQ(fs->async_opens.load() > 0, use_async);
    EXPECT_EQ(fs->sync_footer_opens.load(), parquet_files);
    const bool is_rust_backend = (reader_backend == "rust");
    for (const auto& [path, file] : fs->footer_files) {
        if (use_async) {
            EXPECT_TRUE(!file->DirectReadCalls().empty() ||
                        file->AsyncReadCalls() > 0);
            EXPECT_EQ(file->ReadAtCalls(), 0);
        } else if (is_rust_backend) {
            // Rust Parquet shares its NonBlockingRandomAccessFile path across
            // sync open() and open_async() (matching Vortex), so footer reads
            // still issue ReadAtAsyncInto when the file supports it.
            EXPECT_FALSE(file->DirectReadCalls().empty());
            EXPECT_EQ(file->ReadAtCalls(), 0);
        } else {
            EXPECT_TRUE(file->DirectReadCalls().empty() &&
                        file->AsyncReadCalls() == 0);
        }
    }
    VerifyPathInShredding("/int");
    VerifyPathInShared("/array");
}

TEST_P(JsonStatsPreparationTest, FailedPreparationCanBeRetried) {
    const auto [use_async, with_meta, reader_backend] = GetParam();
    (void)reader_backend;
    InitContext();
    PrepareData({R"({"int": 1})", R"({"int": 2})"});
    BuildAndUpload();
    const auto prefix = storage::GenRemoteJsonStatsPathPrefix(chunk_manager_,
                                                              index_build_id_,
                                                              index_version_,
                                                              collection_id_,
                                                              partition_id_,
                                                              segment_id_,
                                                              field_id_);
    if (!with_meta)
        std::erase(index_files_, std::string(JSON_STATS_META_FILE_NAME));
    const auto file =
        with_meta ? std::string(JSON_STATS_META_FILE_NAME)
                  : *std::find_if(
                        index_files_.begin(),
                        index_files_.end(),
                        [](const auto& name) {
                            return name.find(JSON_STATS_SHREDDING_DATA_PATH) !=
                                   std::string::npos;
                        });
    const auto path = prefix + "/" + file;
    auto input = fs_->OpenInputFile(path).ValueOrDie();
    const auto bytes =
        input->ReadAt(0, input->GetSize().ValueOrDie()).ValueOrDie();
    ASSERT_TRUE(input->Close().ok());
    auto restore = folly::makeGuard([&] {
        auto output = fs_->OpenOutputStream(path).ValueOrDie();
        EXPECT_TRUE(output->Write(bytes).ok());
        EXPECT_TRUE(output->Close().ok());
    });
    auto output = fs_->OpenOutputStream(path).ValueOrDie();
    ASSERT_TRUE(output->Write("{", 1).ok());
    ASSERT_TRUE(output->Close().ok());
    EXPECT_THROW(Load("disable", nullptr, use_async), SegcoreError);
    output = fs_->OpenOutputStream(path).ValueOrDie();
    ASSERT_TRUE(output->Write(bytes).ok());
    ASSERT_TRUE(output->Close().ok());
    restore.dismiss();
    // Direct callers may provide only a ChunkManager in FileManagerContext.
    fs_.reset();
    Load("disable", nullptr, use_async);
    EXPECT_EQ(load_index_->Count(), data_.size());
}

INSTANTIATE_TEST_SUITE_P(
    JsonStatsPreparationModes,
    JsonStatsPreparationTest,
    ::testing::Combine(::testing::Bool(),
                       ::testing::Bool(),
                       ::testing::Values(std::string("cpp"),
                                         std::string("rust"))));

TEST_F(JsonKeyStatsUploadLoadTest, TranslatorRoutesExternalAutoToRustBackend) {
    using milvus::segcore::storagev2translator::JsonStatsLoadInfo;
    using milvus::segcore::storagev2translator::JsonStatsTranslator;

    InitContext();
    PrepareData({R"({"int": 1, "array": [1]})", R"({"int": 2, "array": [2]})"});
    BuildAndUpload();
    const auto prefix = storage::GenRemoteJsonStatsPathPrefix(chunk_manager_,
                                                              index_build_id_,
                                                              index_version_,
                                                              collection_id_,
                                                              partition_id_,
                                                              segment_id_,
                                                              field_id_);

    auto info = std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
    info->set_collectionid(collection_id_);
    info->set_partitionid(partition_id_);
    info->set_fieldid(field_id_);
    info->set_buildid(index_build_id_);
    info->set_version(index_version_);
    *info->mutable_schema() = field_meta_.field_schema;
    for (const auto& file : index_files_) {
        info->add_files(file);
    }
    info->set_load_priority(proto::common::LoadPriority::HIGH);
    info->set_enable_mmap(true);
    info->set_mmap_dir_path(TestLocalPath + "mmap-file");
    info->set_warmup_policy("disable");
    info->set_base_path(prefix);

    auto make_tracking_fs = [&] {
        auto tracked = std::make_shared<JsonStatsAsyncFileSystem>(fs_);
        for (const auto& name : index_files_) {
            if (name.find(JSON_STATS_SHREDDING_DATA_PATH) ==
                std::string::npos) {
                continue;
            }
            auto file = fs_->OpenInputFile(prefix + "/" + name).ValueOrDie();
            auto bytes =
                file->ReadAt(0, file->GetSize().ValueOrDie()).ValueOrDie();
            tracked->footer_files.emplace(
                prefix + "/" + name,
                std::make_shared<test::ControlledDirectReadFile>(
                    std::vector<uint8_t>(bytes->data(),
                                         bytes->data() + bytes->size())));
        }
        return tracked;
    };

    auto& singleton = storage::LoonFFIPropertiesSingleton::GetInstance();
    const auto prev_backends = singleton.GetParquetReaderBackends();
    const bool prev_async = milvus::storage::LoadAsyncReadEnabled();
    auto restore = folly::makeGuard([&] {
        singleton.SetParquetReaderBackends(prev_backends);
        milvus::storage::SetLoadAsyncReadEnabled(prev_async);
    });
    singleton.SetParquetReaderBackends({"cpp", "rust"});
    milvus::storage::SetLoadAsyncReadEnabled(false);

    for (const bool is_external : {false, true}) {
        auto tracked_fs = make_tracking_fs();
        ASSERT_FALSE(tracked_fs->footer_files.empty());
        JsonStatsTranslator translator(
            JsonStatsLoadInfo{is_external ? uint64_t{102} : uint64_t{101},
                              segment_id_,
                              "json-stats-auto-backend",
                              is_external},
            info,
            chunk_manager_,
            tracked_fs);
        auto cells = translator.get_cells(nullptr, {0});
        ASSERT_EQ(cells.size(), 1);
        EXPECT_EQ(cells[0].second->Count(), data_.size());
        for (const auto& [path, file] : tracked_fs->footer_files) {
            if (is_external) {
                EXPECT_FALSE(file->DirectReadCalls().empty()) << path;
                EXPECT_EQ(file->ReadAtCalls(), 0) << path;
            } else {
                EXPECT_TRUE(file->DirectReadCalls().empty()) << path;
            }
        }
    }
    if (auto shared = singleton.GetProperties()) {
        EXPECT_EQ(
            std::get<std::string>(shared->at(PROPERTY_READER_PARQUET_BACKEND)),
            "cpp");
    }
}

TEST_F(JsonKeyStatsUploadLoadTest,
       MetadataWaitsForSharedSlotAndCancelsWithoutIO) {
    InitContext();
    PrepareData({R"({"int": 1})", R"({"int": 2})"});
    BuildAndUpload();
    const auto original_files = index_files_;
    const auto original_fs = fs_;
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    const auto old_slots = admission.CapacitySlots();
    admission.SetCapacitySlots(1);
    auto restore =
        folly::makeGuard([&] { admission.SetCapacitySlots(old_slots); });
    for (const bool with_meta : {true, false}) {
        index_files_ = original_files;
        if (!with_meta)
            std::erase(index_files_, std::string(JSON_STATS_META_FILE_NAME));
        auto fs = std::make_shared<JsonStatsAsyncFileSystem>(original_fs);
        fs_ = fs;
        auto lease =
            folly::coro::blockingWait(storage::AcquireMetadataLoadSlotAsync(
                proto::common::LoadPriority::HIGH));
        folly::CancellationSource cancel;
        OpContext ctx(cancel.getToken());
        auto pending = std::async(std::launch::async,
                                  [&] { Load("disable", &ctx, true); });
        auto cleanup = folly::makeGuard([&] {
            cancel.requestCancellation();
            lease.Release();
            if (pending.valid())
                pending.wait();
        });
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(30)),
                  std::future_status::timeout);
        EXPECT_EQ(fs->async_opens.load(), 0);
        EXPECT_EQ(fs->sync_footer_opens.load(), 0);
        cancel.requestCancellation();
        try {
            pending.get();
            FAIL() << "expected cancelled metadata admission";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        EXPECT_EQ(fs->async_opens.load(), 0);
        EXPECT_EQ(fs->sync_footer_opens.load(), 0);
        lease.Release();
        Load("disable", nullptr, true);
        EXPECT_EQ(load_index_->Count(), data_.size());
    }
}

TEST_F(JsonKeyStatsUploadLoadTest, PreparationCancellationDrainsIssuedOpens) {
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    const auto old_slots = admission.CapacitySlots();
    admission.SetCapacitySlots(1);
    auto restore =
        folly::makeGuard([&] { admission.SetCapacitySlots(old_slots); });
    InitContext();
    PrepareData({R"({"int": 1})", R"({"int": 2})"});
    BuildAndUpload();
    const auto original_files = index_files_;
    const auto original_fs = fs_;
    const auto prefix = storage::GenRemoteJsonStatsPathPrefix(chunk_manager_,
                                                              index_build_id_,
                                                              index_version_,
                                                              collection_id_,
                                                              partition_id_,
                                                              segment_id_,
                                                              field_id_);
    for (const bool with_meta : {true, false}) {
        index_files_ = original_files;
        if (!with_meta)
            std::erase(index_files_, std::string(JSON_STATS_META_FILE_NAME));
        auto fs = std::make_shared<JsonStatsAsyncFileSystem>(original_fs);
        fs_ = fs;
        folly::CancellationSource cancel;
        OpContext operation(cancel.getToken());
        cancel.requestCancellation();
        EXPECT_THROW(Load("disable", &operation, true), SegcoreError);
        EXPECT_EQ(fs->async_opens.load(), 0);

        folly::CancellationSource in_flight;
        OpContext request(in_flight.getToken());
        const auto file =
            with_meta
                ? std::string(JSON_STATS_META_FILE_NAME)
                : *std::find_if(
                      index_files_.begin(),
                      index_files_.end(),
                      [](const auto& name) {
                          return name.find(JSON_STATS_SHREDDING_DATA_PATH) !=
                                 std::string::npos;
                      });
        const auto path = prefix + "/" + file;
        std::promise<void> opened;
        auto ready = opened.get_future();
        auto size_future = arrow::Future<int64_t>::Make();
        std::shared_ptr<test::ControlledDirectReadFile> footer;
        if (with_meta) {
            fs->on_async_open = [&] { opened.set_value(); };
            fs->held_open = arrow::Future<
                std::shared_ptr<arrow::io::RandomAccessFile>>::Make();
        } else {
            auto input = original_fs->OpenInputFile(path).ValueOrDie();
            auto bytes =
                input->ReadAt(0, input->GetSize().ValueOrDie()).ValueOrDie();
            footer = std::make_shared<test::ControlledDirectReadFile>(
                std::vector<uint8_t>(bytes->data(),
                                     bytes->data() + bytes->size()));
            footer->SetSizeFuture(size_future);
            fs->footer_files.emplace(path, footer);
        }
        auto pending = std::async(std::launch::async,
                                  [&] { Load("disable", &request, true); });
        auto drain = folly::makeGuard([&] {
            in_flight.requestCancellation();
            if (with_meta && !fs->held_open.is_finished())
                fs->held_open.MarkFinished(
                    arrow::Status::IOError("test cleanup"));
            if (!with_meta && !size_future.is_finished())
                size_future.MarkFinished(
                    arrow::Status::IOError("test cleanup"));
            if (pending.valid())
                pending.wait();
        });
        if (with_meta) {
            ASSERT_EQ(ready.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
        } else {
            ASSERT_TRUE(footer->WaitForSizeCall());
        }
        const bool available =
            admission.TryAcquire({0, 1}, LoadSchedulingPriority::High);
        EXPECT_FALSE(available);
        if (available)
            admission.Release({0, 1});
        in_flight.requestCancellation();
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(30)),
                  std::future_status::timeout);
        if (with_meta)
            fs->held_open.MarkFinished(original_fs->OpenInputFile(path));
        else
            size_future.MarkFinished(footer->GetSize());
        try {
            pending.get();
            FAIL() << "cancelled preparation published JSON stats";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        drain.dismiss();
        fs->on_async_open = {};
        fs->held_open = {};
        fs->footer_files.clear();
        Load("disable", nullptr, true);
        EXPECT_EQ(load_index_->Count(), data_.size());
    }
}

class BsonAsyncLoadTest
    : public JsonKeyStatsUploadLoadTest,
      public ::testing::WithParamInterface<std::tuple<bool, bool>> {};

TEST_P(BsonAsyncLoadTest, PreservesPostingsAcrossCancellationAndReload) {
    const auto [use_async, enable_mmap] = GetParam();
    auto& local_pool = storage::LocalFileIOPool::GetInstance();
    local_pool.Configure(1);
    auto reset_pool = folly::makeGuard([&] { local_pool.Configure(0); });
    InitContext();
    PrepareData({R"({"a": 1})", R"({"b": 2})"});
    BuildAndUpload();
    // Use a real BSON artifact with deterministic postings, independent of the
    // shredding threshold used by the complete JSON stats builder.
    storage::FileManagerContext build_context(
        field_meta_, index_meta_, chunk_manager_, fs_);
    const auto path =
        TestLocalPath + "bson_async_" + std::to_string(index_build_id_);
    std::filesystem::create_directories(path);
    BsonInvertedIndex built(path, field_id_, build_context, 7);
    built.AddRecord("/a", 0, 12);
    built.AddRecord("/a", 1, 42);
    built.BuildIndex();
    auto artifact = built.UploadIndex();
    std::vector<std::string> files;
    for (const auto& file : artifact.Files()) files.push_back(file.file_name);
    ASSERT_FALSE(files.empty());
    auto fs = std::make_shared<JsonStatsAsyncFileSystem>(fs_);
    storage::FileManagerContext context(
        field_meta_, index_meta_, chunk_manager_, fs);
    context.use_async_load = use_async;
    segcore::BsonInvertedIndexLoadInfo info{
        .enable_mmap = enable_mmap,
        .segment_id = segment_id_,
        .field_id = field_id_,
        .index_size = static_cast<int64_t>(artifact.MemSize()),
        .index_files = files,
        .load_priority = proto::common::LoadPriority::LOW,
        .warmup_policy = "disable"};
    if (use_async) {
        size_t cold_opens = 0;
        size_t warm_opens = 0;
        for (const auto* policy : {"disable", "sync"}) {
            auto probe_info = info;
            probe_info.warmup_policy = policy;
            segcore::BsonInvertedIndexTranslator probe(probe_info, context);
            const auto before = fs->async_opens.load();
            auto cells = probe.get_cells(nullptr, {0});
            const auto opened = fs->async_opens.load() - before;
            if (probe_info.warmup_policy == "disable") {
                cold_opens = opened;
            } else {
                warm_opens = opened;
            }
        }
        // Cold indexes reopen metadata; warmup reuses the inspected source.
        EXPECT_GT(cold_opens, warm_opens);
    }
    segcore::BsonInvertedIndexTranslator translator(info, context);
    const auto before_cancel = fs->async_opens.load();
    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    OpContext cancelled_ctx(cancelled.getToken());
    EXPECT_THROW(folly::coro::blockingWait(
                     translator.get_cells_async(&cancelled_ctx, {0})),
                 SegcoreError);
    EXPECT_EQ(fs->async_opens.load(), before_cancel);

    // Coroutine cancellation is independent of the explicit operation context.
    OpContext active_ctx;
    for (auto* ctx : {static_cast<OpContext*>(nullptr), &active_ctx}) {
        const auto before = fs->async_opens.load();
        try {
            folly::coro::blockingWait(folly::coro::co_withCancellation(
                cancelled.getToken(), translator.get_cells_async(ctx, {0})));
            FAIL() << "expected inherited cancellation";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
        }
        EXPECT_EQ(fs->async_opens.load(), before);
    }
    EXPECT_FALSE(active_ctx.cancellation_token.isCancellationRequested());

    if (use_async) {
        folly::CancellationSource during_open;
        OpContext open_ctx(during_open.getToken());
        fs->on_async_open = [&] { during_open.requestCancellation(); };
        auto clear_hook = folly::makeGuard([&] { fs->on_async_open = {}; });
        try {
            folly::coro::blockingWait(
                translator.get_cells_async(&open_ctx, {0}));
            FAIL() << "expected cancellation during remote open";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
        }
    }

    if (use_async) {
        // Pause remote open to check that orchestration does not retain the
        // local executor while waiting for storage.
        std::promise<void> opened;
        auto ready = opened.get_future();
        std::promise<void> resume;
        auto resumed = resume.get_future().share();
        bool released = false;
        auto release = [&] {
            if (!std::exchange(released, true))
                resume.set_value();
        };
        std::atomic<bool> first_open{true};
        fs->on_async_open = [&] {
            if (first_open.exchange(false))
                opened.set_value();
            resumed.wait();
        };
        auto pending = std::async(std::launch::async, [&] {
            return folly::coro::blockingWait(
                translator.get_cells_async(nullptr, {0}));
        });
        auto drain = folly::makeGuard([&] {
            release();
            if (pending.valid())
                pending.wait();
            fs->on_async_open = {};
        });
        ASSERT_EQ(ready.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        auto disable =
            std::async(std::launch::async, [&] { local_pool.Configure(0); });
        auto release_before_join = folly::makeGuard(release);
        EXPECT_EQ(disable.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(0)),
                  std::future_status::timeout);
        release_before_join.dismiss();
        release();
        disable.get();
        pending.get();
        fs->on_async_open = {};
        drain.dismiss();
        local_pool.Configure(1);
    }

    auto first = translator.get_cells(nullptr, {0});
    const auto missing = files.front() + ".unavailable";
    std::filesystem::rename(files.front(), missing);
    {
        auto restore = folly::makeGuard(
            [&] { std::filesystem::rename(missing, files.front()); });
        EXPECT_THROW(translator.get_cells(nullptr, {0}), SegcoreError);
    }
    auto second =
        folly::coro::blockingWait(translator.get_cells_async(nullptr, {0}));
    first.clear();
    std::vector<std::pair<uint32_t, uint32_t>> hits;
    second.front().second->TermQuery(
        "/a",
        [&](const uint32_t* rows, const uint32_t* offsets, int64_t count) {
            for (int64_t i = 0; i < count; ++i)
                hits.emplace_back(rows[i], offsets[i]);
        });
    EXPECT_EQ(hits,
              (std::vector<std::pair<uint32_t, uint32_t>>{{0, 12}, {1, 42}}));
    EXPECT_EQ(fs->async_opens.load() > 0, use_async);
    if (use_async) {
        const auto [resident, private_overhead, shared_overhead] =
            translator.estimated_loading_usage({0});
        const auto transient = private_overhead + shared_overhead;
        EXPECT_GT(transient.memory_bytes, 0);
    }
}

INSTANTIATE_TEST_SUITE_P(BsonAsyncLoadModes,
                         BsonAsyncLoadTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

class JsonKeyStatsAsyncLoadTest
    : public JsonKeyStatsUploadLoadTest,
      public ::testing::WithParamInterface<std::tuple<bool, bool>> {};

TEST_P(JsonKeyStatsAsyncLoadTest, HonorsRolloutForMmapEagerAndLazyLoad) {
    const auto [eager_load, enable_async_load] = GetParam();
    segment_id_ = 100 + static_cast<int64_t>(eager_load) * 10 +
                  static_cast<int64_t>(enable_async_load);
    std::vector<std::string> json_strings = {
        R"({"int": 1, "double": 1.5, "string": "test", "bool": true})",
        R"({"int": 2, "double": 2.5, "string": "test2", "bool": false})",
        R"({"int": 3, "double": 3.5, "string": "test3", "bool": true})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();

    auto previous_rollout = milvus::storage::LoadAsyncReadEnabled();
    ::SetLoadAsyncReadEnabled(enable_async_load);

    auto& pool = storage::LocalFileIOPool::GetInstance();
    auto cleanup_guard = folly::makeGuard([&]() {
        ::SetLoadAsyncReadEnabled(previous_rollout);
        pool.Configure(0);
    });

    std::string lazy_field;
    if (!eager_load) {
        Load("disable");
        auto shredding_fields = load_index_->GetShreddingFields("/int");
        ASSERT_FALSE(shredding_fields.empty());
        lazy_field = *shredding_fields.begin();
    }

    pool.Configure(1);
    auto io_executor = pool.GetExecutor();
    ASSERT_TRUE(io_executor);
    auto* worker_executor =
        dynamic_cast<folly::CPUThreadPoolExecutor*>(io_executor.get());
    ASSERT_NE(worker_executor, nullptr);

    auto blocker_started_promise = std::make_shared<std::promise<void>>();
    auto blocker_started = blocker_started_promise->get_future();
    auto release_blocker_promise = std::make_shared<std::promise<void>>();
    auto release_blocker = release_blocker_promise->get_future().share();
    io_executor->add([blocker_started_promise, release_blocker]() {
        blocker_started_promise->set_value();
        release_blocker.wait();
    });
    if (blocker_started.wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        release_blocker_promise->set_value();
        FAIL() << "local file I/O blocker did not start";
    }

    std::future<int64_t> operation;
    bool blocker_released = false;
    auto release_guard = folly::makeGuard([&]() {
        if (!blocker_released) {
            release_blocker_promise->set_value();
        }
    });
    if (eager_load) {
        operation = std::async(std::launch::async, [this]() {
            Load("sync");
            return load_index_->Count();
        });
    } else {
        operation = std::async(std::launch::async,
                               [this, lazy_field = std::move(lazy_field)]() {
                                   TargetBitmap valid_res(data_.size(), true);
                                   TargetBitmapView valid_res_view(valid_res);
                                   return load_index_->ExecutorForGettingValid(
                                       nullptr, lazy_field, valid_res_view);
                               });
    }

    if (enable_async_load) {
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (worker_executor->getPendingTaskCount() == 0 &&
               operation.wait_for(std::chrono::milliseconds(0)) !=
                   std::future_status::ready &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_GT(worker_executor->getPendingTaskCount(), 0);
        EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(0)),
                  std::future_status::timeout);
    } else {
        EXPECT_EQ(operation.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(worker_executor->getPendingTaskCount(), 0);
    }

    release_blocker_promise->set_value();
    blocker_released = true;
    release_guard.dismiss();
    EXPECT_EQ(operation.get(), static_cast<int64_t>(data_.size()));
}

INSTANTIATE_TEST_SUITE_P(JsonKeyStatsAsyncLoadModes,
                         JsonKeyStatsAsyncLoadTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

TEST_F(JsonKeyStatsUploadLoadTest, TestSimpleJson) {
    std::vector<std::string> json_strings = {
        R"({"int": 1, "double": 1.5, "string": "test", "bool": true})",
        R"({"int": 2, "double": 2.5, "string": "test2", "bool": false})",
        R"({"int": 3, "double": 3.5, "string": "test3", "bool": true})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/int");
    VerifyPathInShredding("/double");
    VerifyPathInShredding("/string");
    VerifyPathInShredding("/bool");
    VerifyJsonType("/int_INT64", JSONType::INT64);
    VerifyJsonType("/double_DOUBLE", JSONType::DOUBLE);
    VerifyJsonType("/string_STRING", JSONType::STRING);
    VerifyJsonType("/bool_BOOL", JSONType::BOOL);
}

TEST_F(JsonKeyStatsUploadLoadTest, TestNestedJson) {
    std::vector<std::string> json_strings = {
        R"({"nested": {"int": 1, "double": 1.5}, "array": [1, 2, 3]})",
        R"({"nested": {"int": 2, "double": 2.5}, "array": [4, 5, 6]})",
        R"({"nested": {"int": 3, "double": 3.5}, "array": [7, 8, 9]})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/nested/int");
    VerifyPathInShredding("/nested/double");
    VerifyPathInShared("/array");
    VerifyJsonType("/nested/int_INT64", JSONType::INT64);
    VerifyJsonType("/nested/double_DOUBLE", JSONType::DOUBLE);
}

TEST_F(JsonKeyStatsUploadLoadTest, TestComplexJson) {
    std::vector<std::string> json_strings = {
        R"({
            "user": {
                "id": 1,
                "name": "John",
                "scores": [85, 90, 95],
                "address": {
                    "city": "New York",
                    "zip": 10001
                }
            },
            "timestamp": 1234567890
        })",
        R"({
            "user": {
                "id": 2,
                "name": "Jane",
                "scores": [88, 92, 98],
                "address": {
                    "city": "Los Angeles",
                    "zip": 90001
                }
            },
            "timestamp": 1234567891
        })"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/user/id");
    VerifyPathInShredding("/user/name");
    VerifyPathInShared("/user/scores");
    VerifyPathInShredding("/user/address/city");
    VerifyPathInShredding("/user/address/zip");
    VerifyPathInShredding("/timestamp");
    VerifyJsonType("/user/id_INT64", JSONType::INT64);
    VerifyJsonType("/user/name_STRING", JSONType::STRING);
    VerifyJsonType("/user/address/city_STRING", JSONType::STRING);
    VerifyJsonType("/user/address/zip_INT64", JSONType::INT64);
    VerifyJsonType("/timestamp_INT64", JSONType::INT64);
}

// Test that meta.json file is created and contains correct metadata
TEST_F(JsonKeyStatsUploadLoadTest, TestMetaFileCreation) {
    std::vector<std::string> json_strings = {
        R"({"int": 1, "string": "test1"})",
        R"({"int": 2, "string": "test2"})",
        R"({"int": 3, "string": "test3"})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();

    // Verify meta.json is in the index files
    bool meta_file_found = false;
    for (const auto& file : index_files_) {
        if (file.find(JSON_STATS_META_FILE_NAME) != std::string::npos &&
            file.find(JSON_STATS_SHARED_INDEX_PATH) == std::string::npos &&
            file.find(JSON_STATS_SHREDDING_DATA_PATH) == std::string::npos) {
            meta_file_found = true;
            break;
        }
    }
    EXPECT_TRUE(meta_file_found) << "meta.json should be in index files";

    // Load and verify
    Load();
    VerifyBasicOperations();
    VerifyPathInShredding("/int");
    VerifyPathInShredding("/string");
}

// Test full pipeline: build -> upload -> load -> query
TEST_F(JsonKeyStatsUploadLoadTest, TestFullPipelineWithMetaFile) {
    std::vector<std::string> json_strings;
    // Generate more data for a comprehensive test
    for (int i = 0; i < 100; i++) {
        json_strings.push_back(fmt::format(
            R"({{"id": {}, "name": "user_{}", "score": {}, "active": {}}})",
            i,
            i,
            i * 1.5,
            i % 2 == 0 ? "true" : "false"));
    }

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();

    // Verify index files structure
    bool has_meta = false;
    bool has_shredding = false;
    bool has_shared_index = false;
    for (const auto& file : index_files_) {
        if (file.find(JSON_STATS_META_FILE_NAME) != std::string::npos &&
            file.find(JSON_STATS_SHARED_INDEX_PATH) == std::string::npos &&
            file.find(JSON_STATS_SHREDDING_DATA_PATH) == std::string::npos) {
            has_meta = true;
        }
        if (file.find(JSON_STATS_SHREDDING_DATA_PATH) != std::string::npos) {
            has_shredding = true;
        }
        if (file.find(JSON_STATS_SHARED_INDEX_PATH) != std::string::npos) {
            has_shared_index = true;
        }
    }
    EXPECT_TRUE(has_meta) << "Should have meta.json file";
    EXPECT_TRUE(has_shredding) << "Should have shredding data files";
    EXPECT_TRUE(has_shared_index) << "Should have shared key index files";

    // Load and verify
    Load();

    // Verify count
    EXPECT_EQ(load_index_->Count(), 100);

    // Verify shredding fields exist
    auto id_fields = load_index_->GetShreddingFields("/id");
    EXPECT_FALSE(id_fields.empty());

    auto name_fields = load_index_->GetShreddingFields("/name");
    EXPECT_FALSE(name_fields.empty());

    auto score_fields = load_index_->GetShreddingFields("/score");
    EXPECT_FALSE(score_fields.empty());

    auto active_fields = load_index_->GetShreddingFields("/active");
    EXPECT_FALSE(active_fields.empty());

    // Verify types
    VerifyJsonType("/id_INT64", JSONType::INT64);
    VerifyJsonType("/name_STRING", JSONType::STRING);
    VerifyJsonType("/score_DOUBLE", JSONType::DOUBLE);
    VerifyJsonType("/active_BOOL", JSONType::BOOL);
}

// Test backward compatibility: load data without meta.json
// This simulates old format where metadata was stored in parquet files.
// Note: Since new code doesn't write metadata to parquet anymore, this test
// verifies that the loading code path handles missing meta.json gracefully
// and falls back to reading from parquet (even if parquet metadata is empty).
TEST_F(JsonKeyStatsUploadLoadTest, TestLoadWithoutMetaFile) {
    std::vector<std::string> json_strings = {
        R"({"int": 1, "string": "test1"})",
        R"({"int": 2, "string": "test2"})",
        R"({"int": 3, "string": "test3"})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();

    // Remove meta.json from index_files to simulate old format
    std::vector<std::string> index_files_without_meta;
    for (const auto& file : index_files_) {
        if (file.find(JSON_STATS_META_FILE_NAME) == std::string::npos ||
            file.find(JSON_STATS_SHARED_INDEX_PATH) != std::string::npos ||
            file.find(JSON_STATS_SHREDDING_DATA_PATH) != std::string::npos) {
            index_files_without_meta.push_back(file);
        }
    }

    // Verify we actually removed the meta file
    EXPECT_LT(index_files_without_meta.size(), index_files_.size());

    // Replace index_files_ with version without meta
    index_files_ = index_files_without_meta;

    // Load should still work - it will try to read from parquet metadata
    // (which is empty in new format, but the code path should not crash)
    Load();

    // Basic operations should still work
    EXPECT_EQ(load_index_->Count(), data_.size());
    EXPECT_EQ(load_index_->Count(), data_.size());

    // Note: GetShreddingFields may return empty because key_field_map_ is empty
    // when both meta.json and parquet metadata are missing/empty.
    // This is expected behavior for backward compatibility path.
}

// Test that multiple build-upload-load cycles work correctly
TEST_F(JsonKeyStatsUploadLoadTest, TestMultipleBuildCycles) {
    // First cycle
    {
        std::vector<std::string> json_strings = {R"({"a": 1, "b": "test1"})",
                                                 R"({"a": 2, "b": "test2"})"};

        InitContext();
        PrepareData(json_strings);
        BuildAndUpload();
        Load();

        EXPECT_EQ(load_index_->Count(), 2);
        VerifyPathInShredding("/a");
        VerifyPathInShredding("/b");
    }

    // Clean up for second cycle
    boost::filesystem::remove_all(chunk_manager_->GetRootPath());

    // Second cycle with different schema
    {
        index_build_id_ = GenerateRandomInt64(1, 100000);  // New build id
        std::vector<std::string> json_strings = {
            R"({"x": 100, "y": 200, "z": "data1"})",
            R"({"x": 101, "y": 201, "z": "data2"})",
            R"({"x": 102, "y": 202, "z": "data3"})"};

        InitContext();
        PrepareData(json_strings);
        BuildAndUpload();
        Load();

        EXPECT_EQ(load_index_->Count(), 3);
        VerifyPathInShredding("/x");
        VerifyPathInShredding("/y");
        VerifyPathInShredding("/z");
    }
}

// Regression test: BuildKeyStats must increment row_id for empty JSON strings.
// Before the fix, `continue` in the empty-string branch skipped `row_id++`,
// causing all subsequent shared-data inverted-index entries to record wrong
// row_ids.  This led to queries reading BSON from wrong parquet rows —
// producing either silent wrong results or assertion crashes.
//
// Scenario simulated: lack_binlog_rows prepends null rows (empty JSON) to a
// non-nullable JSON field (schema.nullable() == false).
TEST_F(JsonKeyStatsUploadLoadTest, TestEmptyJsonRowIdNotSkipped) {
    // 10 valid rows.  "/a" appears in all rows (high hit ratio → shredding).
    // "/rare" appears in only 1 row (low hit ratio → SHARED), so it goes
    // through the inverted-index path where the row_id bug manifests.
    const int64_t kLackRows = 2;  // 2 prepended empty-JSON rows
    const int kValidRows = 10;
    const int kTotalRows = kLackRows + kValidRows;
    const int kRareRowIndex = kTotalRows - 1;  // last row has "/rare"

    std::vector<std::string> json_strings;
    for (int i = 0; i < kValidRows; i++) {
        if (i == kValidRows - 1) {
            // last valid row has an extra "rare" key
            json_strings.push_back(
                fmt::format(R"({{"a": {}, "rare": 42}})", i));
        } else {
            json_strings.push_back(fmt::format(R"({{"a": {}}})", i));
        }
    }

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload(kLackRows);
    Load();

    // Total row count should include lack_binlog_rows
    EXPECT_EQ(load_index_->Count(), kTotalRows);

    // "/a" should be in shredding (high hit ratio)
    auto a_fields = load_index_->GetShreddingFields("/a");
    EXPECT_FALSE(a_fields.empty()) << "'/a' should be shredded";

    // "/rare" should be in shared data (low hit ratio < 0.3 threshold)
    // Verify via ExecuteForSharedData: the ONLY row that should
    // have "/rare" is row kRareRowIndex (the last row).
    TargetBitmap exists_bitset(kTotalRows);
    PinWrapper<BsonInvertedIndex*> bson_index{nullptr};
    load_index_->ExecuteForSharedData(
        nullptr,
        bson_index,
        "/rare",
        [&](BsonView bson, uint32_t row_id, uint32_t offset) {
            exists_bitset[row_id] = true;
        });

    EXPECT_EQ(exists_bitset.count(), 1)
        << "Exactly one row should have '/rare' in shared data";
    EXPECT_TRUE(exists_bitset[kRareRowIndex])
        << "'/rare' should exist at row " << kRareRowIndex
        << " (the last row), not at row " << (kRareRowIndex - kLackRows);

    // Double-check: the row_id recorded for "/rare" must NOT be the
    // off-by-kLackRows wrong position that the old buggy code produced.
    if (kRareRowIndex >= kLackRows) {
        EXPECT_FALSE(exists_bitset[kRareRowIndex - kLackRows])
            << "'/rare' must NOT appear at the wrong (shifted) row_id";
    }
}

// ==================== Special Characters Tests ====================

// Test JSON keys containing special characters (dots, spaces, hyphens, etc.)
TEST_F(JsonKeyStatsUploadLoadTest, TestSpecialCharacterKeys) {
    std::vector<std::string> json_strings = {
        R"({"key-with-dash": 1, "key.with.dot": 2, "key with space": 3})",
        R"({"key-with-dash": 4, "key.with.dot": 5, "key with space": 6})",
        R"({"key-with-dash": 7, "key.with.dot": 8, "key with space": 9})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/key-with-dash");
    VerifyPathInShredding("/key.with.dot");
    VerifyPathInShredding("/key with space");
}

// Test JSON string values with escape sequences
TEST_F(JsonKeyStatsUploadLoadTest, TestEscapedStringValues) {
    std::vector<std::string> json_strings = {
        R"({"msg": "hello\nworld", "path": "c:\\temp\\file", "quote": "say \"hi\""})",
        R"({"msg": "line1\tline2", "path": "d:\\data\\log", "quote": "say \"bye\""})",
        R"({"msg": "foo\bbar", "path": "e:\\usr\\bin", "quote": "say \"ok\""})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/msg");
    VerifyPathInShredding("/path");
    VerifyPathInShredding("/quote");
    VerifyJsonType("/msg_STRING", JSONType::STRING);
}

// Test JSON with unicode characters in keys and values
TEST_F(JsonKeyStatsUploadLoadTest, TestUnicodeContent) {
    std::vector<std::string> json_strings = {
        R"({"name": "\\u4e16\\u754c", "value": 1})",
        R"({"name": "\\u0041\\u0042", "value": 2})",
        R"({"name": "hello", "value": 3})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/name");
    VerifyPathInShredding("/value");
}

// Test JSON keys with underscores and numbers
TEST_F(JsonKeyStatsUploadLoadTest, TestKeysWithUnderscoresAndNumbers) {
    std::vector<std::string> json_strings = {
        R"({"field_1": 10, "_private": "a", "123abc": true})",
        R"({"field_1": 20, "_private": "b", "123abc": false})",
        R"({"field_1": 30, "_private": "c", "123abc": true})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/field_1");
    VerifyPathInShredding("/_private");
    VerifyPathInShredding("/123abc");
}

// ==================== Corner Case Tests ====================

// Test with a single row
TEST_F(JsonKeyStatsUploadLoadTest, TestSingleRow) {
    std::vector<std::string> json_strings = {
        R"({"only_key": 42, "name": "single"})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    EXPECT_EQ(load_index_->Count(), 1);
    EXPECT_EQ(load_index_->Count(), 1);
}

// Test with all null values in JSON
TEST_F(JsonKeyStatsUploadLoadTest, TestNullValues) {
    std::vector<std::string> json_strings = {R"({"a": null, "b": 1})",
                                             R"({"a": null, "b": 2})",
                                             R"({"a": null, "b": 3})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/b");
}

// Test with empty objects as values
TEST_F(JsonKeyStatsUploadLoadTest, TestEmptyObjectValues) {
    std::vector<std::string> json_strings = {R"({"meta": {}, "id": 1})",
                                             R"({"meta": {}, "id": 2})",
                                             R"({"meta": {}, "id": 3})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/id");
}

// Test with empty arrays as values
TEST_F(JsonKeyStatsUploadLoadTest, TestEmptyArrayValues) {
    std::vector<std::string> json_strings = {R"({"tags": [], "id": 1})",
                                             R"({"tags": [], "id": 2})",
                                             R"({"tags": [], "id": 3})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/id");
}

// Test with deeply nested JSON (5 levels)
TEST_F(JsonKeyStatsUploadLoadTest, TestDeeplyNestedJson) {
    std::vector<std::string> json_strings = {
        R"({"l1": {"l2": {"l3": {"l4": {"l5": 1}}}}})",
        R"({"l1": {"l2": {"l3": {"l4": {"l5": 2}}}}})",
        R"({"l1": {"l2": {"l3": {"l4": {"l5": 3}}}}})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/l1/l2/l3/l4/l5");
    VerifyJsonType("/l1/l2/l3/l4/l5_INT64", JSONType::INT64);
}

// Test with heterogeneous schemas across rows (some keys missing in some rows)
TEST_F(JsonKeyStatsUploadLoadTest, TestHeterogeneousSchemas) {
    std::vector<std::string> json_strings;
    // 10 rows: all have "common", only first 3 have "rare_a", only last 3 have "rare_b"
    for (int i = 0; i < 10; i++) {
        if (i < 3) {
            json_strings.push_back(
                fmt::format(R"({{"common": {}, "rare_a": {}}})", i, i * 10));
        } else if (i >= 7) {
            json_strings.push_back(
                fmt::format(R"({{"common": {}, "rare_b": {}}})", i, i * 10));
        } else {
            json_strings.push_back(fmt::format(R"({{"common": {}}})", i));
        }
    }

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    EXPECT_EQ(load_index_->Count(), 10);
    // "common" appears in all rows -> shredding
    VerifyPathInShredding("/common");
    // "rare_a" and "rare_b" appear in only 3/10 rows -> shared
    VerifyPathInShared("/rare_a");
    VerifyPathInShared("/rare_b");
}

// Test mixed type: same key with different types across rows
// e.g., "val" is int in some rows, string in others
TEST_F(JsonKeyStatsUploadLoadTest, TestMixedTypeSameKey) {
    std::vector<std::string> json_strings;
    for (int i = 0; i < 10; i++) {
        if (i % 2 == 0) {
            json_strings.push_back(fmt::format(R"({{"val": {}}})", i));  // int
        } else {
            json_strings.push_back(
                fmt::format(R"({{"val": "str_{}"}})", i));  // string
        }
    }

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    EXPECT_EQ(load_index_->Count(), 10);
    // Both typed variants should exist
    auto int_fields = load_index_->GetShreddingFields(
        "/val", std::vector<JSONType>{JSONType::INT64});
    auto str_fields = load_index_->GetShreddingFields(
        "/val", std::vector<JSONType>{JSONType::STRING});
    // At least one type should be present
    EXPECT_FALSE(int_fields.empty() && str_fields.empty());
}

// Test with very long string values
TEST_F(JsonKeyStatsUploadLoadTest, TestLongStringValues) {
    std::string long_str(4096, 'x');
    std::vector<std::string> json_strings = {
        fmt::format(R"({{"data": "{}", "id": 1}})", long_str),
        fmt::format(R"({{"data": "{}", "id": 2}})", long_str),
        fmt::format(R"({{"data": "{}", "id": 3}})", long_str)};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/data");
    VerifyPathInShredding("/id");
}

// Test with many keys per row (wide JSON)
TEST_F(JsonKeyStatsUploadLoadTest, TestWideJson) {
    std::vector<std::string> json_strings;
    for (int row = 0; row < 5; row++) {
        std::string json = "{";
        for (int k = 0; k < 50; k++) {
            if (k > 0)
                json += ",";
            json += fmt::format(R"("k{}": {})", k, row * 50 + k);
        }
        json += "}";
        json_strings.push_back(json);
    }

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    EXPECT_EQ(load_index_->Count(), 5);
    // Spot-check a few keys
    VerifyPathInShredding("/k0");
    VerifyPathInShredding("/k25");
    VerifyPathInShredding("/k49");
}

// Test numeric edge cases: large int64, negative numbers, zero, float precision
TEST_F(JsonKeyStatsUploadLoadTest, TestNumericEdgeCases) {
    std::vector<std::string> json_strings = {
        R"({"big": 9223372036854775806, "neg": -999999, "zero": 0, "float": 1.7976931348623157e+308})",
        R"({"big": 9223372036854775807, "neg": -1, "zero": 0, "float": 2.2250738585072014e-308})",
        R"({"big": 1, "neg": -9223372036854775807, "zero": 0, "float": 0.0})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/big");
    VerifyPathInShredding("/neg");
    VerifyPathInShredding("/zero");
    VerifyPathInShredding("/float");
    VerifyJsonType("/big_INT64", JSONType::INT64);
    VerifyJsonType("/neg_INT64", JSONType::INT64);
    VerifyJsonType("/float_DOUBLE", JSONType::DOUBLE);
}

// Test boolean edge cases
TEST_F(JsonKeyStatsUploadLoadTest, TestBooleanValues) {
    std::vector<std::string> json_strings = {R"({"flag": true, "id": 1})",
                                             R"({"flag": false, "id": 2})",
                                             R"({"flag": true, "id": 3})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/flag");
    VerifyJsonType("/flag_BOOL", JSONType::BOOL);
}

// Test nested arrays with different element types
TEST_F(JsonKeyStatsUploadLoadTest, TestComplexArrayValues) {
    std::vector<std::string> json_strings = {
        R"({"arr_int": [1, 2, 3], "arr_str": ["a", "b"], "arr_mixed": [1, "x", true], "id": 1})",
        R"({"arr_int": [4, 5], "arr_str": ["c"], "arr_mixed": [2, "y", false], "id": 2})",
        R"({"arr_int": [6], "arr_str": ["d", "e", "f"], "arr_mixed": [3, "z", null], "id": 3})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload();
    Load();

    VerifyBasicOperations();
    VerifyPathInShredding("/id");
}

// ==================== lack_binlog_rows Corner Cases ====================

// Test lack_binlog_rows larger than actual data rows
TEST_F(JsonKeyStatsUploadLoadTest, TestLackBinlogRowsLargerThanData) {
    const int64_t kLackRows = 20;
    const int kValidRows = 3;
    const int kTotalRows = kLackRows + kValidRows;

    std::vector<std::string> json_strings = {R"({"a": 1, "b": "x"})",
                                             R"({"a": 2, "b": "y"})",
                                             R"({"a": 3, "b": "z"})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload(kLackRows);
    Load();

    EXPECT_EQ(load_index_->Count(), kTotalRows);
}

// Test lack_binlog_rows = 1 (minimum non-zero)
TEST_F(JsonKeyStatsUploadLoadTest, TestLackBinlogRowsSingle) {
    const int64_t kLackRows = 1;
    const int kValidRows = 5;
    const int kTotalRows = kLackRows + kValidRows;

    std::vector<std::string> json_strings;
    for (int i = 0; i < kValidRows; i++) {
        json_strings.push_back(fmt::format(R"({{"val": {}}})", i));
    }

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload(kLackRows);
    Load();

    EXPECT_EQ(load_index_->Count(), kTotalRows);
    VerifyPathInShredding("/val");
}

// Test lack_binlog_rows with all rows going to shared (low hit ratio)
TEST_F(JsonKeyStatsUploadLoadTest, TestLackBinlogRowsAllShared) {
    const int64_t kLackRows = 50;
    const int kValidRows = 3;
    const int kTotalRows = kLackRows + kValidRows;

    // Each row has a unique key -> all will be shared (very low hit ratio)
    std::vector<std::string> json_strings = {
        R"({"unique_a": 1, "common": 10})",
        R"({"unique_b": 2, "common": 20})",
        R"({"unique_c": 3, "common": 30})"};

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload(kLackRows);
    Load();

    EXPECT_EQ(load_index_->Count(), kTotalRows);
    // With 50 lack rows + 3 valid rows, "common" has 3/53 hit ratio < 0.3 -> shared
    VerifyPathInShared("/common");
    VerifyPathInShared("/unique_a");
}

// Test lack_binlog_rows with shared data row_id correctness for multiple keys
TEST_F(JsonKeyStatsUploadLoadTest, TestLackBinlogRowsMultipleSharedKeys) {
    const int64_t kLackRows = 5;
    const int kValidRows = 10;
    const int kTotalRows = kLackRows + kValidRows;

    std::vector<std::string> json_strings;
    for (int i = 0; i < kValidRows; i++) {
        json_strings.push_back(
            fmt::format(R"({{"always": {}, "id": {}}})", i, i));
    }

    InitContext();
    PrepareData(json_strings);
    BuildAndUpload(kLackRows);
    Load();

    EXPECT_EQ(load_index_->Count(), kTotalRows);

    // Verify shredding fields exist for high-hit-ratio key
    auto always_fields = load_index_->GetShreddingFields("/always");
    EXPECT_FALSE(always_fields.empty());

    // Verify the first kLackRows rows have no data via ExecuteForSharedData
    // (they are empty/null rows from lack_binlog_rows)
    TargetBitmap always_exists(kTotalRows);
    PinWrapper<BsonInvertedIndex*> bson_index{nullptr};
    load_index_->ExecuteForSharedData(
        nullptr,
        bson_index,
        "/always",
        [&](BsonView bson, uint32_t row_id, uint32_t offset) {
            always_exists[row_id] = true;
        });
    // The lack rows should NOT have "/always" in shared data
    for (int i = 0; i < kLackRows; i++) {
        EXPECT_FALSE(always_exists[i])
            << "lack_binlog row " << i
            << " should not have '/always' in shared";
    }
}

TEST(JsonStatsMaterializeTest, EmptyStringsSurviveSerialAndParallelWriters) {
    const std::map<JsonKey, JsonKeyLayoutType> types = {
        {JsonKey("/k", JSONType::STRING), JsonKeyLayoutType::DYNAMIC},
        {JsonKey("/k", JSONType::NONE), JsonKeyLayoutType::SHARED},
        {JsonKey("/k", JSONType::INT64), JsonKeyLayoutType::SHARED},
    };
    auto data = CreateNullableMaterializeJsonFieldData(
        {R"({"k":""})",
         R"({"k":"x"})",
         R"({})",
         R"({"k":null})",
         R"({"k":1})",
         R"({"k":""})"},
        {true, true, true, true, true, false});
    auto ranges = CreateJsonStatsRowRanges({data}, 2);
    for (bool parallel : {false, true}) {
        SCOPED_TRACE(parallel ? "parallel" : "serial");
        auto snapshot =
            BuildMaterializeSnapshot(ranges, types, {}, true, parallel);
        auto column = snapshot.parquet.table->GetColumnByName(
            JsonKey("/k", JSONType::STRING).ToColumnName());
        ASSERT_NE(column, nullptr);
        ASSERT_EQ(column->length(), 6);
        auto empty = column->GetScalar(0).ValueOrDie();
        EXPECT_TRUE(empty->is_valid);
        EXPECT_EQ(empty->ToString(), "");
        EXPECT_EQ(column->GetScalar(1).ValueOrDie()->ToString(), "x");
        for (int row = 2; row < 6; ++row) {
            EXPECT_FALSE(column->GetScalar(row).ValueOrDie()->is_valid) << row;
        }
    }
}
