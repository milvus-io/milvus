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

#include <arrow/api.h>
#include <arrow/c/abi.h>
#include <arrow/array/array_base.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/filesystem/mockfs.h>
#include <arrow/record_batch.h>
#include <arrow/type_fwd.h>
#include <arrow/util/base64.h>
#include <boost/filesystem/operations.hpp>
#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <fmt/core.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>
#include <stdlib.h>
#include <time.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <functional>
#include <future>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>
#include "milvus-storage/ffi_internal/bridge.h"
#include "futures/future_c.h"
#include "segcore/Collection.h"
#include "segcore/segment_c.h"
#include "segcore/default_fs.h"
#include "segcore/external_utils_c.h"
#include "segcore/retrieve_result_export_c.h"

#include "NamedType/named_type_impl.hpp"
#include "cachinglayer/Manager.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/TieredStorageConfig.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/JsonCastType.h"
#include "common/LoadInfo.h"
#include "common/OpContext.h"
#include "common/PrometheusClient.h"
#include "common/Schema.h"
#include "common/Span.h"
#include "common/SystemProperty.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/TypesArrow.h"
#include "common/Utils.h"
#include "common/ValidityView.h"
#include "common/VirtualPK.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/Task.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "futures/Executor.h"
#include "futures/future_c.h"
#include "gtest/gtest.h"
#include "storage/ThreadPools.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/format/vortex/vortex_translater.h"
#include "milvus-storage/format/vortex/vortex_writer.h"
#include "milvus-storage/packed/writer.h"
#include "milvus-storage/transaction/transaction.h"
#include "mmap/ColumnGetter.h"
#include "mmap/ChunkedColumnGroup.h"
#include "mmap/VortexColumn.h"
#include "monitor/Monitor.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "segcore/SegmentResourceEstimator.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "storage/LoadConfig.h"
#include "segcore/SegmentSealed.h"
#include "segcore/search_result_export_c.h"
#include "segcore/segment_c.h"
#include "segcore/Types.h"
#include "segcore/memory_planner.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "milvus-storage/segment/segment_writer.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "storage/FileManager.h"
#include "storage/KeyRetriever.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/PluginLoader.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/artifact/Artifact.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "test_utils/AsyncLoadTestUtils.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/skip_metrics_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::test::consumer;
using namespace milvus::segcore::storagev1translator;

namespace {
std::string
UniqueManifestTestPath(const std::string& prefix) {
    return (boost::filesystem::path(TestLocalPath) /
            boost::filesystem::unique_path(prefix + "_%%%%-%%%%-%%%%-%%%%"))
        .string();
}

bool
IsLazyColumnForTest(const std::shared_ptr<ColumnInterface>& column) {
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
    EXPECT_NE(proxy, nullptr);
    return proxy != nullptr && proxy->IsLazy();
}

uint64_t
QueryStageSampleCount(const std::string& stage, const std::string& result) {
    for (const auto& family :
         milvus::monitor::getPrometheusClient().GetRegistry().Collect()) {
        if (family.name != "internal_core_query_stage_duration_seconds") {
            continue;
        }
        for (const auto& metric : family.metric) {
            bool matches_stage = false;
            bool matches_result = false;
            for (const auto& label : metric.label) {
                matches_stage |= label.name == "stage" && label.value == stage;
                matches_result |=
                    label.name == "result" && label.value == result;
            }
            if (matches_stage && matches_result) {
                return metric.histogram.sample_count;
            }
        }
    }
    return 0;
}

class LazyColumnGroupGuard {
 public:
    explicit LazyColumnGroupGuard(bool enabled)
        : previous_(
              SegcoreConfig::default_config().get_lazy_column_group_enabled()) {
        SegcoreConfig::default_config().set_lazy_column_group_enabled(enabled);
    }

    ~LazyColumnGroupGuard() {
        SegcoreConfig::default_config().set_lazy_column_group_enabled(
            previous_);
    }

 private:
    bool previous_;
};

class CacheWarmupPolicyGuard {
 public:
    explicit CacheWarmupPolicyGuard(
        milvus::cachinglayer::CacheWarmupPolicies warmup_policies)
        : previous_(milvus::cachinglayer::TieredStorageConfig::GetInstance()
                        .GetSnapshot()) {
        milvus::cachinglayer::Manager::UpdateConfig(
            previous_.loading_timeout,
            previous_.warmup_loading_timeout,
            previous_.storage_usage_tracking_enabled,
            warmup_policies);
    }

    ~CacheWarmupPolicyGuard() {
        milvus::cachinglayer::Manager::UpdateConfig(
            previous_.loading_timeout,
            previous_.warmup_loading_timeout,
            previous_.storage_usage_tracking_enabled,
            previous_.warmup_policies);
    }

 private:
    milvus::cachinglayer::TieredStorageConfig::Snapshot previous_;
};

SchemaPtr
CreateTextMatchManifestSchema(bool pk_is_string) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("int64", DataType::INT64, true);
    auto pk_fid = schema->AddDebugField(
        "pk", pk_is_string ? DataType::VARCHAR : DataType::INT64, false);
    std::map<std::string, std::string> analyzer_params;
    schema->AddDebugVarcharField(FieldName("string1"),
                                 DataType::VARCHAR,
                                 65535,
                                 true,
                                 true,
                                 true,
                                 analyzer_params,
                                 std::nullopt);
    schema->AddDebugField("string2", DataType::VARCHAR, true);
    schema->AddField(FieldName("ts"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk_fid);
    return schema;
}

// Keep system fields and PK in separate physical groups so ordinary user-field
// Tasks can exercise lazy materialization independently of those blockers.
std::string
LazyManifestTestGroupPattern(const SchemaPtr& schema) {
    std::string user_fields;
    std::string other_groups;
    auto primary_field_id = schema->get_primary_field_id();
    for (const auto& field_id : schema->get_field_ids()) {
        if (SystemProperty::Instance().IsSystem(field_id) ||
            (primary_field_id.has_value() &&
             primary_field_id.value() == field_id) ||
            IsVectorDataType((*schema)[field_id].get_data_type())) {
            other_groups += "," + std::to_string(field_id.get());
        } else {
            if (!user_fields.empty()) {
                user_fields += "|";
            }
            user_fields += std::to_string(field_id.get());
        }
    }
    return user_fields.empty() ? other_groups.substr(1)
                               : user_fields + other_groups;
}

std::string
PerFieldManifestTestGroupPattern(const SchemaPtr& schema) {
    auto pattern = LazyManifestTestGroupPattern(schema);
    std::replace(pattern.begin(), pattern.end(), '|', ',');
    return pattern;
}

class StorageV2CellTargetGuard {
 public:
    explicit StorageV2CellTargetGuard(int64_t bytes)
        : old_bytes_(segcore::storagev2translator::GetCellTargetSizeBytes()) {
        segcore::storagev2translator::SetCellTargetSizeBytes(bytes);
    }

    ~StorageV2CellTargetGuard() {
        segcore::storagev2translator::SetCellTargetSizeBytes(old_bytes_);
    }

 private:
    int64_t old_bytes_;
};

class StorageV2TempDirGuard {
 public:
    StorageV2TempDirGuard(milvus_storage::ArrowFileSystemPtr fs,
                          std::string path)
        : fs_(std::move(fs)), path_(std::move(path)) {
        static_cast<void>(fs_->DeleteDir(path_));
    }

    ~StorageV2TempDirGuard() {
        static_cast<void>(fs_->DeleteDir(path_));
    }

 private:
    milvus_storage::ArrowFileSystemPtr fs_;
    std::string path_;
};

void
AddWarmupProperty(milvus::proto::schema::CollectionSchema& schema_proto,
                  const std::string& key,
                  const std::string& value) {
    auto* prop = schema_proto.add_properties();
    prop->set_key(key);
    prop->set_value(value);
}

// Hold the first storage open until the test releases it. The storage API
// drains issued opens on cancellation, so delaying its future lets the test
// cancel deterministically while expression construction is awaiting metadata.
class BlockingMetadataReader : public milvus_storage::api::Reader {
 public:
    using OpenResult =
        arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>;

    explicit BlockingMetadataReader(
        std::shared_ptr<milvus_storage::api::Reader> reader)
        : reader_(std::move(reader)) {
    }

    std::shared_ptr<milvus_storage::api::ColumnGroups>
    get_column_groups() const override {
        return reader_->get_column_groups();
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatchReader>>
    get_record_batch_reader(const std::string& predicate,
                            folly::Executor::KeepAlive<> executor,
                            size_t parallelism) const override {
        return reader_->get_record_batch_reader(
            predicate, std::move(executor), parallelism);
    }

    OpenResult
    get_chunk_reader(int64_t index,
                     const std::shared_ptr<std::vector<std::string>>& columns)
        const override {
        ++sync_calls;
        if (block_next_.exchange(false)) {
            auto gate = release_.getSemiFuture();
            started_.set_value();
            std::move(gate).get();
        }
        return reader_->get_chunk_reader(index, columns);
    }

    folly::SemiFuture<OpenResult>
    get_chunk_reader_async(
        int64_t index,
        const std::shared_ptr<std::vector<std::string>>& columns,
        folly::CancellationToken cancellation) const override {
        ++async_calls;
        if (!block_next_.exchange(false)) {
            return reader_->get_chunk_reader_async(
                index, columns, cancellation);
        }
        auto gate = release_.getSemiFuture();
        started_.set_value();
        return std::move(gate).deferValue(
            [reader = reader_, index, columns, cancellation](folly::Unit) {
                return reader->get_chunk_reader_async(
                    index, columns, cancellation);
            });
    }

    arrow::Result<std::shared_ptr<arrow::Table>>
    take(const std::vector<int64_t>& rows,
         size_t parallelism,
         const std::shared_ptr<std::vector<std::string>>& columns) override {
        return reader_->take(rows, parallelism, columns);
    }

    void
    set_keyretriever(const std::function<std::string(const std::string&)>&
                         callback) override {
        reader_->set_keyretriever(callback);
    }

    std::future<void>
    Started() {
        return started_.get_future();
    }

    void
    Arm() {
        async_calls = 0;
        sync_calls = 0;
        block_next_ = true;
    }

    void
    Release() {
        std::call_once(released_, [&] { release_.setValue(folly::Unit{}); });
    }

    mutable std::atomic<int> async_calls{0};
    mutable std::atomic<int> sync_calls{0};

 private:
    std::shared_ptr<milvus_storage::api::Reader> reader_;
    mutable std::atomic<bool> block_next_{false};
    mutable std::promise<void> started_;
    mutable folly::Promise<folly::Unit> release_;
    std::once_flag released_;
};

expr::TypedExprPtr
MakeStructMatchExpr(FieldId label) {
    expr::ColumnInfo column(label, DataType::ARRAY, DataType::INT32, {}, true);
    column.element_level_ = true;
    proto::plan::GenericValue value;
    value.set_int64_val(std::numeric_limits<int32_t>::lowest());
    auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
        column, proto::plan::OpType::GreaterEqual, value);
    return std::make_shared<expr::MatchExpr>(
        "items", expr::MatchType::MatchAny, 0, predicate);
}
}  // namespace

TEST(ChunkedSegmentSealedStorageV2,
     DirectLoadFieldDataUsesVectorIndexWarmupForNoIndexVector) {
    constexpr int64_t kPkFieldId = START_USER_FIELDID;
    constexpr int64_t kVectorFieldId = START_USER_FIELDID + 1;
    constexpr int64_t kDim = 4;
    constexpr int64_t kRowCount = 4;

    milvus::proto::schema::CollectionSchema schema_proto;
    auto* pk_field = schema_proto.add_fields();
    pk_field->set_fieldid(kPkFieldId);
    pk_field->set_name("pk");
    pk_field->set_data_type(milvus::proto::schema::DataType::Int64);
    pk_field->set_is_primary_key(true);

    auto* vector_field = schema_proto.add_fields();
    vector_field->set_fieldid(kVectorFieldId);
    vector_field->set_name("vec");
    vector_field->set_data_type(milvus::proto::schema::DataType::FloatVector);
    auto* dim = vector_field->add_type_params();
    dim->set_key("dim");
    dim->set_value(std::to_string(kDim));

    AddWarmupProperty(schema_proto, "warmup.vectorField", "disable");
    AddWarmupProperty(schema_proto, "warmup.vectorIndex", "sync");
    auto schema = Schema::ParseFrom(schema_proto);

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    const std::string dir =
        TestLocalPath + "test_data/storage_v2_direct_warmup";
    StorageV2TempDirGuard dir_guard(fs, dir);
    const std::string path = dir + "/vec.parquet";
    ASSERT_TRUE(fs->CreateDir(dir).ok());

    auto arrow_schema = schema->ConvertToArrowSchema();
    std::vector<std::string> paths{path};
    auto storage_config = milvus_storage::StorageConfig();
    std::vector<std::vector<int>> column_groups{{1}};
    auto writer_result = milvus_storage::PackedRecordBatchWriter::Make(
        fs,
        paths,
        arrow_schema,
        storage_config,
        column_groups,
        16 * 1024 * 1024,
        ::parquet::default_writer_properties());
    ASSERT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    auto writer = writer_result.ValueOrDie();
    auto dataset = DataGen(schema, kRowCount);
    auto record_batch = ConvertToArrowRecordBatch(dataset, kDim, arrow_schema);
    ASSERT_NE(record_batch, nullptr);
    ASSERT_TRUE(writer->Write(record_batch).ok());
    ASSERT_TRUE(writer->Close().ok());

    LoadFieldDataInfo load_info;
    load_info.storage_version = 2;
    FieldBinlogInfo field_info{
        kVectorFieldId,
        kRowCount,
        std::vector<int64_t>{kRowCount},
        std::vector<int64_t>{kRowCount * kDim *
                             static_cast<int64_t>(sizeof(float))},
        false,
        "disable",
        std::vector<std::string>{path},
        std::vector<int64_t>{kVectorFieldId}};
    load_info.field_infos.emplace(kVectorFieldId, std::move(field_info));

    auto segment = segcore::CreateSealedSegment(
        schema, nullptr, -1, segcore::SegcoreConfig::default_config(), true);
    segment->LoadFieldData(load_info);

    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    auto field = runtime->fields.find(FieldId(kVectorFieldId));
    ASSERT_NE(field, runtime->fields.end());
    auto proxy_column =
        std::dynamic_pointer_cast<ProxyChunkColumn>(field->second);
    ASSERT_NE(proxy_column, nullptr);
    EXPECT_EQ(proxy_column->TestCacheWarmupPolicy(),
              CacheWarmupPolicy::CacheWarmupPolicy_Sync);
}

class TestChunkSegmentStorageV2 : public testing::TestWithParam<bool> {
 protected:
    segcore::SegmentSealedUPtr
    CreateSegment(bool is_sorted_by_pk) {
        auto seg = segcore::CreateSealedSegment(
            schema_,
            nullptr,
            -1,
            segcore::SegcoreConfig::default_config(),
            is_sorted_by_pk);
        seg->AddFieldDataInfoForSealed(load_info_);
        for (auto& [id, info] : load_info_.field_infos) {
            LoadFieldDataInfo load_field_info;
            load_field_info.storage_version = 2;
            load_field_info.field_infos.emplace(id, info);
            seg->LoadFieldData(load_field_info);
        }
        return seg;
    }

    segcore::SegmentSealedUPtr
    CreateSegmentByLoadInfo(proto::segcore::SegmentLoadInfo proto,
                            const SchemaPtr& schema,
                            bool is_sorted_by_pk,
                            Timestamp commit_ts = 0) {
        auto seg = segcore::CreateSealedSegment(
            schema,
            nullptr,
            proto.segmentid(),
            segcore::SegcoreConfig::default_config(),
            is_sorted_by_pk);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(seg.get());
        EXPECT_NE(sealed, nullptr);
        if (sealed == nullptr) {
            return seg;
        }
        sealed->SetLoadInfo(std::move(proto));
        if (commit_ts != 0) {
            sealed->SetCommitTimestamp(commit_ts);
        }
        milvus::OpContext op_ctx;
        milvus::tracer::TraceContext trace_ctx;
        sealed->Load(trace_ctx, &op_ctx);
        return seg;
    }

    segcore::SegmentSealedUPtr
    CreateSegmentByLoadInfo(proto::segcore::SegmentLoadInfo proto,
                            bool is_sorted_by_pk,
                            Timestamp commit_ts = 0) {
        return CreateSegmentByLoadInfo(
            std::move(proto), schema_, is_sorted_by_pk, commit_ts);
    }

    proto::segcore::SegmentLoadInfo
    MakeV3ManifestLoadInfo(const milvus::test::V3SegmentTestData& test_data,
                           int64_t segment_id) {
        proto::segcore::SegmentLoadInfo load_info;
        load_info.set_segmentid(segment_id);
        load_info.set_partitionid(1);
        load_info.set_collectionid(1);
        load_info.set_num_of_rows(test_data.TotalRows());
        load_info.set_storageversion(STORAGE_V3);
        load_info.set_manifest_path(test_data.ManifestPathJson());
        load_info.set_priority(proto::common::LoadPriority::LOW);
        return load_info;
    }

    segcore::SegmentSealedUPtr
    CreateV3ManifestSegment(const milvus::test::V3SegmentTestData& test_data,
                            int64_t segment_id,
                            Timestamp commit_ts = 0,
                            const SchemaPtr& schema = nullptr) {
        return CreateSegmentByLoadInfo(
            MakeV3ManifestLoadInfo(test_data, segment_id),
            schema != nullptr ? schema : schema_,
            false,
            commit_ts);
    }

    void
    SetUp() override {
        bool pk_is_string = GetParam();
        auto* test_info =
            ::testing::UnitTest::GetInstance()->current_test_info();
        auto test_name = test_info == nullptr ? std::string()
                                              : std::string(test_info->name());
        if (test_name.find("ReduceStringPkWithSimulatedAnnResult") !=
            std::string::npos) {
            if (!pk_is_string) {
                GTEST_SKIP() << "VARCHAR primary key fast path only";
            }
            chunk_num = 10;
            test_data_count = 100000;
            fixed_string_width = 32;
        }
        if (test_name.find("DupPkAcrossChunk") != std::string::npos) {
            // 1M rows -> several segcore chunks (storage v2: ~1MB parquet row
            // groups, grouped into chunks by the translator). One PK is
            // duplicated over the sorted row range [dup_begin, dup_end), which
            // is wide enough to cover the start of the chunk the chunk-level
            // binary search visits first and to extend into the chunk before.
            chunk_num = 10;
            test_data_count = 100000;
            fixed_string_width = 32;
            dup_pk_test = true;
            dup_begin = 150000;
            dup_end = 550000;
        }

        schema_ = segcore::GenChunkedSegmentTestSchema(pk_is_string);

        // Use globally initialized ArrowFileSystem
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();

        // Prepare paths and column groups
        std::vector<std::string> paths = {
            TestLocalPath + "test_data/0/10000.parquet",
            TestLocalPath + "test_data/102/10001.parquet",
            TestLocalPath + "test_data/103/10002.parquet"};

        // Create directories for the parquet files
        for (const auto& path : paths) {
            auto dir_path = path.substr(0, path.find_last_of('/'));
            auto status = fs->CreateDir(dir_path);
            EXPECT_TRUE(status.ok())
                << "Failed to create directory: " << dir_path;
        }
        test_data_created = true;

        std::vector<std::vector<int>> column_groups = {
            {0, 1, 4}, {2}, {3}};  // narrow columns and wide columns
        auto writer_memory = 16 * 1024 * 1024;
        auto storage_config = milvus_storage::StorageConfig();

        // Create writer
        auto result = milvus_storage::PackedRecordBatchWriter::Make(
            fs,
            paths,
            schema_->ConvertToArrowSchema(),
            storage_config,
            column_groups,
            writer_memory,
            ::parquet::default_writer_properties());
        EXPECT_TRUE(result.ok());
        auto writer = result.ValueOrDie();

        // Generate and write data
        int64_t row_count = 0;
        int start_id = 0;

        string_data.clear();
        string_data.reserve(RowCount());
        for (int64_t i = 0; i < RowCount(); i++) {
            string_data.push_back(MakeStringValue(i));
        }
        std::sort(string_data.begin(), string_data.end());
        int_pk_data.resize(RowCount());
        std::iota(int_pk_data.begin(), int_pk_data.end(), 0);
        if (dup_pk_test) {
            for (int64_t i = dup_begin; i < dup_end; i++) {
                string_data[i] = string_data[dup_begin];
                int_pk_data[i] = int_pk_data[dup_begin];
            }
        }

        fields = {{"int64", schema_->get_field_id(FieldName("int64"))},
                  {"pk", schema_->get_field_id(FieldName("pk"))},
                  {"ts", TimestampFieldID},
                  {"string1", schema_->get_field_id(FieldName("string1"))},
                  {"string2", schema_->get_field_id(FieldName("string2"))}};

        auto arrow_schema = schema_->ConvertToArrowSchema();
        for (int chunk_id = 0; chunk_id < chunk_num;
             chunk_id++, start_id += test_data_count) {
            std::vector<int64_t> test_data(test_data_count);
            std::iota(test_data.begin(), test_data.end(), start_id);

            // Create arrow arrays for each field
            std::vector<std::shared_ptr<arrow::Array>> arrays;
            for (int i = 0; i < arrow_schema->fields().size(); i++) {
                if (arrow_schema->fields()[i]->type()->id() ==
                    arrow::Type::INT64) {
                    arrow::Int64Builder builder;
                    const int64_t* src = test_data.data();
                    if (dup_pk_test &&
                        arrow_schema->fields()[i]->name() == "pk") {
                        src = int_pk_data.data() + start_id;
                    }
                    auto status = builder.AppendValues(src, test_data_count);
                    EXPECT_TRUE(status.ok());
                    std::shared_ptr<arrow::Array> array;
                    status = builder.Finish(&array);
                    EXPECT_TRUE(status.ok());
                    arrays.push_back(array);
                } else {
                    arrow::StringBuilder builder;
                    std::vector<std::string> str_values;
                    str_values.reserve(test_data_count);
                    for (int j = 0; j < test_data_count; j++) {
                        str_values.push_back(string_data[start_id + j]);
                    }
                    auto status = builder.AppendValues(str_values);
                    EXPECT_TRUE(status.ok());
                    std::shared_ptr<arrow::Array> array;
                    status = builder.Finish(&array);
                    EXPECT_TRUE(status.ok());
                    arrays.push_back(array);
                }
            }

            // Create record batch
            auto record_batch = arrow::RecordBatch::Make(
                schema_->ConvertToArrowSchema(), test_data_count, arrays);
            row_count += test_data_count;
            EXPECT_TRUE(writer->Write(record_batch).ok());
        }
        EXPECT_TRUE(writer->Close().ok());

        load_info_.field_infos.emplace(
            int64_t(0),
            FieldBinlogInfo{
                int64_t(0),
                static_cast<int64_t>(row_count),
                std::vector<int64_t>(chunk_num * test_data_count),
                std::vector<int64_t>(chunk_num * test_data_count * 4),
                false,
                "",
                std::vector<std::string>({paths[0]})});
        load_info_.field_infos.emplace(
            int64_t(102),
            FieldBinlogInfo{
                int64_t(102),
                static_cast<int64_t>(row_count),
                std::vector<int64_t>(chunk_num * test_data_count),
                std::vector<int64_t>(chunk_num * test_data_count * 4),
                false,
                "",
                std::vector<std::string>({paths[1]})});
        load_info_.field_infos.emplace(
            int64_t(103),
            FieldBinlogInfo{
                int64_t(103),
                static_cast<int64_t>(row_count),
                std::vector<int64_t>(chunk_num * test_data_count),
                std::vector<int64_t>(chunk_num * test_data_count * 4),
                false,
                "",
                std::vector<std::string>({paths[2]})});
        load_info_.storage_version = 2;
        segment = CreateSegment(true);
    }

    void
    TearDown() override {
        if (!test_data_created) {
            return;
        }
        // Clean up test data directory
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        auto status = fs->DeleteDir(TestLocalPath + "test_data");
        ASSERT_TRUE(status.ok());
    }

    int64_t
    RowCount() const {
        return chunk_num * test_data_count;
    }

    std::string
    MakeStringValue(int64_t row_id) const {
        if (fixed_string_width == 0) {
            return "test" + std::to_string(row_id);
        }

        auto suffix = std::to_string(row_id);
        AssertInfo(suffix.size() + 2 <= fixed_string_width,
                   "row id is too large for fixed string width");
        std::string value = "pk";
        value.append(fixed_string_width - value.size() - suffix.size(), '0');
        value.append(suffix);
        return value;
    }

    void
    LoadInt64ScalarIndex(const std::string& index_type) {
        auto fid = fields.at("int64");
        std::vector<int64_t> data(RowCount());
        std::iota(data.begin(), data.end(), 0);
        auto opened = BuildScalarReader<int64_t>(
            fid, DataType::INT64, index_type, data.size(), data.data());
        auto load_index_info =
            MakeLoadIndexInfo(std::move(opened), DataType::INT64, fid.get());
        segment->LoadIndex(load_index_info);
    }

    void
    LoadString1ScalarIndex(const std::string& index_type) {
        auto fid = fields.at("string1");
        std::vector<std::string> data;
        data.reserve(RowCount());
        for (int64_t i = 0; i < RowCount(); ++i) {
            data.push_back("test" + std::to_string(i));
        }
        auto opened = BuildScalarReader<std::string>(
            fid, DataType::VARCHAR, index_type, data.size(), data.data());
        auto load_index_info =
            MakeLoadIndexInfo(std::move(opened), DataType::VARCHAR, fid.get());
        segment->LoadIndex(load_index_info);
    }

    segcore::SegmentSealedUPtr segment;
    SchemaPtr schema_;
    LoadFieldDataInfo load_info_;
    int chunk_num = 2;
    int test_data_count = 10000;
    size_t fixed_string_width = 0;
    bool test_data_created = false;
    bool dup_pk_test = false;
    int64_t dup_begin = 0;  // [dup_begin, dup_end): rows sharing one PK
    int64_t dup_end = 0;
    std::unordered_map<std::string, FieldId> fields;
    std::vector<std::string> string_data;
    std::vector<int64_t> int_pk_data;
};

INSTANTIATE_TEST_SUITE_P(TestChunkSegmentStorageV2,
                         TestChunkSegmentStorageV2,
                         testing::Bool());

static std::unordered_set<FieldId>
DeferredFields(const LoadDiff& diff) {
    std::unordered_set<FieldId> fields;
    diff.ForEachColumnGroup([&](const auto& action) {
        if (action.defer_payload) {
            fields.insert(action.field_ids.begin(), action.field_ids.end());
        }
    });
    return fields;
}

class TestLazyManifest : public TestChunkSegmentStorageV2 {
 protected:
    void
    SetUp() override {
        // Manifest tests create their own V3 data; no V2 segment is needed.
        schema_ = segcore::GenChunkedSegmentTestSchema(GetParam());
        fields = {{"int64", schema_->get_field_id(FieldName("int64"))},
                  {"pk", schema_->get_field_id(FieldName("pk"))},
                  {"ts", TimestampFieldID},
                  {"string1", schema_->get_field_id(FieldName("string1"))},
                  {"string2", schema_->get_field_id(FieldName("string2"))}};
    }
};

INSTANTIATE_TEST_SUITE_P(TestLazyManifest, TestLazyManifest, testing::Bool());

index::IndexPtr
LazyTestIndexOwner(const IndexInventory& inventory, FieldId field) {
    for (const auto& entry : inventory.Entries(field)) {
        if (entry.kind == IndexKind::Vector) {
            auto copy = inventory;
            return copy.Drop(entry.key)->Peek();
        }
    }
    return nullptr;
}

TEST_P(TestLazyManifest, LazyManifestPreparesInterimIndex) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto schema = GenChunkedSegmentTestSchema(GetParam());
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    auto schema_proto = schema->ToProto();
    for (auto& field : *schema_proto.mutable_fields()) {
        if (field.fieldid() == TimestampFieldID.get()) {
            field.set_name("Timestamp");
        }
    }
    // Admit a lazy raw-vector Task independently of interim index warmup.
    AddWarmupProperty(schema_proto, "warmup.vectorIndex", "disable");
    schema = Schema::ParseFrom(schema_proto);

    FieldIndexMeta field_index_meta(
        vec,
        {{"index_type", knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
         {"metric_type", knowhere::metric::L2},
         {"nlist", "64"}},
        {{"dim", "4"}});
    auto index_meta = std::make_shared<CollectionIndexMeta>(
        100000, std::map<FieldId, FieldIndexMeta>{{vec, field_index_meta}});
    auto& config = SegcoreConfig::default_config();
    const auto previous_interim = config.get_enable_interim_segment_index();
    const auto previous_chunk_rows = config.get_chunk_rows();
    const auto previous_index_type =
        config.get_dense_vector_intermin_index_type();
    const auto previous_nlist = config.get_nlist();
    const auto previous_nprobe = config.get_nprobe();
    auto restore_config = folly::makeGuard([&]() {
        config.set_enable_interim_segment_index(previous_interim);
        config.set_chunk_rows(previous_chunk_rows);
        config.set_dense_vector_intermin_index_type(previous_index_type);
        config.set_nlist(previous_nlist);
        config.set_nprobe(previous_nprobe);
    });
    config.set_enable_interim_segment_index(true);
    config.set_chunk_rows(1024);
    config.set_dense_vector_intermin_index_type(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC);
    config.set_nlist(16);
    config.set_nprobe(16);

    for (int64_t num_rows : {1, 1000}) {
        const auto base_path = UniqueManifestTestPath(
            std::string("lazy_manifest_interim_") +
            (GetParam() ? "varchar_" : "int64_") + std::to_string(num_rows));
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        StorageV2TempDirGuard dir_guard(fs, base_path);
        milvus::test::V3SegmentTestData test_data(
            schema, 1, num_rows, 4, TestLocalPath, base_path);

        for (auto [enabled, nullable] : {std::pair{false, false},
                                         std::pair{true, false},
                                         std::pair{true, true}}) {
            auto target = schema_proto;
            for (auto& field : *target.mutable_fields()) {
                if (field.fieldid() == vec.get()) {
                    field.set_nullable(nullable);
                }
            }
            const bool build = enabled && !nullable;
            config.set_enable_interim_segment_index(enabled);
            auto seg = CreateSealedSegment(
                Schema::ParseFrom(target), index_meta, 3190, config);
            auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(seg.get());
            ASSERT_NE(sealed, nullptr);
            sealed->SetLoadInfo(MakeV3ManifestLoadInfo(test_data, 3190));
            milvus::OpContext ctx;
            auto plan = sealed->PrepareLoadPlan(&ctx);
            EXPECT_EQ(!plan->diff.interim_indexes_to_build.empty(), build);
            EXPECT_EQ(DeferredFields(plan->diff).contains(vec), !build);
        }

        for (auto warmup : {CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                            CacheWarmupPolicy::CacheWarmupPolicy_Sync,
                            CacheWarmupPolicy::CacheWarmupPolicy_Async}) {
            SCOPED_TRACE(::testing::Message()
                         << "rows=" << num_rows
                         << ", warmup=" << static_cast<int>(warmup));
            auto policies = cachinglayer::TieredStorageConfig::GetInstance()
                                .warmup_policies();
            policies.vectorIndexCacheWarmupPolicy = warmup;
            CacheWarmupPolicyGuard warmup_guard(policies);

            auto seg = CreateSealedSegment(schema, index_meta, 3190, config);
            auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(seg.get());
            ASSERT_NE(sealed, nullptr);
            sealed->SetLoadInfo(MakeV3ManifestLoadInfo(test_data, 3190));
            milvus::OpContext op_ctx;
            milvus::tracer::TraceContext trace_ctx;
            sealed->Load(trace_ctx, &op_ctx);

            auto snapshot = sealed->TestGetPublishedStateSnapshot();
            auto column = std::dynamic_pointer_cast<ProxyChunkColumn>(
                snapshot->runtime->fields.at(vec));
            ASSERT_NE(column, nullptr);
            ASSERT_TRUE(column->IsLazy());
            if (num_rows == 1) {
                EXPECT_FALSE(column->IsMaterialized());
                EXPECT_EQ((LazyTestIndexOwner(snapshot->runtime->indexes,
                                              vec) != nullptr),
                          0);
                EXPECT_FALSE(snapshot->binlog_index_bitset[vec.get() -
                                                           START_USER_FIELDID]);
                continue;
            }

            ASSERT_TRUE((LazyTestIndexOwner(snapshot->runtime->indexes, vec) !=
                         nullptr));
            EXPECT_TRUE(
                snapshot->binlog_index_bitset[vec.get() - START_USER_FIELDID]);
            auto slot = LazyTestIndexOwner(snapshot->runtime->indexes, vec);
            ASSERT_NE(slot, nullptr);
            if (warmup == CacheWarmupPolicy::CacheWarmupPolicy_Disable) {
                EXPECT_FALSE(column->IsMaterialized());
            } else if (warmup == CacheWarmupPolicy::CacheWarmupPolicy_Sync) {
                EXPECT_TRUE(column->IsMaterialized());
            }

            auto first = slot->CreateReader(&op_ctx);
            EXPECT_EQ(first->Count(), num_rows);
            EXPECT_TRUE(column->IsMaterialized());
            auto second = slot->CreateReader(&op_ctx);
            EXPECT_NE(first.get(), second.get());
            EXPECT_EQ(second->Count(), num_rows);
        }
    }
}

TEST_P(TestLazyManifest, LazyManifestNullableVectorMaterializesOnRetrieve) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.vectorFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    constexpr int64_t kNumRows = 64;
    constexpr int64_t kDim = 4;
    constexpr Timestamp kCommitTs = 1000;
    auto schema = GenChunkedSegmentTestSchema(GetParam());
    auto vec = schema->AddDebugField("nullable_vec",
                                     DataType::VECTOR_FLOAT,
                                     kDim,
                                     knowhere::metric::L2,
                                     true);
    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_nullable_vector_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    milvus::test::V3SegmentTestData test_data(
        schema,
        1,
        kNumRows,
        kDim,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema));

    auto manifest_segment = CreateV3ManifestSegment(
        test_data, 3191 + (GetParam() ? 100 : 0), kCommitTs, schema);
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);
    auto vector_column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(vec);
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(vector_column);
    ASSERT_NE(proxy, nullptr);
    ASSERT_TRUE(proxy->IsLazy());
    ASSERT_FALSE(proxy->IsMaterialized());

    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    plan->plan_node_->plannodes_ = milvus::test::CreateRetrievePlanByExpr(
        std::make_shared<expr::AlwaysTrueExpr>());
    plan->field_ids_ = {vec};

    auto results = manifest_segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    EXPECT_TRUE(proxy->IsMaterialized());
    ASSERT_EQ(results->fields_data_size(), 1);
    ASSERT_EQ(results->offset_size(), kNumRows);

    auto expected_data = DataGen(schema, kNumRows, 42);
    auto expected_field = expected_data.get_col(vec);
    const auto& actual_field = results->fields_data(0);
    const auto& actual_values = actual_field.vectors().float_vector().data();
    const auto& expected_values =
        expected_field->vectors().float_vector().data();
    ASSERT_EQ(actual_values.size(), expected_values.size());
    for (int i = 0; i < actual_values.size(); ++i) {
        EXPECT_FLOAT_EQ(actual_values.Get(i), expected_values.Get(i));
    }

    const auto& actual_valid = GetFieldDataRowValidData(actual_field);
    const auto& expected_valid = GetFieldDataRowValidData(*expected_field);
    ASSERT_EQ(actual_valid.size(), kNumRows);
    ASSERT_EQ(actual_valid.size(), expected_valid.size());
    for (int64_t i = 0; i < kNumRows; ++i) {
        EXPECT_EQ(actual_valid[i], expected_valid[i]) << "row " << i;
    }
}

TEST_P(TestLazyManifest, StructOffsetsBuiltBeforePublicationAndDoNotReloadRaw) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(policies);
    auto schema = GenChunkedSegmentTestSchema(GetParam());
    auto label =
        schema->AddDebugArrayField("items[label]", DataType::INT32, true);
    auto score =
        schema->AddDebugArrayField("items[score]", DataType::INT64, true);
    auto ordinary = schema->AddDebugArrayField("tags", DataType::INT32, true);
    constexpr int64_t rows = 64;
    auto path = UniqueManifestTestPath(std::string("lazy_struct_offsets_") +
                                       (GetParam() ? "varchar" : "int64"));
    auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    milvus::test::V3SegmentTestData data(
        schema,
        1,
        rows,
        128,
        TestLocalPath,
        path,
        PerFieldManifestTestGroupPattern(schema));
    auto info = MakeV3ManifestLoadInfo(data, 3192 + (GetParam() ? 100 : 0));
    // An eagerly created slot can still have cold cells with warmup disabled.
    {
        LazyColumnGroupGuard disable_lazy(false);
        auto regular_info =
            MakeV3ManifestLoadInfo(data, info.segmentid() + 1000);
        auto regular = CreateSealedSegment(schema,
                                           nullptr,
                                           regular_info.segmentid(),
                                           SegcoreConfig::default_config(),
                                           false);
        auto* impl = dynamic_cast<ChunkedSegmentSealedImpl*>(regular.get());
        ASSERT_NE(impl, nullptr);
        impl->SetLoadInfo(regular_info);
        milvus::OpContext context;
        auto initial = impl->PrepareLoadPlan(&context);
        ASSERT_TRUE(impl->ExecuteLoadPlan(&context, *initial));
        auto published = impl->TestGetPublishedStateSnapshot();
        const auto provider = std::dynamic_pointer_cast<ProxyChunkColumn>(
            published->runtime->fields.at(score));
        ASSERT_NE(provider, nullptr);
        EXPECT_FALSE(provider->IsLazy());
        const int64_t row = 0;
        EXPECT_FALSE(provider->CellsLoaded(&row, 1));
        const auto captured = LoadDiffInputState::Capture(published.get());
        EXPECT_EQ(captured.raw_proxies.at(score).mmap,
                  published->runtime->mmap_field_ids.contains(score));
    }
    auto segment = CreateSealedSegment(schema,
                                       nullptr,
                                       info.segmentid(),
                                       SegcoreConfig::default_config(),
                                       false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(info);
    milvus::OpContext ctx;
    auto plan = sealed->PrepareLoadPlan(&ctx);
    ASSERT_EQ(plan->diff.struct_offsets_to_build.size(), 1);
    const auto& source =
        plan->diff.struct_offsets_to_build.begin()->second.source;
    ASSERT_TRUE(source.has_value());
    EXPECT_EQ(source->get(), label.get());
    const auto deferred = DeferredFields(plan->diff);
    EXPECT_TRUE(deferred.contains(ordinary));
    EXPECT_FALSE(deferred.contains(label));
    EXPECT_TRUE(deferred.contains(score));
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *plan));
    auto state = sealed->TestGetPublishedStateSnapshot();
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(
        state->runtime->fields.at(label));
    ASSERT_NE(proxy, nullptr);
    EXPECT_TRUE(proxy->IsLazy());
    EXPECT_TRUE(proxy->IsMaterialized());
    auto tags = std::dynamic_pointer_cast<ProxyChunkColumn>(
        state->runtime->fields.at(ordinary));
    ASSERT_NE(tags, nullptr);
    EXPECT_FALSE(tags->IsMaterialized());
    auto entry = state->runtime->struct_element_offsets_map.at(label);
    EXPECT_EQ(entry, state->runtime->struct_element_offsets_map.at(score));
    ASSERT_NE(entry, nullptr);

    auto offsets = entry;
    const int64_t first_row = 0;
    EXPECT_TRUE(proxy->CellsLoaded(&first_row, 1));
    auto other = std::dynamic_pointer_cast<ProxyChunkColumn>(
        state->runtime->fields.at(score));
    ASSERT_NE(other, nullptr);
    EXPECT_FALSE(other->IsMaterialized());
    const auto captured = LoadDiffInputState::Capture(state.get());
    EXPECT_TRUE(captured.raw_proxies.contains(score));
    EXPECT_TRUE(captured.raw_proxies.contains(label));
    proxy->ManualEvictCache();
    EXPECT_FALSE(proxy->CellsLoaded(&first_row, 1));
    auto snapshot = segment->CaptureReadSnapshot();
    EXPECT_EQ(snapshot->GetStructElementOffsets(score), offsets);
    EXPECT_EQ(segment->GetStructElementOffsets(label), offsets);
    EXPECT_FALSE(proxy->CellsLoaded(&first_row, 1));
    EXPECT_FALSE(other->IsMaterialized());
    EXPECT_EQ(offsets->GetRowCount(), rows);
    ASSERT_TRUE(offsets->HasRowValidity());
    for (int64_t i = 0; i < rows; ++i) {
        EXPECT_EQ(offsets->IsRowValid(i), i % 2 == 0);
        auto [start, end] = offsets->ElementIDRangeOfRow(i);
        EXPECT_EQ(end - start, i % 2 == 0 ? 10 : 0);
    }
}

TEST_P(TestLazyManifest, LazyManifestMatchCancellationDuringMetadataOpen) {
    LazyColumnGroupGuard lazy_group_guard(true);
    const auto previous_async = milvus::storage::LoadAsyncReadEnabled();
    auto restore_async = folly::makeGuard(
        [&] { milvus::storage::SetLoadAsyncReadEnabled(previous_async); });
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(policies);
    for (bool async_enabled : {false, true}) {
        SCOPED_TRACE(async_enabled);
        milvus::storage::SetLoadAsyncReadEnabled(async_enabled);
        auto schema = GenChunkedSegmentTestSchema(GetParam());
        schema->AddDebugArrayField("items[source]", DataType::INT32, true);
        auto label =
            schema->AddDebugArrayField("items[label]", DataType::INT32, true);
        constexpr int64_t rows = 64;
        auto path = UniqueManifestTestPath("lazy_match_during_open");
        auto fs = GetDefaultArrowFileSystem();
        StorageV2TempDirGuard dir_guard(fs, path);
        milvus::test::V3SegmentTestData data(
            schema,
            1,
            rows,
            128,
            TestLocalPath,
            path,
            PerFieldManifestTestGroupPattern(schema));
        auto segment = CreateV3ManifestSegment(
            data,
            3194 + (GetParam() ? 100 : 0) + (async_enabled ? 1000 : 0),
            0,
            schema);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        auto current = sealed->TestGetPublishedStateSnapshot();
        auto reader =
            std::make_shared<BlockingMetadataReader>(current->runtime->reader);
        auto groups = reader->get_column_groups();
        size_t index = 0;
        const auto name = schema->get_storage_column_name(label);
        for (; index < groups->size(); ++index) {
            const auto& columns = groups->at(index)->columns;
            if (std::find(columns.begin(), columns.end(), name) !=
                columns.end()) {
                break;
            }
        }
        ASSERT_LT(index, groups->size());
        // Stage on an empty segment; the existing segment already owns this field.
        // Publish the resulting cold column below as a replacement generation.
        auto staging_segment = CreateSealedSegment(schema);
        auto* staging =
            dynamic_cast<ChunkedSegmentSealedImpl*>(staging_segment.get());
        ASSERT_NE(staging, nullptr);
        auto column =
            staging
                ->TestStageLoadColumnGroupsWithReader(
                    groups,
                    storage::LoonFFIPropertiesSingleton::GetInstance()
                        .GetProperties(),
                    /*eager_cg_field_ids=*/{},
                    /*lazy_cg_field_ids=*/{{static_cast<int>(index), {label}}},
                    *current->load_info,
                    schema,
                    reader)
                .front();
        auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
        ASSERT_NE(proxy, nullptr);
        ASSERT_TRUE(proxy->IsLazy());
        ASSERT_FALSE(proxy->IsMaterialized());
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        // Preserve the cold column rather than using the ordinary raw-column
        // loader, whose size accounting materializes variable-length columns.
        auto entry = current->runtime->struct_element_offsets_map.at(label);
        ASSERT_NE(entry, nullptr);
        runtime->fields.insert_or_assign(label, column);
        runtime->struct_to_element_offsets.insert_or_assign("items", entry);
        runtime->struct_element_offsets_map.insert_or_assign(label, entry);
        runtime->variable_fields_avg_size.erase(label);
        sealed->TestPublishRuntimeResourceState(std::move(runtime));
        ASSERT_FALSE(proxy->IsMaterialized());
        auto read = segment->CaptureReadSnapshot();
        folly::CancellationSource cancellation;
        OpContext ctx(cancellation.getToken());
        exec::QueryContext context(
            "lazy_match_open", segment.get(), rows, MAX_TIMESTAMP);
        context.set_op_context(&ctx);
        context.set_read_snapshot(read);
        auto match = MakeStructMatchExpr(label);
        folly::CancellationSource pre_cancelled;
        pre_cancelled.requestCancellation();
        OpContext pre_cancelled_ctx(pre_cancelled.getToken());
        context.set_op_context(&pre_cancelled_ctx);
        EXPECT_THROW(exec::CompileExpression(match, &context, {}, false),
                     SegcoreError);
        EXPECT_FALSE(proxy->IsMaterialized());
        EXPECT_EQ(reader->sync_calls + reader->async_calls, 0);
        context.set_op_context(&ctx);
        reader->Arm();
        auto started = reader->Started();
        auto compilation = std::async(std::launch::async, [&] {
            return exec::CompileExpression(match, &context, {}, false);
        });
        // Release before the future's destructor even if an assertion fails.
        auto release = folly::makeGuard([&] { reader->Release(); });
        ASSERT_EQ(started.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        cancellation.requestCancellation();
        reader->Release();
        try {
            (void)compilation.get();
            FAIL() << "expected cancellation after draining the metadata open";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
        }
        EXPECT_EQ(reader->async_calls, async_enabled ? 1 : 0);
        EXPECT_EQ(reader->sync_calls, async_enabled ? 0 : 1);
        EXPECT_FALSE(proxy->IsMaterialized());
        ASSERT_NE(entry, nullptr);

        OpContext fresh_ctx;
        context.set_op_context(&fresh_ctx);
        auto physical = exec::CompileExpression(match, &context, {}, false);
        ASSERT_NE(physical, nullptr);
        EXPECT_EQ(reader->async_calls, async_enabled ? 2 : 0);
        EXPECT_EQ(reader->sync_calls, async_enabled ? 0 : 2);
        EXPECT_TRUE(proxy->IsMaterialized());
        exec::ExecContext exec_context(&context);
        exec::EvalCtx eval_context(&exec_context);
        VectorPtr result;
        physical->Eval(eval_context, result);
        auto output = std::dynamic_pointer_cast<ColumnVector>(result);
        ASSERT_NE(output, nullptr);
        ASSERT_EQ(output->size(), rows);
        TargetBitmapView values(output->GetRawData(), rows);
        TargetBitmapView validity(output->GetValidRawData(), rows);
        for (int64_t i = 0; i < rows; ++i) {
            EXPECT_EQ(values[i], i % 2 == 0);
            EXPECT_EQ(validity[i], i % 2 == 0);
        }
        EXPECT_EQ(segment->GetStructElementOffsets(label), entry);
    }
}

TEST_P(TestLazyManifest, LazyManifestPreservesInitialMultiFieldTask) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_initial_task_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    milvus::test::V3SegmentTestData test_data(
        schema_,
        1,
        64,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema_));
    auto manifest_segment =
        CreateV3ManifestSegment(test_data, 3150 + (GetParam() ? 100 : 0));
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto int64_column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->GetChunkColumn(
            fields.at("int64"));
    auto string_column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->GetChunkColumn(
            fields.at("string1"));
    ASSERT_NE(int64_column, nullptr);
    ASSERT_NE(string_column, nullptr);
    auto snapshot = segment_impl->TestGetPublishedStateSnapshot();

    const std::vector<std::pair<FieldId, std::shared_ptr<ColumnInterface>>>
        lazy_columns = {
            {fields.at("int64"), int64_column},
            {fields.at("string1"), string_column},
        };
    for (const auto& [field_id, column] : lazy_columns) {
        (void)field_id;
        EXPECT_TRUE(column->IsInMultiFieldColumnGroup());
        int64_t offset = 0;
        EXPECT_FALSE(column->CellsLoaded(&offset, 1));
        EXPECT_TRUE(column->CellsLoaded(nullptr, 0));
        EXPECT_TRUE(IsLazyColumnForTest(column));
    }

    const auto reader_opens =
        QueryStageSampleCount("manifest_reader_open", "success");
    const auto translators =
        QueryStageSampleCount("manifest_translator", "success");
    const auto slots = QueryStageSampleCount("manifest_cache_slot", "success");
    auto memory_before_materialize = segment_impl->GetMemoryUsageInBytes();
    constexpr int kThreadCount = 16;
    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::atomic<bool> failed{false};
    std::vector<std::thread> workers;
    workers.reserve(kThreadCount);
    for (int i = 0; i < kThreadCount; ++i) {
        auto column = i % 2 == 0 ? int64_column : string_column;
        workers.emplace_back([column, &ready, &start, &failed]() {
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            try {
                auto data = column->DataOfChunk(nullptr, 0);
                if (data.get() == nullptr) {
                    failed.store(true, std::memory_order_release);
                }
            } catch (...) {
                failed.store(true, std::memory_order_release);
            }
        });
    }
    while (ready.load(std::memory_order_acquire) != kThreadCount) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (auto& worker : workers) {
        worker.join();
    }

    EXPECT_FALSE(failed.load(std::memory_order_acquire));
    EXPECT_EQ(QueryStageSampleCount("manifest_reader_open", "success"),
              reader_opens + 1);
    EXPECT_EQ(QueryStageSampleCount("manifest_translator", "success"),
              translators + 1);
    EXPECT_EQ(QueryStageSampleCount("manifest_cache_slot", "success"),
              slots + 1);
    // Warm access must not be reported as another cold reader construction.
    ASSERT_NE(int64_column->DataOfChunk(nullptr, 0).get(), nullptr);
    EXPECT_EQ(QueryStageSampleCount("manifest_reader_open", "success"),
              reader_opens + 1);
    EXPECT_GT(int64_column->DataByteSize(), 0);
    EXPECT_GT(string_column->DataByteSize(), 0);
    // The untouched user-field sibling shares the same Task.
    int64_t first_offset = 0;
    auto sibling_column = snapshot->runtime->fields.at(fields.at("string2"));
    EXPECT_TRUE(sibling_column->CellsLoaded(&first_offset, 1));
    EXPECT_EQ(segment_impl->GetMemoryUsageInBytes(), memory_before_materialize);

    segment_impl->DropFieldData(fields.at("int64"));
    EXPECT_EQ(segment_impl->GetMemoryUsageInBytes(), memory_before_materialize);
    auto dropped_column_snapshot =
        segment_impl->TestGetPublishedStateSnapshot();
    EXPECT_EQ(
        dropped_column_snapshot->runtime->fields.count(fields.at("int64")), 0);
}

TEST_P(TestLazyManifest, PrewarmLoadsLazyColumnsAndPkIndex) {
    LazyColumnGroupGuard lazy_group_guard(true);
    // One row group per cache cell, so the lazy group spans several chunks.
    StorageV2CellTargetGuard cell_target_guard(1);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_prewarm_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    // Enough rows for the lazy group to span several 1 MB row groups.
    milvus::test::V3SegmentTestData test_data(
        schema_,
        8,
        16384,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema_));
    auto manifest_segment =
        CreateV3ManifestSegment(test_data, 3190 + (GetParam() ? 100 : 0));
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);
    auto runtime = segment_impl->TestGetPublishedStateSnapshot()->runtime;
    ASSERT_NE(runtime->pk_index_slot, nullptr);
    EXPECT_FALSE(runtime->pk_index_slot->IsCached(0));
    auto column = runtime->GetChunkColumn(fields.at("int64"));
    ASSERT_NE(column, nullptr);
    ASSERT_GT(column->num_chunks(), 2);
    int64_t offset = 0;
    for (const std::string name : {"int64", "string1"}) {
        EXPECT_FALSE(
            runtime->fields.at(fields.at(name))->CellsLoaded(&offset, 1))
            << name;
    }

    // The cell target is 1 byte, so a run holds as many chunks as the load batch
    // has bytes, and the admission capacity caps the batch: num_chunks - 1 warms
    // the lazy group in two runs, the second a single chunk.
    const auto batch_bytes = column->num_chunks() - 1;
    milvus::test::ScopedLoadTransientBudget batch_guard(batch_bytes);
    ASSERT_EQ(FieldDataLoadBatchSplitTargetBytes(), batch_bytes);
    segment_impl->Prewarm(nullptr, {});

    std::vector<int64_t> offsets(column->NumRows());
    std::iota(offsets.begin(), offsets.end(), 0);
    for (const std::string name : {"int64", "string1", "string2"}) {
        EXPECT_TRUE(runtime->fields.at(fields.at(name))
                        ->CellsLoaded(offsets.data(), offsets.size()))
            << name;
    }
    EXPECT_TRUE(runtime->pk_index_slot->IsCached(0));
    ASSERT_NE(runtime->timestamp_index_slot, nullptr);
    EXPECT_TRUE(runtime->timestamp_index_slot->IsCached(0));
}

TEST_P(TestLazyManifest, PrewarmVisitsEachPhysicalGroupOncePerRequest) {
    // Count prefetches at the proxy boundary, including redundant cache hits.
    // Use distinct proxies even for fields backed by the same physical group.
    class CountingProxy final : public ProxyChunkColumn {
     public:
        using ProxyChunkColumn::ProxyChunkColumn;

        void
        Prepare(OpContext*) const override {
        }

        int64_t
        num_chunks() const override {
            return 1;
        }

        void
        PrefetchChunks(OpContext*,
                       const std::vector<int64_t>& ids) const override {
            EXPECT_EQ(ids, std::vector<int64_t>{0});
            ++calls;
            if (cancel_after_prefetch) {
                cancel_after_prefetch->requestCancellation();
            }
        }

        mutable int calls = 0;
        folly::CancellationSource* cancel_after_prefetch = nullptr;
    };

    auto segment = CreateSealedSegment(schema_);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    auto group = [] {
        return std::make_shared<ChunkedColumnGroup>(
            1, 2, [](OpContext*) { return nullptr; });
    };
    auto add = [&](FieldId field, std::shared_ptr<ChunkedColumnGroup> owner) {
        auto proxy = std::make_shared<CountingProxy>(
            std::move(owner), field, (*schema_)[field]);
        runtime->fields.insert_or_assign(field, proxy);
        return proxy;
    };
    auto shared = group();
    auto a = fields.at("string1");
    auto b = fields.at("string2");
    auto c = fields.at("int64");
    auto first = add(a, shared);
    auto second = add(b, shared);
    auto distinct = add(c, group());
    sealed->TestPublishRuntimeResourceState(std::move(runtime));

    sealed->Prewarm(nullptr, {a, b, c});
    EXPECT_EQ(first->calls, 1);
    EXPECT_EQ(second->calls, 0);
    EXPECT_EQ(distinct->calls, 1);
    sealed->Prewarm(nullptr, {b, a});
    EXPECT_EQ(first->calls, 1);
    EXPECT_EQ(second->calls, 1);
    EXPECT_EQ(distinct->calls, 1);

    // The second field has no chunk loop left to observe cancellation.
    folly::CancellationSource source;
    first->cancel_after_prefetch = &source;
    milvus::OpContext ctx(source.getToken());
    try {
        sealed->Prewarm(&ctx, {a, b});
        FAIL() << "expected cancellation before the sibling field";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(first->calls, 2);
    EXPECT_EQ(second->calls, 1);
}

TEST_P(TestLazyManifest, AsyncPrewarmKeepsForegroundLoadAvailable) {
    auto* load_executor = futures::getLoadCPUExecutor();
    auto load_threads = load_executor->numThreads();
    load_executor->setNumThreads(1);
    auto restore_load_threads =
        folly::makeGuard([&] { load_executor->setNumThreads(load_threads); });
    auto await_future = [](CFuture* future) {
        while (!future_is_ready(future)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        void* result = nullptr;
        auto status = future_leak_and_get(future, &result);
        auto code = status.error_code;
        if (code != ErrorCode::Success) {
            free(const_cast<char*>(status.error_msg));
        }
        return code;
    };
    LazyColumnGroupGuard lazy_group_guard(true);
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(policies);
    auto path = UniqueManifestTestPath("prewarm_cancel_cold_metadata");
    auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    milvus::test::V3SegmentTestData data(
        schema_,
        1,
        64,
        128,
        TestLocalPath,
        path,
        PerFieldManifestTestGroupPattern(schema_));
    auto segment = CreateV3ManifestSegment(data, 3195);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto current = sealed->TestGetPublishedStateSnapshot();
    auto reader =
        std::make_shared<BlockingMetadataReader>(current->runtime->reader);
    auto groups = reader->get_column_groups();
    const auto field = fields.at("int64");
    const auto name = schema_->get_storage_column_name(field);
    size_t index = 0;
    for (; index < groups->size(); ++index) {
        const auto& columns = groups->at(index)->columns;
        if (std::find(columns.begin(), columns.end(), name) != columns.end()) {
            break;
        }
    }
    ASSERT_LT(index, groups->size());
    auto staging_segment = CreateSealedSegment(schema_);
    auto* staging =
        dynamic_cast<ChunkedSegmentSealedImpl*>(staging_segment.get());
    ASSERT_NE(staging, nullptr);
    auto column =
        staging
            ->TestStageLoadColumnGroupsWithReader(
                groups,
                storage::LoonFFIPropertiesSingleton::GetInstance()
                    .GetProperties(),
                /*eager_cg_field_ids=*/{},
                /*lazy_cg_field_ids=*/{{static_cast<int>(index), {field}}},
                *current->load_info,
                schema_,
                reader)
            .front();
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
    ASSERT_NE(proxy, nullptr);
    ASSERT_TRUE(proxy->IsLazy());
    ASSERT_FALSE(proxy->IsMaterialized());
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->fields.insert_or_assign(field, column);
    sealed->TestPublishRuntimeResourceState(std::move(runtime));

    auto foreground = CreateSealedSegment(schema_, nullptr, 3196);
    auto* load_segment =
        dynamic_cast<ChunkedSegmentSealedImpl*>(foreground.get());
    ASSERT_NE(load_segment, nullptr);
    load_segment->SetLoadInfo(MakeV3ManifestLoadInfo(data, 3196));

    auto load_executing =
        milvus::monitor::internal_cgo_executing_task_total_load.Value();
    auto prewarm_executing =
        milvus::monitor::internal_cgo_executing_task_total_prewarm.Value();
    reader->Arm();
    auto started = reader->Started();
    const int64_t field_id = field.get();
    using FuturePtr = std::unique_ptr<CFuture, decltype(&future_destroy)>;
    FuturePtr warm(AsyncSegmentPrewarm(
                       static_cast<SegmentInterface*>(sealed), &field_id, 1),
                   future_destroy);
    auto warming = std::async(std::launch::async, await_future, warm.get());
    FuturePtr load(nullptr, future_destroy);
    std::future<int> loading;
    auto release = folly::makeGuard([&] { reader->Release(); });
    ASSERT_EQ(started.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(milvus::monitor::internal_cgo_pool_size_prewarm.Value(), 1);
    EXPECT_EQ(
        milvus::monitor::internal_cgo_executing_task_total_prewarm.Value(),
        prewarm_executing + 1);
    EXPECT_EQ(milvus::monitor::internal_cgo_executing_task_total_load.Value(),
              load_executing);

    load.reset(AsyncSegmentLoad(CTraceContext{},
                                static_cast<SegmentInterface*>(load_segment)));
    loading = std::async(std::launch::async, await_future, load.get());
    EXPECT_EQ(loading.wait_for(std::chrono::seconds(5)),
              std::future_status::ready)
        << "foreground load waited for the blocked prewarm";
    EXPECT_FALSE(future_is_ready(warm.get()));

    future_cancel(warm.get());
    reader->Release();
    EXPECT_EQ(warming.get(), ErrorCode::FollyCancel);
    EXPECT_EQ(loading.get(), ErrorCode::Success);
    EXPECT_FALSE(proxy->IsMaterialized());
    // The prewarm executor is independent of the storage reader's I/O mode.
    EXPECT_EQ(reader->sync_calls + reader->async_calls, 1);

    OpContext fresh_ctx;
    sealed->Prewarm(&fresh_ctx, {field});
    EXPECT_TRUE(proxy->IsMaterialized());
    EXPECT_EQ(reader->sync_calls + reader->async_calls, 2);
}

TEST_P(TestLazyManifest, ConcurrentAsyncPrewarmAndCancellationOnSameSegment) {
    const auto prev_cpu_num = milvus::CPU_NUM;
    const auto prev_prewarm_threads = executor_get_prewarm_thread_num();
    auto restore_prewarm = folly::makeGuard([&] {
        milvus::InitCpuNum(prev_cpu_num);
        executor_set_prewarm_thread_num(prev_prewarm_threads);
    });
    milvus::InitCpuNum(std::max(prev_cpu_num, 4));
    ASSERT_EQ(executor_set_prewarm_thread_num(2), 2);

    auto await_future = [](CFuture* future) {
        while (!future_is_ready(future)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        void* result = nullptr;
        auto status = future_leak_and_get(future, &result);
        auto code = status.error_code;
        if (code != ErrorCode::Success) {
            free(const_cast<char*>(status.error_msg));
        }
        return code;
    };

    LazyColumnGroupGuard lazy_group_guard(true);
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(policies);

    auto path = UniqueManifestTestPath("concurrent_prewarm_same_segment");
    auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    milvus::test::V3SegmentTestData data(
        schema_,
        1,
        64,
        128,
        TestLocalPath,
        path,
        PerFieldManifestTestGroupPattern(schema_));
    auto segment = CreateV3ManifestSegment(data, 3197);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto current = sealed->TestGetPublishedStateSnapshot();
    auto groups = current->runtime->reader->get_column_groups();

    auto find_group = [&](FieldId fid) -> size_t {
        const auto name = schema_->get_storage_column_name(fid);
        for (size_t i = 0; i < groups->size(); ++i) {
            const auto& cols = groups->at(i)->columns;
            if (std::find(cols.begin(), cols.end(), name) != cols.end()) {
                return i;
            }
        }
        return groups->size();
    };

    const auto field_a = fields.at("int64");
    const auto field_b = fields.at("string1");
    const size_t idx_a = find_group(field_a);
    const size_t idx_b = find_group(field_b);
    ASSERT_LT(idx_a, groups->size());
    ASSERT_LT(idx_b, groups->size());
    ASSERT_NE(idx_a, idx_b);

    auto reader_a =
        std::make_shared<BlockingMetadataReader>(current->runtime->reader);
    auto reader_b =
        std::make_shared<BlockingMetadataReader>(current->runtime->reader);

    auto stage_lazy =
        [&](size_t idx,
            FieldId fid,
            const std::shared_ptr<BlockingMetadataReader>& reader) {
            auto staging_segment = CreateSealedSegment(schema_);
            auto* staging =
                dynamic_cast<ChunkedSegmentSealedImpl*>(staging_segment.get());
            EXPECT_NE(staging, nullptr);
            return staging
                ->TestStageLoadColumnGroupsWithReader(
                    groups,
                    storage::LoonFFIPropertiesSingleton::GetInstance()
                        .GetProperties(),
                    /*eager_cg_field_ids=*/{},
                    /*lazy_cg_field_ids=*/{{static_cast<int>(idx), {fid}}},
                    *current->load_info,
                    schema_,
                    reader)
                .front();
        };

    auto col_a = stage_lazy(idx_a, field_a, reader_a);
    auto col_b = stage_lazy(idx_b, field_b, reader_b);
    auto proxy_a = std::dynamic_pointer_cast<ProxyChunkColumn>(col_a);
    auto proxy_b = std::dynamic_pointer_cast<ProxyChunkColumn>(col_b);
    ASSERT_NE(proxy_a, nullptr);
    ASSERT_NE(proxy_b, nullptr);
    ASSERT_FALSE(proxy_a->IsMaterialized());
    ASSERT_FALSE(proxy_b->IsMaterialized());

    {
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        runtime->fields.insert_or_assign(field_a, col_a);
        runtime->fields.insert_or_assign(field_b, col_b);
        sealed->TestPublishRuntimeResourceState(std::move(runtime));
    }

    const int64_t fid_a = field_a.get();
    const int64_t fid_b = field_b.get();
    using FuturePtr = std::unique_ptr<CFuture, decltype(&future_destroy)>;

    reader_a->Arm();
    reader_b->Arm();
    auto started_a = reader_a->Started();
    auto started_b = reader_b->Started();
    {
        FuturePtr warm_a(AsyncSegmentPrewarm(
                             static_cast<SegmentInterface*>(sealed), &fid_a, 1),
                         future_destroy);
        FuturePtr warm_b(AsyncSegmentPrewarm(
                             static_cast<SegmentInterface*>(sealed), &fid_b, 1),
                         future_destroy);
        std::future<int> fut_a;
        std::future<int> fut_b;
        auto release_both = folly::makeGuard([&] {
            reader_a->Release();
            reader_b->Release();
        });
        fut_a = std::async(std::launch::async, await_future, warm_a.get());
        fut_b = std::async(std::launch::async, await_future, warm_b.get());

        // Both AsyncSegmentPrewarm futures must run concurrently on the same sealed segment.
        ASSERT_EQ(started_a.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        ASSERT_EQ(started_b.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(milvus::monitor::internal_cgo_pool_size_prewarm.Value(), 2);

        // Canceling only warm_a must not abort sibling warm_b on the same segment.
        future_cancel(warm_a.get());
        reader_a->Release();
        ASSERT_EQ(fut_a.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(fut_a.get(), ErrorCode::FollyCancel);
        EXPECT_FALSE(proxy_a->IsMaterialized());
        EXPECT_FALSE(future_is_ready(warm_b.get()));

        reader_b->Release();
        ASSERT_EQ(fut_b.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(fut_b.get(), ErrorCode::Success);
        EXPECT_TRUE(proxy_b->IsMaterialized());
    }

    // Stage a fresh lazy column with a fresh blocking reader on field_a so two
    // concurrent AsyncSegmentPrewarm calls deterministically overlap on the exact
    // same unloaded field without deadlocking.
    auto reader_same =
        std::make_shared<BlockingMetadataReader>(current->runtime->reader);
    auto col_same = stage_lazy(idx_a, field_a, reader_same);
    auto proxy_same = std::dynamic_pointer_cast<ProxyChunkColumn>(col_same);
    ASSERT_NE(proxy_same, nullptr);
    ASSERT_FALSE(proxy_same->IsMaterialized());
    {
        auto next_runtime = sealed->TestCloneMutableRuntimeResourceState();
        next_runtime->fields.insert_or_assign(field_a, col_same);
        sealed->TestPublishRuntimeResourceState(std::move(next_runtime));
    }

    reader_same->Arm();
    auto started_same = reader_same->Started();
    const auto prewarm_executing_before =
        milvus::monitor::internal_cgo_executing_task_total_prewarm.Value();
    {
        FuturePtr same_1(AsyncSegmentPrewarm(
                             static_cast<SegmentInterface*>(sealed), &fid_a, 1),
                         future_destroy);
        FuturePtr same_2(nullptr, future_destroy);
        std::future<int> f1;
        std::future<int> f2;
        auto release_same = folly::makeGuard([&] { reader_same->Release(); });
        f1 = std::async(std::launch::async, await_future, same_1.get());
        ASSERT_EQ(started_same.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);

        // Launch the second prewarm on the exact same unloaded field while the
        // first is blocked in reader_same; it enters the 2nd prewarm worker and
        // waits on ChunkedColumnGroup's lazy-init mutex until the first publishes.
        same_2.reset(AsyncSegmentPrewarm(
            static_cast<SegmentInterface*>(sealed), &fid_a, 1));
        f2 = std::async(std::launch::async, await_future, same_2.get());
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (
            milvus::monitor::internal_cgo_executing_task_total_prewarm.Value() <
                prewarm_executing_before + 2 &&
            std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_GE(
            milvus::monitor::internal_cgo_executing_task_total_prewarm.Value(),
            prewarm_executing_before + 2);
        EXPECT_FALSE(future_is_ready(same_1.get()));
        EXPECT_FALSE(future_is_ready(same_2.get()));

        reader_same->Release();
        ASSERT_EQ(f1.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        ASSERT_EQ(f2.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(f1.get(), ErrorCode::Success);
        EXPECT_EQ(f2.get(), ErrorCode::Success);
        EXPECT_TRUE(proxy_same->IsMaterialized());
        EXPECT_EQ(reader_same->sync_calls + reader_same->async_calls, 1);
    }
}

TEST_P(TestLazyManifest, LazyManifestDefersTextMatchAfterIndexCreation) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    auto text_schema = CreateTextMatchManifestSchema(GetParam());
    auto text_field = text_schema->get_field_id(FieldName("string1"));
    const auto suffix = GetParam() ? "varchar" : "int64";
    const auto base_path_a = UniqueManifestTestPath(
        std::string("lazy_manifest_text_match_a_") + suffix);
    const auto base_path_b = UniqueManifestTestPath(
        std::string("lazy_manifest_text_match_b_") + suffix);
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard_a(fs, base_path_a);
    StorageV2TempDirGuard dir_guard_b(fs, base_path_b);
    milvus::test::V3SegmentTestData test_data_a(
        text_schema,
        1,
        64,
        128,
        TestLocalPath,
        base_path_a,
        LazyManifestTestGroupPattern(text_schema));
    milvus::test::V3SegmentTestData test_data_b(
        text_schema,
        1,
        64,
        128,
        TestLocalPath,
        base_path_b,
        LazyManifestTestGroupPattern(text_schema));

    constexpr int64_t segment_id = 3178;
    auto manifest_segment =
        CreateV3ManifestSegment(test_data_a, segment_id, 0, text_schema);
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto initial_snapshot = segment_impl->TestGetPublishedStateSnapshot();
    auto initial_column = initial_snapshot->runtime->fields.at(text_field);
    ASSERT_NE(initial_column, nullptr);
    EXPECT_FALSE(IsLazyColumnForTest(initial_column));
    ASSERT_NE(initial_snapshot->load_info, nullptr);
    EXPECT_TRUE(initial_snapshot->load_info->HasTextIndexCreated(text_field));

    milvus::OpContext op_ctx;
    segment_impl->Reopen(&op_ctx,
                         MakeV3ManifestLoadInfo(test_data_b, segment_id));

    auto reopened_snapshot = segment_impl->TestGetPublishedStateSnapshot();
    auto reopened_column =
        reopened_snapshot->runtime->GetChunkColumn(text_field);
    ASSERT_NE(reopened_column, nullptr);
    EXPECT_TRUE(IsLazyColumnForTest(reopened_column));
    int64_t offset = 0;
    EXPECT_FALSE(reopened_column->CellsLoaded(&offset, 1));

    auto data = reopened_column->DataOfChunk(nullptr, 0);
    EXPECT_NE(data.get(), nullptr);
    EXPECT_TRUE(reopened_column->CellsLoaded(&offset, 1));
}

TEST_P(TestLazyManifest,
       LazyManifestFieldPreCancellationAllowsFreshContextRetry) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_field_cancel_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    constexpr int64_t kNumRows = 64;
    milvus::test::V3SegmentTestData test_data(
        schema_,
        1,
        kNumRows,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema_));
    auto manifest_segment =
        CreateV3ManifestSegment(test_data, 3171 + (GetParam() ? 100 : 0));
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto snapshot = segment_impl->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot->runtime, nullptr);
    auto column = snapshot->runtime->GetChunkColumn(fields.at("int64"));
    ASSERT_NE(column, nullptr);
    EXPECT_TRUE(IsLazyColumnForTest(column));
    int64_t first_offset = 0;
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

    folly::CancellationSource source;
    source.requestCancellation();
    milvus::OpContext cancelled_ctx(source.getToken());
    try {
        (void)column->DataOfChunk(&cancelled_ctx, 0);
        FAIL() << "expected cancelled field materialization";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

    milvus::OpContext fresh_ctx;
    auto data = column->DataOfChunk(&fresh_ctx, 0);
    ASSERT_NE(data.get(), nullptr);
    EXPECT_TRUE(column->CellsLoaded(&first_offset, 1));
    EXPECT_GT(column->DataByteSize(), 0);
}

TEST_P(TestLazyManifest, LazyManifestFirstNonCancellationFailureIsRetryable) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_failure_retry_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    constexpr int64_t kNumRows = 64;
    milvus::test::V3SegmentTestData test_data(
        schema_,
        1,
        kNumRows,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema_));
    auto manifest_segment =
        CreateV3ManifestSegment(test_data, 3174 + (GetParam() ? 100 : 0));
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);
    auto snapshot = segment_impl->TestGetPublishedStateSnapshot();
    ASSERT_NE(snapshot->runtime, nullptr);
    ASSERT_NE(snapshot->runtime->reader, nullptr);

    auto column_groups = snapshot->runtime->reader->get_column_groups();
    ASSERT_NE(column_groups, nullptr);
    auto field_id = fields.at("int64");
    auto storage_name = schema_->get_storage_column_name(field_id);
    auto group_it = std::find_if(
        column_groups->begin(), column_groups->end(), [&](const auto& group) {
            return group != nullptr &&
                   std::find(group->columns.begin(),
                             group->columns.end(),
                             storage_name) != group->columns.end();
        });
    ASSERT_NE(group_it, column_groups->end());
    auto target_group = *group_it;
    ASSERT_FALSE(target_group->files.empty());
    const auto original_path = target_group->files.front().path;
    const auto unavailable_path = original_path + ".lazy-retry-unavailable";
    ASSERT_TRUE(fs->Move(original_path, unavailable_path).ok());
    auto restore_file = folly::makeGuard([&]() {
        static_cast<void>(fs->Move(unavailable_path, original_path));
    });

    auto column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->GetChunkColumn(
            field_id);
    ASSERT_NE(column, nullptr);
    int64_t first_offset = 0;
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

    auto failed_load_stages = [] {
        return QueryStageSampleCount("manifest_reader_open", "error") +
               QueryStageSampleCount("manifest_load_cells", "error");
    };
    const auto failures_before = failed_load_stages();
    std::optional<ErrorCode> first_error;
    try {
        (void)column->DataOfChunk(nullptr, 0);
    } catch (const SegcoreError& err) {
        first_error = err.get_error_code();
    }

    proto::plan::GenericValue value;
    value.set_int64_val(17);
    auto term_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(field_id, DataType::INT64),
        std::vector<proto::plan::GenericValue>{value});
    auto filter_node =
        std::make_shared<plan::FilterBitsNode>("filter_1", term_expr);
    auto query_context =
        std::make_shared<exec::QueryContext>("lazy_manifest_failure_retry",
                                             manifest_segment.get(),
                                             kNumRows,
                                             MAX_TIMESTAMP);
    auto task = exec::Task::Create("lazy_manifest_failure_retry_task",
                                   plan::PlanFragment(filter_node),
                                   0,
                                   query_context);
    std::optional<ErrorCode> operator_error;
    std::exception_ptr unexpected_error;
    try {
        while (task->Next()) {
        }
    } catch (const SegcoreError& err) {
        operator_error = err.get_error_code();
    } catch (...) {
        unexpected_error = std::current_exception();
    }

    if (unexpected_error != nullptr) {
        std::rethrow_exception(unexpected_error);
    }

    EXPECT_GT(failed_load_stages(), failures_before);
    ASSERT_TRUE(first_error.has_value());
    EXPECT_NE(*first_error, ErrorCode::FollyCancel);
    ASSERT_TRUE(operator_error.has_value());
    EXPECT_EQ(*operator_error, *first_error);
    EXPECT_NE(*operator_error, ErrorCode::UnexpectedError);
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

    ASSERT_TRUE(fs->Move(unavailable_path, original_path).ok());
    restore_file.dismiss();
    auto data = column->DataOfChunk(nullptr, 0);
    ASSERT_NE(data.get(), nullptr);
    EXPECT_GT(column->DataByteSize(), 0);
}

TEST_P(TestLazyManifest,
       LazyManifestKeepsWarmupDisabledAfterGlobalConfigChanges) {
    LazyColumnGroupGuard lazy_group_guard(true);
    StorageV2CellTargetGuard cell_target_guard(1);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard disable_warmup_guard(warmup_policies);

    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_fixed_warmup_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    constexpr int64_t kRowsPerBatch = 64;
    milvus::test::V3SegmentTestData test_data(
        schema_,
        2,
        kRowsPerBatch,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema_));
    auto manifest_segment =
        CreateV3ManifestSegment(test_data, 3154 + (GetParam() ? 100 : 0));
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);
    auto column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->GetChunkColumn(
            fields.at("int64"));
    ASSERT_NE(column, nullptr);
    int64_t first_offset = 0;
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

    auto sync_policies = warmup_policies;
    sync_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard sync_warmup_guard(sync_policies);

    ASSERT_GT(column->num_chunks(), 0);
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

    auto take =
        column->Take(nullptr,
                     ColumnInterface::TakeOptions{
                         ColumnInterface::OffsetView::From(&first_offset, 1),
                         ColumnInterface::TargetType::Int64,
                         nullptr,
                         TakePinPolicy::Batch});
    ASSERT_NE(take, nullptr);
    EXPECT_TRUE(take->Get<int64_t>(0).is_valid);
    EXPECT_TRUE(column->CellsLoaded(&first_offset, 1));
}

TEST_P(TestLazyManifest, PreparedPlanKeepsDisabledWarmupBeforeExecution) {
    LazyColumnGroupGuard lazy_guard(true);
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(policies);
    const auto path = UniqueManifestTestPath(
        std::string("prepared_lazy_") + (GetParam() ? "varchar" : "int64"));
    auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    milvus::test::V3SegmentTestData data(schema_,
                                         1,
                                         64,
                                         128,
                                         TestLocalPath,
                                         path,
                                         LazyManifestTestGroupPattern(schema_));
    auto info = MakeV3ManifestLoadInfo(data, 3290 + (GetParam() ? 100 : 0));
    auto segment = CreateSealedSegment(schema_,
                                       nullptr,
                                       info.segmentid(),
                                       SegcoreConfig::default_config(),
                                       false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(info);
    milvus::OpContext ctx;
    auto plan = sealed->PrepareLoadPlan(&ctx);
    const auto deferred = DeferredFields(plan->diff);
    ASSERT_FALSE(deferred.empty());
    for (const auto id : deferred) {
        EXPECT_NE(id, schema_->get_primary_field_id().value());
        EXPECT_FALSE(SystemProperty::Instance().IsSystem(id));
    }
    for (const auto policy :
         {CacheWarmupPolicy_Sync, CacheWarmupPolicy_Async}) {
        policies.scalarFieldCacheWarmupPolicy = policy;
        CacheWarmupPolicyGuard enabled_guard(policies);
        auto enabled_plan = sealed->PrepareLoadPlan(&ctx);
        EXPECT_FALSE(
            DeferredFields(enabled_plan->diff).contains(fields.at("int64")));
    }
    policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard sync_guard(policies);
    LazyColumnGroupGuard disable_lazy_guard(false);
    auto new_plan = sealed->PrepareLoadPlan(&ctx);
    EXPECT_TRUE(DeferredFields(new_plan->diff).empty());
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *plan));
    auto column = sealed->TestGetPublishedStateSnapshot()->runtime->fields.at(
        fields.at("int64"));
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
    ASSERT_NE(proxy, nullptr);
    EXPECT_TRUE(proxy->IsLazy());
    EXPECT_FALSE(proxy->IsMaterialized());
    const int64_t offset = 0;
    auto take = column->Take(nullptr,
                             ColumnInterface::TakeOptions{
                                 ColumnInterface::OffsetView::From(&offset, 1),
                                 ColumnInterface::TargetType::Int64,
                                 nullptr,
                                 TakePinPolicy::Batch});
    ASSERT_NE(take, nullptr);
    EXPECT_TRUE(take->Get<int64_t>(0).is_valid);
    EXPECT_TRUE(proxy->IsMaterialized());

    milvus::test::V3SegmentTestData replacement_data(
        schema_,
        1,
        64,
        128,
        TestLocalPath,
        path + "/replacement",
        LazyManifestTestGroupPattern(schema_));
    auto replacement =
        MakeV3ManifestLoadInfo(replacement_data, info.segmentid());
    auto replacement_plan = [&] {
        auto disabled = policies;
        disabled.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
        CacheWarmupPolicyGuard disabled_guard(disabled);
        LazyColumnGroupGuard enabled_lazy_guard(true);
        return sealed->PrepareLoadPlan(&ctx, &replacement);
    }();
    ASSERT_FALSE(DeferredFields(replacement_plan->diff).empty());
    ASSERT_FALSE(replacement_plan->diff.column_groups_to_replace.empty());
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *replacement_plan));
    auto replaced = std::dynamic_pointer_cast<ProxyChunkColumn>(
        sealed->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("int64")));
    ASSERT_NE(replaced, nullptr);
    EXPECT_TRUE(replaced->IsLazy());
    EXPECT_FALSE(replaced->IsMaterialized());
}

namespace {

// Serialize the index so the prepared plan loads it through the sealed loader.
void
AddBackfillSortIndex(proto::segcore::SegmentLoadInfo& info,
                     FieldId field,
                     const std::vector<int64_t>& values,
                     ValidityView validity = {}) {
    const index::ScalarBuildBatch<int64_t> batch{values, validity};
    const Config params{{"field_type", DataType::INT64},
                        {"value_type", DataType::INT64},
                        {"nested", false},
                        {"nullable", true},
                        {index::SCALAR_INDEX_ENGINE_VERSION, 3}};
    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<int64_t>>::Instance()
            .Create(index::families::kSort, params);
    auto artifact = std::move(*builder).Build({std::span(&batch, 1)});
    constexpr int64_t kIndexID = 6001;
    constexpr int64_t kBuildID = 7001;
    constexpr int64_t kIndexVersion = 1;
    storage::FieldDataMeta field_meta{
        info.collectionid(), info.partitionid(), info.segmentid(), field.get()};
    storage::IndexMeta index_meta{
        info.segmentid(), field.get(), kBuildID, kIndexVersion};
    storage::FileManagerContext file_ctx(
        field_meta,
        index_meta,
        storage::RemoteChunkManagerSingleton::GetInstance()
            .GetRemoteChunkManager(),
        GetDefaultArrowFileSystem());
    storage::MemFileManagerImpl manager(file_ctx);
    const auto name =
        index::PackedScalarIndexFileName(index::ScalarIndexType::STLSORT);
    auto writer = manager.CreateIndexEntryWriterUnified(name);
    artifact->Serialize(*writer);
    writer->Finish();
    const auto file = manager.GetRemoteIndexObjectPrefix() + "/" + name;

    auto* idx = info.add_index_infos();
    idx->set_fieldid(field.get());
    idx->set_indexid(kIndexID);
    idx->set_buildid(kBuildID);
    idx->set_index_version(kIndexVersion);
    idx->set_current_scalar_index_version(3);
    idx->set_num_rows(values.size());
    idx->set_index_size(writer->GetTotalBytesWritten());
    idx->add_index_file_paths(file);
    for (const auto& [key, value] : std::map<std::string, std::string>{
             {index::INDEX_TYPE, index::ASCENDING_SORT},
             {milvus::LOAD_PRIORITY, "HIGH"},
             {"warmup", "sync"}}) {
        auto* param = idx->add_index_params();
        param->set_key(key);
        param->set_value(value);
    }
}

// Read the physical column directly so the index cannot mask a stale default.
void
ExpectBackfillColumn(ChunkedSegmentSealedImpl& sealed,
                     FieldId field,
                     const std::vector<int64_t>& expected,
                     bool filled,
                     ValidityView validity = {}) {
    auto state = sealed.TestGetPublishedStateSnapshot();
    EXPECT_EQ(state->load_info->IsFieldFilledWithDefault(field), filled);
    ASSERT_TRUE(state->runtime->fields.contains(field));
    auto take = state->runtime->fields.at(field)->Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::Range(0, expected.size()),
            ColumnInterface::TargetType::Int64});
    ASSERT_NE(take, nullptr);
    for (size_t i = 0; i < expected.size(); ++i) {
        SCOPED_TRACE(i);
        const auto item = take->Get<int64_t>(i);
        const bool valid = !validity || validity[i];
        EXPECT_EQ(item.is_valid, valid);
        if (valid) {
            EXPECT_EQ(item.value, expected[i]);
        } else {
            EXPECT_FALSE(item.value.has_value());
        }
    }
}

}  // namespace

TEST(ChunkedSegmentSealedStorageV2, RawIndexSkipsOnlyUnneededBinlogActions) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    config.set_prefer_field_data_when_index_has_raw_data(false);
    auto schema = std::make_shared<Schema>();
    schema->set_primary_field_id(schema->AddDebugField("pk", DataType::INT64));
    const auto field = schema->AddDebugField("added", DataType::INT64, true);
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(STORAGE_V2);
    auto* group = info.add_binlog_paths();
    group->set_fieldid(1);
    group->add_child_fields(field.get());
    group->add_binlogs()->set_log_path("/backfill");
    SegmentLoadInfo target(info, schema);
    ChunkedSegmentSealedImpl sealed(schema, nullptr, config, 3293);
    LoadDiffInputState existing;
    existing.ready_index_raw_data.emplace(field, true);
    LoadDiff diff;
    diff.binlogs_to_replace.emplace_back(std::vector<FieldId>{field}, *group);
    auto prepare = [&] {
        return sealed.TestPrepareLoadActions(target, diff, schema, existing);
    };
    EXPECT_TRUE(prepare().binlogs_to_replace.empty());
    existing.raw_ready_fields.insert(field);
    EXPECT_EQ(prepare().binlogs_to_replace.size(), 1u);
    existing.raw_ready_fields.clear();
    existing.stored_fields.insert(field);
    EXPECT_EQ(prepare().binlogs_to_replace.size(), 1u);
    diff.field_data_to_drop.insert(field);
    EXPECT_TRUE(prepare().binlogs_to_replace.empty());
    diff.field_data_to_drop.clear();
    diff.binlogs_to_load.swap(diff.binlogs_to_replace);
    EXPECT_TRUE(prepare().binlogs_to_load.empty());
}

TEST(ChunkedSegmentSealedStorageV2,
     PreparedBinlogBackfillReplacesIndexedDefault) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    config.set_prefer_field_data_when_index_has_raw_data(false);

    auto schema = std::make_shared<Schema>();
    schema->set_schema_version(0);
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    auto evolved = std::make_shared<Schema>(*schema);
    evolved->set_schema_version(1);
    DefaultValueType default_value;
    default_value.set_long_data(7);
    const auto added = evolved->AddDebugFieldWithDefaultValue(
        "added", DataType::INT64, default_value);
    auto layout = std::make_shared<const SealedFieldLayout>(
        evolved, LoadScope::FromLegacySchema(*evolved));

    // Write the PK and timestamp separately from the nullable backfill group.
    auto fs = GetDefaultArrowFileSystem();
    const auto root = UniqueManifestTestPath("prepared_binlog_backfill");
    StorageV2TempDirGuard dir_guard(fs, root);
    ASSERT_TRUE(fs->CreateDir(root).ok());
    std::vector<std::string> paths{root + "/1.parquet", root + "/2.parquet"};
    std::vector<std::vector<int>> groups{{0, 1}, {2}};
    auto storage_config = milvus_storage::StorageConfig();
    auto arrow_schema = evolved->ConvertToArrowSchema();
    auto writer = milvus_storage::PackedRecordBatchWriter::Make(
                      fs, paths, arrow_schema, storage_config, groups)
                      .ValueOrDie();
    const std::vector<int64_t> values{31, 0, 23, 44};
    const bool valid[] = {true, false, true, true};
    const auto validity = ValidityView::FromExpanded(valid);
    arrow::Int64Builder ids;
    arrow::Int64Builder backfill;
    ASSERT_TRUE(ids.AppendValues({1, 2, 3, 4}).ok());
    for (size_t i = 0; i < values.size(); ++i) {
        const auto status =
            valid[i] ? backfill.Append(values[i]) : backfill.AppendNull();
        ASSERT_TRUE(status.ok());
    }
    auto rows = ids.Finish().ValueOrDie();
    auto batch =
        arrow::RecordBatch::Make(arrow_schema,
                                 values.size(),
                                 {rows, rows, backfill.Finish().ValueOrDie()});
    ASSERT_TRUE(writer->Write(batch).ok());
    ASSERT_TRUE(writer->Close().ok());

    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(3292);
    info.set_collectionid(1);
    info.set_partitionid(1);
    info.set_storageversion(STORAGE_V2);
    info.set_num_of_rows(values.size());
    auto add_group = [&](int group_id,
                         std::initializer_list<FieldId> children) {
        auto* group = info.add_binlog_paths();
        group->set_fieldid(group_id);
        for (const auto child : children) {
            group->add_child_fields(child.get());
        }
        auto* log = group->add_binlogs();
        log->set_log_path(paths[group_id]);
        log->set_entries_num(values.size());
        log->set_memory_size(values.size() * children.size() * sizeof(int64_t));
    };
    add_group(0, {pk, TimestampFieldID});
    ChunkedSegmentSealedImpl sealed(schema, nullptr, config, info.segmentid());
    sealed.SetLoadInfo(info);
    milvus::OpContext ctx;
    auto plan = sealed.PrepareLoadPlan(&ctx);
    ASSERT_TRUE(sealed.ExecuteLoadPlan(&ctx, *plan));
    ASSERT_TRUE(sealed.HasFieldData(pk));

    plan = sealed.PrepareLoadPlan(&ctx, &info, layout);
    ASSERT_EQ(plan->diff.fields_to_fill_default, std::vector<FieldId>{added});
    ASSERT_TRUE(sealed.ExecuteLoadPlan(&ctx, *plan));
    const std::vector<int64_t> defaults(values.size(), 7);
    ExpectBackfillColumn(sealed, added, defaults, true);

    AddBackfillSortIndex(info, added, values, validity);
    plan = sealed.PrepareLoadPlan(&ctx, &info, layout);
    ASSERT_TRUE(plan->diff.indexes_to_load.contains(added));
    ASSERT_TRUE(sealed.ExecuteLoadPlan(&ctx, *plan));
    ASSERT_TRUE(sealed.IndexHasRawData(added));
    ExpectBackfillColumn(sealed, added, defaults, true);

    add_group(1, {added});
    plan = sealed.PrepareLoadPlan(&ctx, &info, layout);
    EXPECT_TRUE(plan->diff.binlogs_to_load.empty());
    EXPECT_TRUE(plan->diff.field_data_to_drop.empty());
    ASSERT_EQ(plan->diff.binlogs_to_replace.size(), 1u);
    EXPECT_EQ(plan->diff.binlogs_to_replace.front().first,
              std::vector<FieldId>{added});
    ASSERT_TRUE(sealed.ExecuteLoadPlan(&ctx, *plan));
    EXPECT_TRUE(sealed.IndexHasRawData(added));
    ExpectBackfillColumn(sealed, added, values, false, validity);
}

TEST_P(TestLazyManifest, PreparedBackfillReplacesDefaultAfterScalarIndex) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    config.set_prefer_field_data_when_index_has_raw_data(false);
    const auto path = UniqueManifestTestPath("prepared_scalar_backfill");
    auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    schema_->set_schema_version(0);
    const std::vector<int64_t> values{31, 12, 23, 44};
    milvus::test::V3SegmentTestData data(
        schema_, 1, values.size(), 128, TestLocalPath, path);
    auto info = MakeV3ManifestLoadInfo(data, 3291 + (GetParam() ? 100 : 0));
    auto segment =
        CreateSealedSegment(schema_, nullptr, info.segmentid(), config, false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(info);
    milvus::OpContext ctx;
    auto plan = sealed->PrepareLoadPlan(&ctx);
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *plan));

    auto evolved = std::make_shared<Schema>(*schema_);
    evolved->set_schema_version(1);
    DefaultValueType default_value;
    default_value.set_long_data(7);
    const auto added = evolved->AddDebugFieldWithDefaultValue(
        "added", DataType::INT64, default_value);
    auto layout = std::make_shared<const SealedFieldLayout>(
        evolved, LoadScope::FromLegacySchema(*evolved));
    plan = sealed->PrepareLoadPlan(&ctx, &info, layout);
    ASSERT_EQ(plan->diff.fields_to_fill_default, std::vector<FieldId>{added});
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *plan));
    const std::vector<int64_t> defaults(values.size(), 7);
    ExpectBackfillColumn(*sealed, added, defaults, true);

    AddBackfillSortIndex(info, added, values);
    plan = sealed->PrepareLoadPlan(&ctx, &info, layout);
    ASSERT_TRUE(plan->diff.indexes_to_load.contains(added));
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *plan));
    ASSERT_TRUE(sealed->IndexHasRawData(added));
    ExpectBackfillColumn(*sealed, added, defaults, true);

    // Commit just the new group, retaining every file from the first revision.
    auto extra = std::make_shared<Schema>();
    extra->AddField(
        FieldName("added"), added, DataType::INT64, true, default_value);
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues(values).ok());
    auto batch = arrow::RecordBatch::Make(extra->ConvertToLoonArrowSchema(),
                                          values.size(),
                                          {builder.Finish().ValueOrDie()});
    const auto source_path = path + "/backfill";
    const auto source_version = milvus::test::WriteRecordBatchesToV3(
        extra, source_path, {batch}, std::to_string(added.get()));
    auto source = milvus_storage::api::transaction::Transaction::Open(
                      fs, source_path, source_version)
                      .ValueOrDie();
    auto manifest = source->GetManifest().ValueOrDie();
    ASSERT_EQ(manifest->columnGroups().size(), 1u);
    auto txn = milvus_storage::api::transaction::Transaction::Open(
                   fs, data.BasePath(), data.Version())
                   .ValueOrDie();
    txn->AddColumnGroup(manifest->columnGroups().front());
    const auto version = txn->Commit().ValueOrDie();
    ASSERT_EQ(version, data.Version() + 1);
    info.set_manifest_path(
        nlohmann::json({{"base_path", data.BasePath()}, {"ver", version}})
            .dump());
    plan = sealed->PrepareLoadPlan(&ctx, &info, layout);
    EXPECT_TRUE(plan->diff.indexes_to_load.empty());
    EXPECT_TRUE(plan->diff.column_groups_to_lazyload.empty());
    EXPECT_TRUE(plan->diff.column_groups_to_load.empty());
    EXPECT_EQ(plan->diff.column_groups_to_lazyreplace.size(), 1u);
    ASSERT_TRUE(sealed->ExecuteLoadPlan(&ctx, *plan));
    EXPECT_TRUE(sealed->IndexHasRawData(added));
    ExpectBackfillColumn(*sealed, added, values, false);
}

TEST_P(TestLazyManifest, LazyManifestRetrieveSizeAndValuesAreCorrect) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_retrieve_size_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    constexpr int64_t kNumRows = 64;
    constexpr Timestamp kCommitTs = 1000;
    milvus::test::V3SegmentTestData test_data(
        schema_,
        1,
        kNumRows,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema_));
    int64_t eager_avg_size = 0;
    {
        LazyColumnGroupGuard eager_group_guard(false);
        auto eager_segment = CreateSegmentByLoadInfo(
            MakeV3ManifestLoadInfo(test_data, 3156 + (GetParam() ? 100 : 0)),
            true,
            kCommitTs);
        eager_avg_size = static_cast<SegmentInterface*>(eager_segment.get())
                             ->get_field_avg_size(fields.at("string1"));
    }
    ASSERT_GT(eager_avg_size, 0);

    auto manifest_segment = CreateSegmentByLoadInfo(
        MakeV3ManifestLoadInfo(test_data, 3155 + (GetParam() ? 100 : 0)),
        true,
        kCommitTs);
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto string_column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("string1"));
    ASSERT_NE(string_column, nullptr);
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(string_column);
    ASSERT_NE(proxy, nullptr);
    ASSERT_TRUE(proxy->IsLazy());
    ASSERT_FALSE(proxy->IsMaterialized());

    auto* segment_interface =
        static_cast<SegmentInterface*>(manifest_segment.get());

    proto::plan::GenericValue missing_pk;
    if (GetParam()) {
        missing_pk.set_string_val("__missing__");
    } else {
        missing_pk.set_int64_val(-1);
    }
    auto zero_hit_plan = std::make_unique<query::RetrievePlan>(schema_);
    zero_hit_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    zero_hit_plan->plan_node_->plannodes_ =
        milvus::test::CreateRetrievePlanByExpr(
            std::make_shared<expr::TermFilterExpr>(
                expr::ColumnInfo(
                    fields.at("pk"),
                    GetParam() ? DataType::VARCHAR : DataType::INT64),
                std::vector<proto::plan::GenericValue>{missing_pk}));
    zero_hit_plan->field_ids_ = {fields.at("string1")};

    auto zero_hit_results = manifest_segment->Retrieve(
        nullptr, zero_hit_plan.get(), MAX_TIMESTAMP, 1, false);
    EXPECT_EQ(zero_hit_results->offset_size(), 0);
    EXPECT_FALSE(proxy->IsMaterialized());

    auto plan = std::make_unique<query::RetrievePlan>(schema_);
    plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    plan->plan_node_->plannodes_ = milvus::test::CreateRetrievePlanByExpr(
        std::make_shared<expr::AlwaysTrueExpr>());
    plan->field_ids_ = {fields.at("string1")};

    // Late materialization must use the same real column statistics, not a
    // schema/default string length. This check must precede bulk field reads.
    CSegmentInterface c_segment = manifest_segment.get();
    int32_t segment_index = 0;
    int64_t segment_offset = 0;
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillRetrieveFieldsOrdered(&c_segment,
                                            1,
                                            plan.get(),
                                            &segment_index,
                                            &segment_offset,
                                            1,
                                            eager_avg_size - 1,
                                            &out_schema,
                                            &out_array,
                                            nullptr);
    EXPECT_EQ(status.error_code, InvalidParameter);
    EXPECT_EQ(out_schema.release, nullptr);
    EXPECT_EQ(out_array.release, nullptr);
    if (status.error_code != Success) {
        free(const_cast<char*>(status.error_msg));
    }
    EXPECT_EQ(segment_impl->get_fields_avg_size(plan->field_ids_),
              eager_avg_size);

    segment_interface->set_field_avg_size(
        fields.at("string1"), kNumRows, kNumRows);
    try {
        auto unexpected = manifest_segment->Retrieve(
            nullptr, plan.get(), MAX_TIMESTAMP, 1, false);
        (void)unexpected;
        FAIL() << "expected Retrieve size guard to reject the result";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), RetrieveError);
        EXPECT_NE(std::string(err.what()).find("query results exceed"),
                  std::string::npos);
    }
    EXPECT_GT(string_column->DataByteSize(), 0);
    EXPECT_EQ(segment_interface->get_field_avg_size(fields.at("string1")),
              eager_avg_size);

    auto results = manifest_segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    EXPECT_EQ(manifest_segment->get_max_timestamp(), kCommitTs);
    ASSERT_EQ(results->fields_data_size(), 1);
    const auto& values = results->fields_data(0).scalars().string_data();
    ASSERT_EQ(values.data_size(), kNumRows);
    auto expected_data = DataGen(schema_, kNumRows, 42);
    const auto expected =
        expected_data.get_col<std::string>(fields.at("string1"));
    const auto expected_valid =
        expected_data.get_col_valid(fields.at("string1"));
    const auto& actual_valid =
        GetFieldDataRowValidData(results->fields_data(0));
    ASSERT_EQ(actual_valid.size(), kNumRows);
    for (int64_t i = 0; i < kNumRows; ++i) {
        EXPECT_EQ(actual_valid[i], expected_valid[i]) << "row " << i;
        if (expected_valid[i]) {
            EXPECT_EQ(values.data(i), expected[i]) << "row " << i;
        }
    }
}

TEST_P(TestLazyManifest, UnsortedPkInPreservesQueryLoadPriority) {
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(policies);
    auto schema = std::make_shared<Schema>();
    const auto type = GetParam() ? DataType::VARCHAR : DataType::INT64;
    const auto pk = schema->AddDebugField("pk", type, false);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk);
    constexpr int64_t kRows = 64;
    auto expected = DataGen(schema, kRows, 42);
    std::vector<proto::plan::GenericValue> values(1);
    IdArray ids;
    if (GetParam()) {
        auto value = expected.get_col<std::string>(pk)[0];
        values[0].set_string_val(value);
        ids.mutable_str_id()->add_data(value);
    } else {
        auto value = expected.get_col<int64_t>(pk)[0];
        values[0].set_int64_val(value);
        ids.mutable_int_id()->add_data(value);
    }
    // A fresh index and evicted PK column exercise the real translator load.
    for (bool query : {false, true}) {
        SCOPED_TRACE(query);
        auto path = UniqueManifestTestPath("unsorted_pk_priority");
        StorageV2TempDirGuard dir_guard(GetDefaultArrowFileSystem(), path);
        milvus::test::V3SegmentTestData data(
            schema,
            1,
            kRows,
            1,
            TestLocalPath,
            path,
            fmt::format("{},{}", pk.get(), TimestampFieldID.get()));
        auto segment = CreateV3ManifestSegment(
            data, 3290 + query + 10 * GetParam(), 0, schema);
        auto* impl = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(impl, nullptr);
        auto runtime = impl->TestCloneMutableRuntimeResourceState();
        auto column = runtime->fields.at(pk);
        column->ManualEvictCache();
        bool loaded = false;
        class CheckingPkTranslator
            : public storagev2translator::PkIndexTranslator {
         public:
            CheckingPkTranslator(int64_t id,
                                 std::shared_ptr<ColumnInterface> column,
                                 DataType type,
                                 bool query,
                                 bool& loaded)
                : PkIndexTranslator(id, std::move(column), type, false),
                  query_(query),
                  loaded_(loaded) {
            }
            std::vector<
                std::pair<cachinglayer::cid_t,
                          std::unique_ptr<storagev2translator::PkIndexCell>>>
            get_cells(milvus::OpContext* ctx,
                      const std::vector<cachinglayer::cid_t>& cids) override {
                loaded_ = true;
                if (query_) {
                    EXPECT_NE(ctx, nullptr);
                    if (ctx)
                        EXPECT_EQ(ctx->runtime_load_priority,
                                  LoadSchedulingPriority::High);
                } else {
                    EXPECT_TRUE(ctx == nullptr ||
                                !ctx->runtime_load_priority.has_value());
                }
                return PkIndexTranslator::get_cells(ctx, cids);
            }

         private:
            bool query_;
            bool& loaded_;
        };
        runtime->pk_index_slot =
            cachinglayer::Manager::GetInstance()
                .CreateCacheSlot<storagev2translator::PkIndexCell>(
                    std::make_unique<CheckingPkTranslator>(
                        impl->get_segment_id(), column, type, query, loaded));
        EXPECT_FALSE(runtime->pk_index_slot->IsCached(0));
        impl->TestPublishRuntimeResourceState(std::move(runtime));
        if (query) {
            auto plan = std::make_unique<query::RetrievePlan>(schema);
            plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
            plan->plan_node_->plannodes_ =
                milvus::test::CreateRetrievePlanByExpr(
                    std::make_shared<expr::TermFilterExpr>(
                        expr::ColumnInfo(pk, type), values));
            auto result = segment->Retrieve(nullptr,
                                            plan.get(),
                                            MAX_TIMESTAMP,
                                            DEFAULT_MAX_OUTPUT_SIZE,
                                            false);
            EXPECT_GT(result->offset_size(), 0);
        } else {
            BitsetType bits(kRows, false);
            static_cast<SegmentInternalInterface*>(impl)->search_ids(bits, ids);
            EXPECT_TRUE(bits[0]);
        }
        EXPECT_TRUE(loaded);
    }
}

TEST_P(TestLazyManifest, LazyManifestSystemFieldTaskUsesRegularLoad) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    auto schema = std::make_shared<Schema>();
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    auto pk = schema->AddDebugField(
        "pk", GetParam() ? DataType::VARCHAR : DataType::INT64, false);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk);

    for (bool separate_timestamp : {false, true}) {
        SCOPED_TRACE(separate_timestamp);
        const auto base_path = UniqueManifestTestPath(
            std::string("lazy_manifest_system_fields_") +
            (GetParam() ? "varchar" : "int64") +
            (separate_timestamp ? "_split_ts" : "_shared_ts"));
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        StorageV2TempDirGuard dir_guard(fs, base_path);
        constexpr int64_t kNumRows = 64;
        milvus::test::V3SegmentTestData test_data(
            schema,
            1,
            kNumRows,
            1,
            TestLocalPath,
            base_path,
            separate_timestamp ? fmt::format("{}|{},{}",
                                             RowFieldID.get(),
                                             pk.get(),
                                             TimestampFieldID.get())
                               : "");
        ASSERT_EQ(test_data.NumColumnGroups(), separate_timestamp ? 2 : 1);

        auto manifest_segment = CreateV3ManifestSegment(
            test_data,
            3161 + (GetParam() ? 100 : 0) + (separate_timestamp ? 1000 : 0),
            0,
            schema);
        auto* segment_impl =
            dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
        ASSERT_NE(segment_impl, nullptr);
        auto snapshot = segment_impl->TestGetPublishedStateSnapshot();
        ASSERT_NE(snapshot->runtime, nullptr);
        ASSERT_TRUE(snapshot->system_field_ready);
        ASSERT_NE(snapshot->runtime->pk_index_slot, nullptr);
        ASSERT_NE(snapshot->runtime->timestamp_index_slot, nullptr);
        EXPECT_NE(snapshot->runtime->timestamps, nullptr);
        EXPECT_NE(snapshot->runtime->timestamp_index, nullptr);
        EXPECT_EQ(snapshot->runtime->timestamp_index->get_active_range(31),
                  (std::pair<int64_t, int64_t>{0, kNumRows}));
        EXPECT_FALSE(snapshot->runtime->pk_index_slot->IsCached(0));
        EXPECT_TRUE(snapshot->runtime->timestamp_index_slot->IsCached(0));

        auto row_id_column = snapshot->runtime->fields.at(RowFieldID);
        auto pk_column = snapshot->runtime->fields.at(pk);
        auto timestamp_column = snapshot->runtime->fields.at(TimestampFieldID);
        for (const auto& [field_id, column] :
             std::vector<std::pair<FieldId, std::shared_ptr<ColumnInterface>>>{
                 {RowFieldID, row_id_column},
                 {pk, pk_column},
                 {TimestampFieldID, timestamp_column}}) {
            ASSERT_NE(column, nullptr);
            EXPECT_EQ(column->IsInMultiFieldColumnGroup(),
                      !separate_timestamp || field_id != TimestampFieldID);
            EXPECT_FALSE(IsLazyColumnForTest(column));
            // RowID must retain its group's charge even without Timestamp.
            const auto* proxy =
                dynamic_cast<const ProxyChunkColumn*>(column.get());
            ASSERT_NE(proxy, nullptr);
            const auto& group = proxy->Group();
            const auto& charge = snapshot->runtime->memory_charges.at(&group);
            EXPECT_EQ(charge.fields, group.NumFieldsInGroup());
            EXPECT_EQ(charge.bytes, group.memory_size());
        }

        int64_t offsets[] = {0, kNumRows - 1};
        auto timestamps = manifest_segment->bulk_subscript(
            nullptr, TimestampFieldID, offsets, 2);
        ASSERT_EQ(timestamps->scalars().long_data().data_size(), 2);
        EXPECT_EQ(timestamps->scalars().long_data().data(0), 0);
        EXPECT_EQ(timestamps->scalars().long_data().data(1), kNumRows - 1);

        BitsetType timestamp_mask(kNumRows);
        BitsetTypeView timestamp_mask_view(timestamp_mask);
        static_cast<SegmentInternalInterface*>(manifest_segment.get())
            ->mask_with_timestamps(timestamp_mask_view, 31, 0);
        for (int64_t i = 0; i < kNumRows; ++i) {
            EXPECT_EQ(timestamp_mask[i], i >= kNumRows / 2);
        }

        // PK shares the regular-load Task; delete application must still work.
        PkType missing_pk = GetParam() ? PkType(std::string("__missing__"))
                                       : PkType(int64_t{-1});
        EXPECT_FALSE(segment_impl->Contain(missing_pk));
        EXPECT_TRUE(snapshot->runtime->pk_index_slot->IsCached(0));
        auto pk_values =
            manifest_segment->bulk_subscript(nullptr, pk, offsets, 1);
        IdArray delete_ids;
        if (GetParam()) {
            delete_ids.mutable_str_id()->add_data(
                pk_values->scalars().string_data().data(0));
        } else {
            delete_ids.mutable_int_id()->add_data(
                pk_values->scalars().long_data().data(0));
        }
        Timestamp delete_ts = MAX_TIMESTAMP;
        ASSERT_TRUE(manifest_segment->Delete(1, &delete_ids, &delete_ts).ok());
        auto* segment_internal =
            dynamic_cast<SegmentInternalInterface*>(manifest_segment.get());
        ASSERT_NE(segment_internal, nullptr);
        BitsetType delete_mask(kNumRows);
        BitsetTypeView delete_mask_view(delete_mask);
        segment_internal->mask_with_delete(
            delete_mask_view, kNumRows, MAX_TIMESTAMP);
        EXPECT_EQ(delete_mask.count(), 1);
        EXPECT_TRUE(delete_mask[0]);
        EXPECT_GT(pk_column->DataByteSize(), 0);
        EXPECT_GT(timestamp_column->DataByteSize(), 0);
    }
}

namespace {
class TimestampMaskChunkStorage {
 public:
    std::shared_ptr<TimestampData>
    MakeTimestampData(const std::vector<Timestamp>& values,
                      const std::vector<int64_t>& chunk_sizes) {
        std::vector<cachinglayer::PinWrapper<Chunk*>> pins;
        int64_t offset = 0;
        for (auto chunk_size : chunk_sizes) {
            auto byte_size = static_cast<uint64_t>(chunk_size) *
                             static_cast<uint64_t>(sizeof(Timestamp));
            auto buffer = std::make_unique<char[]>(byte_size);
            std::memcpy(buffer.get(),
                        values.data() + offset,
                        static_cast<size_t>(byte_size));
            auto chunk = std::make_unique<FixedWidthChunk>(
                static_cast<int32_t>(chunk_size),
                /*dim=*/1,
                buffer.get(),
                byte_size,
                /*element_size=*/sizeof(Timestamp),
                /*nullable=*/false,
                /*chunk_mmap_guard=*/nullptr);
            pins.emplace_back(static_cast<Chunk*>(chunk.get()));
            buffers_.push_back(std::move(buffer));
            chunks_.push_back(std::move(chunk));
            offset += chunk_size;
        }
        EXPECT_EQ(offset, static_cast<int64_t>(values.size()));

        auto data = std::make_shared<TimestampData>();
        data->InitFromPinnedChunks(nullptr, std::move(pins));
        return data;
    }

 private:
    // FixedWidthChunk does not own its backing buffer. Keep chunks before
    // buffers in destruction order and keep this storage alive after segment.
    std::vector<std::unique_ptr<char[]>> buffers_;
    std::vector<std::unique_ptr<FixedWidthChunk>> chunks_;
};

SchemaPtr
MakeTimestampMaskTestSchema() {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64, false);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk);
    return schema;
}

std::shared_ptr<TimestampIndex>
MakeTimestampMaskTestIndex(const std::vector<Timestamp>& values,
                           std::vector<int64_t> slice_lengths) {
    auto index = std::make_shared<TimestampIndex>();
    index->set_length_meta(std::move(slice_lengths));
    index->build_with(values.data(), values.size());
    return index;
}
}  // namespace

// Opt-in benchmark of the actual filter. Run the same test on the PR base and
// candidate; do not substitute an index into a different filtering algorithm.
// Timing includes output reset, snapshot capture, temporary bitmaps and OR, but
// excludes loading, index construction, validation and publication.
TEST(ChunkedSegmentSealedStorageV2, DISABLED_TimestampMaskBenchmark) {
    auto schema = MakeTimestampMaskTestSchema();
    for (int64_t rows : {4000, 4097, 16384}) {
        auto fs = GetDefaultArrowFileSystem();
        auto path = UniqueManifestTestPath("timestamp_mask_benchmark");
        StorageV2TempDirGuard dir_guard(fs, path);
        milvus::test::V3SegmentTestData data(
            schema, 1, rows, 1, TestLocalPath, path);
        auto segment = CreateSealedSegment(
            schema, nullptr, 4096000, SegcoreConfig::default_config(), false);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        auto* internal = static_cast<SegmentInternalInterface*>(segment.get());
        proto::segcore::SegmentLoadInfo load_info;
        load_info.set_segmentid(4096000);
        load_info.set_partitionid(1);
        load_info.set_collectionid(1);
        load_info.set_num_of_rows(rows);
        load_info.set_storageversion(STORAGE_V3);
        load_info.set_manifest_path(data.ManifestPathJson());
        sealed->SetLoadInfo(std::move(load_info));
        OpContext op_ctx;
        tracer::TraceContext trace_ctx;
        sealed->Load(trace_ctx, &op_ctx);
        auto runtime = sealed->TestGetPublishedStateSnapshot()->runtime;
        ASSERT_NE(runtime->timestamps, nullptr);
        ASSERT_NE(runtime->timestamp_index, nullptr);
        ASSERT_EQ(runtime->timestamps->size(), rows);
        for (int64_t i = 0; i < rows; ++i) {
            ASSERT_EQ((*runtime->timestamps)[i], i);
        }
        struct Case {
            const char* name;
            Timestamp query;
            Timestamp ttl;
        };
        std::vector<Case> cases{{"history", Timestamp(rows / 2 - 1), 0}};
        if (rows == 4000) {
            cases.insert(cases.end(),
                         {{"latest", MAX_TIMESTAMP, 0},
                          {"ttl", MAX_TIMESTAMP, Timestamp(rows / 2 - 1)},
                          {"history_and_ttl",
                           Timestamp(rows * 3 / 4 - 1),
                           Timestamp(rows / 4 - 1)},
                          {"all_expired", MAX_TIMESTAMP, Timestamp(rows - 1)}});
        }
        BitsetType mask(rows);
        BitsetTypeView view(mask);
        for (const auto& c : cases) {
            SCOPED_TRACE(fmt::format("rows={}, case={}", rows, c.name));
            mask.reset();
            mask[17] = true;
            internal->mask_with_timestamps(view, c.query, c.ttl);
            int64_t expected_count = 0;
            for (int64_t i = 0; i < rows; ++i) {
                bool excluded = Timestamp(i) > c.query ||
                                (c.ttl > 0 && Timestamp(i) <= c.ttl);
                ASSERT_EQ(mask[i], excluded || i == 17) << "row=" << i;
                expected_count += excluded;
            }
            auto measure = [&](int iterations) {
                for (int i = 0; i < 64; ++i) {
                    mask.reset();
                    internal->mask_with_timestamps(view, c.query, c.ttl);
                }
                auto start = std::chrono::steady_clock::now();
                for (int i = 0; i < iterations; ++i) {
                    mask.reset();
                    internal->mask_with_timestamps(view, c.query, c.ttl);
                }
                auto ns = std::chrono::duration<double, std::nano>(
                              std::chrono::steady_clock::now() - start)
                              .count();
                EXPECT_EQ(mask.count(), expected_count);
                return ns / iterations;
            };
            int iterations = static_cast<int>(
                std::clamp(20000000.0 / measure(128), 512.0, 1000000.0));
            std::vector<double> samples;
            for (int round = 0; round < 9; ++round) {
                samples.push_back(measure(iterations));
            }
            auto sorted = samples;
            std::sort(sorted.begin(), sorted.end());
            auto range = runtime->timestamp_index->get_active_range(c.query);
            auto ttl_range =
                c.ttl > 0 ? runtime->timestamp_index->get_active_range(c.ttl)
                          : std::pair<int64_t, int64_t>{0, 0};
            fmt::print(
                "timestamp_benchmark rows={} case={} chunks={} "
                "index_bytes={} query_grey_rows={} ttl_grey_rows={} "
                "iterations={} "
                "median_ns={:.1f} min_ns={:.1f} max_ns={:.1f} samples_ns=",
                rows,
                c.name,
                runtime->timestamps->num_chunks(),
                runtime->timestamp_index->memory_size(),
                range.second - range.first,
                ttl_range.second - ttl_range.first,
                iterations,
                sorted[4],
                sorted.front(),
                sorted.back());
            for (double ns : samples) {
                fmt::print("{:.1f},", ns);
            }
            fmt::print("\n");
        }
    }
}

TEST(ChunkedSegmentSealedStorageV2,
     TimestampMaskBatchScanAcrossChunksAndUnalignedRange) {
    constexpr int64_t kRows = 137;
    constexpr Timestamp kBase = (Timestamp{1} << 63) - 80;
    TimestampMaskChunkStorage chunk_storage;
    std::vector<Timestamp> values(kRows);
    for (int64_t i = 0; i < kRows; ++i) {
        values[i] = kBase + static_cast<Timestamp>(i);
    }
    // Keep slice boundaries ordered, with out-of-order rows across a chunk edge.
    std::swap(values[67], values[68]);

    auto schema = MakeTimestampMaskTestSchema();
    auto segment = CreateSealedSegment(
        schema, nullptr, 4096001, SegcoreConfig::default_config(), false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto* segment_internal =
        static_cast<SegmentInternalInterface*>(segment.get());
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->row_count = kRows;
    runtime->timestamps = chunk_storage.MakeTimestampData(values, {7, 61, 69});
    runtime->timestamp_index = MakeTimestampMaskTestIndex(values, {3, 129, 5});
    ASSERT_EQ(runtime->timestamps->num_chunks(), 3);
    ASSERT_EQ(runtime->timestamp_index->get_active_range(kBase + 67),
              (std::pair<int64_t, int64_t>{3, 132}));
    ASSERT_EQ(runtime->timestamp_index->get_active_range(kBase + 99),
              (std::pair<int64_t, int64_t>{3, 132}));
    sealed->TestPublishRuntimeResourceState(runtime);

    BitsetType mask(kRows);
    BitsetTypeView view(mask);
    for (auto [query, ttl] : std::vector<std::pair<Timestamp, Timestamp>>{
             {kBase + 99, 0},
             {MAX_TIMESTAMP, kBase + 67},
             {kBase + 99, kBase + 67}}) {
        SCOPED_TRACE(fmt::format("query={}, ttl={}", query, ttl));
        mask.reset();
        mask[85] = true;
        segment_internal->mask_with_timestamps(view, query, ttl);
        for (int64_t i = 0; i < kRows; ++i) {
            EXPECT_EQ(
                mask[i],
                i == 85 || values[i] > query || (ttl != 0 && values[i] <= ttl))
                << "row=" << i;
        }
    }
    EXPECT_FALSE(mask[67]);
    EXPECT_TRUE(mask[68]);  // TTL is inclusive, even across the chunk boundary.
    EXPECT_FALSE(mask[99]);  // MVCC is strict: timestamp > query timestamp.
    EXPECT_TRUE(mask[100]);
}

TEST(ChunkedSegmentSealedStorageV2,
     TimestampMaskBatchScanConstantAndEmptyData) {
    constexpr int64_t kRows = 70;
    constexpr Timestamp kValue = 42;
    auto schema = MakeTimestampMaskTestSchema();
    auto segment = CreateSealedSegment(
        schema, nullptr, 4096002, SegcoreConfig::default_config(), false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto* segment_internal =
        static_cast<SegmentInternalInterface*>(segment.get());
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->row_count = kRows;
    runtime->timestamps = std::make_shared<TimestampData>();
    runtime->timestamps->InitConstant(kRows, kValue);
    auto index_values = std::vector<Timestamp>(kRows, kValue);
    runtime->timestamp_index =
        MakeTimestampMaskTestIndex(index_values, {kRows});
    sealed->TestPublishRuntimeResourceState(runtime);

    BitsetType mask(kRows);
    BitsetTypeView view(mask);

    segment_internal->mask_with_timestamps(view, kValue, 0);
    EXPECT_EQ(mask.count(), 0);

    mask.reset();
    segment_internal->mask_with_timestamps(view, kValue - 1, 0);
    EXPECT_EQ(mask.count(), kRows);

    mask.reset();
    segment_internal->mask_with_timestamps(view, MAX_TIMESTAMP, kValue);
    EXPECT_EQ(mask.count(), kRows);

    mask.reset();
    mask[13] = true;
    segment_internal->mask_with_timestamps(view, MAX_TIMESTAMP, kValue - 1);
    EXPECT_EQ(mask.count(), 1);
    EXPECT_TRUE(mask[13]);

    runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->row_count = 0;
    runtime->timestamps = std::make_shared<TimestampData>();
    runtime->timestamps->InitFromOwnedData({});
    runtime->timestamp_index = std::make_shared<TimestampIndex>();
    sealed->TestPublishRuntimeResourceState(runtime);
    BitsetType empty_mask;
    BitsetTypeView empty_view(empty_mask);
    segment_internal->mask_with_timestamps(empty_view, MAX_TIMESTAMP, kValue);
    EXPECT_EQ(empty_mask.count(), 0);

    // A nonempty published segment must have timestamp data with its index.
    runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->row_count = kRows;
    runtime->timestamps.reset();
    sealed->TestPublishRuntimeResourceState(runtime);
    EXPECT_THROW(segment_internal->mask_with_timestamps(view, MAX_TIMESTAMP, 0),
                 SegcoreError);
}

TEST(ChunkedSegmentSealedStorageV2, TimestampMaskBatchScanUsesCommitTimestamp) {
    constexpr int64_t kRows = 70;
    constexpr Timestamp kCommit = 1000;
    auto schema = MakeTimestampMaskTestSchema();
    auto segment = CreateSealedSegment(
        schema, nullptr, 4096003, SegcoreConfig::default_config(), false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto* segment_internal =
        static_cast<SegmentInternalInterface*>(segment.get());
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->row_count = kRows;
    runtime->timestamps = std::make_shared<TimestampData>();
    runtime->timestamps->InitFromOwnedData(
        std::vector<Timestamp>(kRows, kCommit + 100));
    auto index_values = std::vector<Timestamp>(kRows, kCommit + 100);
    runtime->timestamp_index =
        MakeTimestampMaskTestIndex(index_values, {kRows});
    ASSERT_EQ(runtime->timestamp_index->get_active_range(kCommit),
              (std::pair<int64_t, int64_t>{0, 0}));
    sealed->TestPublishRuntimeResourceState(runtime);
    // The override applies to all rows even when the existing index was built
    // from different timestamps and would not select a grey zone.
    sealed->SetCommitTimestamp(kCommit);

    BitsetType mask(kRows);
    BitsetTypeView view(mask);
    mask[7] = true;
    segment_internal->mask_with_timestamps(view, kCommit, 0);
    EXPECT_EQ(mask.count(), 1);
    EXPECT_TRUE(mask[7]);

    mask.reset();
    segment_internal->mask_with_timestamps(view, MAX_TIMESTAMP, kCommit);
    EXPECT_EQ(mask.count(), kRows);

    mask.reset();
    segment_internal->mask_with_timestamps(view, kCommit - 1, 0);
    EXPECT_EQ(mask.count(), kRows);
}

TEST_P(TestLazyManifest, LazyManifestPkTasksUseRegularLoad) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    warmup_policies.scalarIndexCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField(
        "pk", GetParam() ? DataType::VARCHAR : DataType::INT64, false);
    auto value = schema->AddDebugField("value", DataType::INT64, false);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk);
    constexpr int64_t kNumRows = 64;

    for (bool share_pk_task : {false, true}) {
        SCOPED_TRACE(share_pk_task);
        const auto base_path =
            UniqueManifestTestPath(std::string("lazy_manifest_pk_regular_") +
                                   (GetParam() ? "varchar" : "int64") +
                                   (share_pk_task ? "_shared" : "_single"));
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        StorageV2TempDirGuard dir_guard_a(fs, base_path + "_a");
        StorageV2TempDirGuard dir_guard_b(fs, base_path + "_b");
        auto pattern =
            share_pk_task
                ? fmt::format(
                      "{}|{},{}", pk.get(), value.get(), TimestampFieldID.get())
                : fmt::format("{},{},{}",
                              pk.get(),
                              value.get(),
                              TimestampFieldID.get());
        milvus::test::V3SegmentTestData test_data_a(
            schema, 1, kNumRows, 1, TestLocalPath, base_path + "_a", pattern);
        milvus::test::V3SegmentTestData test_data_b(
            schema, 1, kNumRows, 1, TestLocalPath, base_path + "_b", pattern);
        ASSERT_EQ(test_data_a.NumColumnGroups(), share_pk_task ? 2 : 3);
        const auto segment_id =
            3180 + (GetParam() ? 100 : 0) + (share_pk_task ? 1000 : 0);
        auto segment =
            CreateV3ManifestSegment(test_data_a, segment_id, 0, schema);
        auto* impl = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(impl, nullptr);
        auto old_pk_column =
            impl->TestGetPublishedStateSnapshot()->runtime->fields.at(pk);

        for (bool reopen : {false, true}) {
            SCOPED_TRACE(reopen);
            if (reopen) {
                milvus::OpContext ctx;
                impl->Reopen(&ctx,
                             MakeV3ManifestLoadInfo(test_data_b, segment_id));
            }
            auto snapshot = impl->TestGetPublishedStateSnapshot();
            auto pk_column = snapshot->runtime->fields.at(pk);
            auto value_column = snapshot->runtime->fields.at(value);
            EXPECT_FALSE(IsLazyColumnForTest(pk_column));
            EXPECT_EQ(IsLazyColumnForTest(value_column), !share_pk_task);
            EXPECT_EQ(pk_column->IsInMultiFieldColumnGroup(), share_pk_task);
            ASSERT_NE(snapshot->runtime->pk_index_slot, nullptr);
            // Excluding PK from Lazy Manifest does not force its index to build.
            EXPECT_FALSE(snapshot->runtime->pk_index_slot->IsCached(0));
            if (reopen) {
                EXPECT_NE(pk_column, old_pk_column);
            }
        }

        int64_t offset = 0;
        auto pk_values = segment->bulk_subscript(nullptr, pk, &offset, 1);
        IdArray delete_ids;
        if (GetParam()) {
            delete_ids.mutable_str_id()->add_data(
                pk_values->scalars().string_data().data(0));
        } else {
            delete_ids.mutable_int_id()->add_data(
                pk_values->scalars().long_data().data(0));
        }
        Timestamp delete_ts = MAX_TIMESTAMP;
        ASSERT_TRUE(segment->Delete(1, &delete_ids, &delete_ts).ok());
        auto* internal = dynamic_cast<SegmentInternalInterface*>(segment.get());
        ASSERT_NE(internal, nullptr);
        BitsetType delete_mask(kNumRows);
        BitsetTypeView delete_mask_view(delete_mask);
        internal->mask_with_delete(delete_mask_view, kNumRows, MAX_TIMESTAMP);
        EXPECT_EQ(delete_mask.count(), 1);
        EXPECT_TRUE(delete_mask[0]);
    }
}

TEST_P(TestLazyManifest, LazyManifestReopenInvalidatesExpressionCache) {
    LazyColumnGroupGuard lazy_group_guard(true);
    const auto base_a = UniqueManifestTestPath("expr_cache_manifest_a");
    const auto base_b = UniqueManifestTestPath("expr_cache_manifest_b");
    auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_a(fs, base_a);
    StorageV2TempDirGuard dir_b(fs, base_b);
    milvus::test::V3SegmentTestData data_a(
        schema_,
        1,
        64,
        128,
        TestLocalPath,
        base_a,
        LazyManifestTestGroupPattern(schema_));
    milvus::test::V3SegmentTestData data_b(
        schema_,
        2,
        32,
        128,
        TestLocalPath,
        base_b,
        LazyManifestTestGroupPattern(schema_));
    auto& cache = exec::ExprResCacheManager::Instance();
    const auto cache_path = UniqueManifestTestPath("expr_cache_files");
    auto cleanup = folly::makeGuard([&] {
        cache.Clear();
        exec::ExprResCacheManager::SetEnabled(false);
        EXPECT_TRUE(cache.SetConfig(exec::CacheConfig{}));
        boost::filesystem::remove_all(cache_path);
    });
    for (auto mode : {exec::CacheMode::Memory, exec::CacheMode::Disk}) {
        exec::CacheConfig config;
        config.mode = mode;
        config.disk_base_path = cache_path;
        config.disk_max_file_size = 1 << 20;
        config.admission_threshold = 1;
        config.mem_min_eval_duration_us = config.disk_min_eval_duration_us = 0;
        ASSERT_TRUE(cache.SetConfig(config));
        exec::ExprResCacheManager::SetEnabled(true);
        auto segment = CreateV3ManifestSegment(data_a, 73999);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        proto::plan::GenericValue value;
        value.set_int64_val(31);
        auto predicate = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(fields.at("int64"), DataType::INT64),
            proto::plan::OpType::GreaterThan,
            value);
        auto filter = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, predicate);
        auto evaluate = [&] {
            auto lease = sealed->AcquireReadLease(folly::CancellationToken());
            auto context = std::make_shared<exec::QueryContext>(
                "manifest-cache", sealed, 64, MAX_TIMESTAMP);
            context->set_read_snapshot(sealed->CaptureReadSnapshot());
            context->set_enable_expr_cache(true);
            context->set_enable_sub_expr_cache_write(false);
            auto fragment = plan::PlanFragment(filter);
            auto result =
                query::ExecPlanNodeVisitor::ExecuteTask(fragment, context);
            auto column =
                std::dynamic_pointer_cast<ColumnVector>(result->childrens()[0]);
            return TargetBitmapView(column->GetRawData(), column->size())
                .count();
        };
        // DataGen marks only even rows valid. Of values 0..63, only the
        // 16 even values above 31 match, leaving 48 excluded rows.
        ASSERT_EQ(evaluate(), 48);
        ASSERT_EQ(cache.GetEntryCount(), 1);
        ASSERT_EQ(evaluate(), 48);
        auto generation =
            sealed->CaptureReadSnapshot()->GetExprCacheGeneration();
        OpContext context;
        folly::CancellationSource source;
        source.requestCancellation();
        context.cancellation_token = source.getToken();
        EXPECT_ANY_THROW(
            sealed->Reopen(&context, MakeV3ManifestLoadInfo(data_b, 73999)));
        EXPECT_EQ(sealed->CaptureReadSnapshot()->GetExprCacheGeneration(),
                  generation);
        EXPECT_EQ(cache.GetEntryCount(), 1);
        EXPECT_EQ(evaluate(), 48);
        OpContext active_context;
        sealed->Reopen(&active_context, MakeV3ManifestLoadInfo(data_b, 73999));
        EXPECT_NE(sealed->CaptureReadSnapshot()->GetExprCacheGeneration(),
                  generation);
        EXPECT_EQ(cache.GetEntryCount(), 0);
        EXPECT_EQ(evaluate(), 64);
        EXPECT_EQ(cache.GetEntryCount(), 1);
        EXPECT_EQ(evaluate(), 64);
    }
}

TEST_P(TestLazyManifest, LazyManifestReopenRebindsGeneration) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto suffix = GetParam() ? "varchar" : "int64";
    const auto base_path_a =
        UniqueManifestTestPath(std::string("lazy_manifest_reopen_a_") + suffix);
    const auto base_path_b =
        UniqueManifestTestPath(std::string("lazy_manifest_reopen_b_") + suffix);
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard_a(fs, base_path_a);
    StorageV2TempDirGuard dir_guard_b(fs, base_path_b);
    milvus::test::V3SegmentTestData test_data_a(
        schema_,
        1,
        64,
        128,
        TestLocalPath,
        base_path_a,
        LazyManifestTestGroupPattern(schema_));
    milvus::test::V3SegmentTestData test_data_b(
        schema_,
        2,
        32,
        128,
        TestLocalPath,
        base_path_b,
        LazyManifestTestGroupPattern(schema_));

    auto manifest_segment =
        CreateV3ManifestSegment(test_data_a, 3164 + (GetParam() ? 100 : 0));
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);
    auto old_snapshot = segment_impl->TestGetPublishedStateSnapshot();
    auto old_column = old_snapshot->runtime->fields.at(fields.at("int64"));
    ASSERT_NE(old_column, nullptr);
    ASSERT_NE(old_snapshot->runtime->pk_index_slot, nullptr);
    ASSERT_NE(old_snapshot->runtime->timestamp_index_slot, nullptr);

    const auto replacement =
        MakeV3ManifestLoadInfo(test_data_b, 3164 + (GetParam() ? 100 : 0));
    milvus::OpContext op_ctx;
    auto truncated = replacement;
    truncated.set_num_of_rows(63);
    try {
        segment_impl->Reopen(&op_ctx, truncated);
        FAIL() << "expected a changed manifest row count to fail";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
        EXPECT_NE(std::string(error.what()).find("cannot change row count"),
                  std::string::npos);
    }
    EXPECT_EQ(segment_impl->TestGetPublishedStateSnapshot(), old_snapshot);

    const auto string_field = fields.at("string1");
    static_cast<SegmentInterface*>(manifest_segment.get())
        ->set_field_avg_size(string_field, 64, 64 * 123);
    ASSERT_GT(segment_impl->TestGetPublishedStateSnapshot()
                  ->runtime->variable_fields_avg_size.count(string_field),
              0);
    auto mmap_proto = schema_->ToProto();
    for (auto& field : *mmap_proto.mutable_fields()) {
        if (field.fieldid() == TimestampFieldID.get()) {
            field.set_name("Timestamp");
        }
        if (field.fieldid() == string_field.get()) {
            auto* mmap = field.add_type_params();
            mmap->set_key(MMAP_ENABLED_KEY);
            mmap->set_value("true");
        }
    }
    auto mmap_schema = Schema::ParseFrom(mmap_proto);
    segment_impl->Reopen(&op_ctx, replacement, mmap_schema);
    auto new_snapshot = segment_impl->TestGetPublishedStateSnapshot();
    ASSERT_NE(new_snapshot, old_snapshot);
    auto new_column = new_snapshot->runtime->fields.at(fields.at("int64"));
    ASSERT_NE(new_column, nullptr);
    EXPECT_NE(new_column, old_column);
    EXPECT_EQ(new_snapshot->runtime->mmap_field_ids.count(string_field), 1);
    EXPECT_EQ(
        new_snapshot->runtime->variable_fields_avg_size.count(string_field), 0);
    auto mmap_column = std::dynamic_pointer_cast<ProxyChunkColumn>(
        new_snapshot->runtime->fields.at(string_field));
    ASSERT_NE(mmap_column, nullptr);
    ASSERT_TRUE(mmap_column->IsLazy());
    ASSERT_FALSE(mmap_column->IsMaterialized());
    auto* segment_interface =
        static_cast<SegmentInterface*>(manifest_segment.get());
    EXPECT_EQ(segment_interface->get_field_avg_size(string_field), 0);
    EXPECT_FALSE(mmap_column->IsMaterialized());
    ASSERT_NE(new_snapshot->runtime->pk_index_slot, nullptr);
    ASSERT_NE(new_snapshot->runtime->timestamp_index_slot, nullptr);
    EXPECT_NE(new_snapshot->runtime->pk_index_slot,
              old_snapshot->runtime->pk_index_slot);
    EXPECT_NE(new_snapshot->runtime->timestamp_index_slot,
              old_snapshot->runtime->timestamp_index_slot);

    auto read_value = [](const std::shared_ptr<ColumnInterface>& column,
                         int64_t offset) {
        auto take =
            column->Take(nullptr,
                         ColumnInterface::TakeOptions{
                             ColumnInterface::OffsetView::From(&offset, 1),
                             ColumnInterface::TargetType::Int64});
        return *take->Get<int64_t>(0).value;
    };
    EXPECT_EQ(read_value(old_column, 40), 40);

    EXPECT_EQ(read_value(new_column, 40), 8);
    EXPECT_TRUE(mmap_column->IsMaterialized());
    EXPECT_EQ(segment_interface->get_field_avg_size(string_field), 0);
    segment_impl->DropFieldData(fields.at("string1"));
    auto dropped_column_snapshot =
        segment_impl->TestGetPublishedStateSnapshot();
    EXPECT_EQ(
        dropped_column_snapshot->runtime->fields.count(fields.at("string1")),
        0);

    EXPECT_EQ(read_value(new_column, 40), 8);
    EXPECT_EQ(read_value(old_column, 40), 40);
    EXPECT_EQ(old_snapshot->runtime->fields.at(fields.at("int64")), old_column);
}

TEST_P(TestLazyManifest, LazyManifestSchemaOnlyDropKeepsSurvivorTask) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    auto old_schema = std::make_shared<Schema>(*schema_);
    old_schema->set_schema_version(1);

    const auto suffix = GetParam() ? "varchar" : "int64";
    const auto base_path = UniqueManifestTestPath(
        std::string("lazy_manifest_schema_drop_") + suffix);
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);

    constexpr int64_t kNumRows = 64;
    constexpr int64_t kOffset = 40;
    const auto segment_id = 3167 + (GetParam() ? 100 : 0);
    milvus::test::V3SegmentTestData test_data(
        old_schema,
        1,
        kNumRows,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(old_schema));

    auto manifest_segment =
        CreateV3ManifestSegment(test_data, segment_id, 0, old_schema);
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);

    const auto survivor_field = fields.at("int64");
    const auto dropped_field = fields.at("string1");
    const auto peer_field = fields.at("string2");

    auto old_snapshot = segment_impl->TestGetPublishedStateSnapshot();
    ASSERT_NE(old_snapshot, nullptr);
    ASSERT_NE(old_snapshot->runtime, nullptr);
    auto old_survivor = old_snapshot->runtime->fields.at(survivor_field);
    auto old_dropped = old_snapshot->runtime->GetChunkColumn(dropped_field);
    auto old_peer = old_snapshot->runtime->fields.at(peer_field);
    ASSERT_NE(old_survivor, nullptr);
    ASSERT_NE(old_dropped, nullptr);
    ASSERT_NE(old_peer, nullptr);
    EXPECT_TRUE(old_survivor->IsInMultiFieldColumnGroup());

    auto schema_proto = old_schema->ToProto();
    bool removed = false;
    for (int i = 0; i < schema_proto.fields_size(); ++i) {
        if (schema_proto.fields(i).fieldid() == dropped_field.get()) {
            schema_proto.mutable_fields()->DeleteSubrange(i, 1);
            removed = true;
            break;
        }
    }
    ASSERT_TRUE(removed);
    for (auto& field : *schema_proto.mutable_fields()) {
        if (field.fieldid() == TimestampFieldID.get()) {
            // GenChunkedSegmentTestSchema uses the debug-only name "ts";
            // Schema::ParseFrom validates production system-field names.
            field.set_name("Timestamp");
        }
    }
    auto new_schema = Schema::ParseFrom(schema_proto);
    new_schema->set_schema_version(2);

    segment_impl->Reopen(new_schema);

    auto new_snapshot = segment_impl->TestGetPublishedStateSnapshot();
    ASSERT_NE(new_snapshot, old_snapshot);
    ASSERT_NE(new_snapshot->runtime, nullptr);
    EXPECT_TRUE(old_snapshot->fields->has_field(dropped_field));
    EXPECT_FALSE(new_snapshot->fields->has_field(dropped_field));
    EXPECT_EQ(new_snapshot->runtime->fields.count(dropped_field), 0);

    auto new_survivor = new_snapshot->runtime->fields.at(survivor_field);
    auto new_peer = new_snapshot->runtime->fields.at(peer_field);
    ASSERT_NE(new_survivor, nullptr);
    ASSERT_NE(new_peer, nullptr);
    EXPECT_EQ(new_survivor, old_survivor);
    EXPECT_EQ(new_peer, old_peer);
    EXPECT_TRUE(new_survivor->IsInMultiFieldColumnGroup());

    // A schema-only drop removes the dropped facade from the new runtime but
    // keeps the unchanged physical Task for surviving fields.
    auto read_int64 = [](const std::shared_ptr<ColumnInterface>& column,
                         int64_t offset) {
        auto take =
            column->Take(nullptr,
                         ColumnInterface::TakeOptions{
                             ColumnInterface::OffsetView::From(&offset, 1),
                             ColumnInterface::TargetType::Int64});
        return *take->Get<int64_t>(0).value;
    };

    EXPECT_EQ(read_int64(new_survivor, kOffset), kOffset);
    auto old_dropped_data = old_dropped->DataOfChunk(nullptr, 0);
    EXPECT_NE(old_dropped_data.get(), nullptr);

    auto current_dropped_snapshot =
        segment_impl->TestGetPublishedStateSnapshot();
    EXPECT_EQ(current_dropped_snapshot->runtime->fields.count(dropped_field),
              0);
}

TEST_P(TestLazyManifest, LazyManifestDisabledKeepsEagerColumnGroup) {
    LazyColumnGroupGuard lazy_group_guard(false);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto base_path =
        UniqueManifestTestPath(std::string("lazy_manifest_disabled_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    milvus::test::V3SegmentTestData test_data(
        schema_,
        1,
        32,
        128,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema_));
    auto manifest_segment =
        CreateV3ManifestSegment(test_data, 3170 + (GetParam() ? 100 : 0));
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(manifest_segment.get());
    ASSERT_NE(segment_impl, nullptr);

    auto int64_column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("int64"));
    auto pk_column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("pk"));
    ASSERT_NE(int64_column, nullptr);
    ASSERT_NE(pk_column, nullptr);
    EXPECT_TRUE(int64_column->IsInMultiFieldColumnGroup());
    // The test layout keeps PK in its own physical group.
    EXPECT_FALSE(pk_column->IsInMultiFieldColumnGroup());
    EXPECT_FALSE(IsLazyColumnForTest(int64_column));
    EXPECT_FALSE(IsLazyColumnForTest(pk_column));

    auto& config = SegcoreConfig::default_config();
    config.set_lazy_column_group_enabled(true);
    auto lazy_segment =
        CreateV3ManifestSegment(test_data, 3180 + (GetParam() ? 100 : 0));
    auto* lazy_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(lazy_segment.get());
    ASSERT_NE(lazy_impl, nullptr);
    auto lazy_column = std::dynamic_pointer_cast<ProxyChunkColumn>(
        lazy_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("int64")));
    ASSERT_NE(lazy_column, nullptr);
    EXPECT_TRUE(lazy_column->IsLazy());
    EXPECT_FALSE(lazy_column->IsMaterialized());
    EXPECT_FALSE(IsLazyColumnForTest(int64_column));

    config.set_lazy_column_group_enabled(false);
    auto next_segment =
        CreateV3ManifestSegment(test_data, 3181 + (GetParam() ? 100 : 0));
    auto* next_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(next_segment.get());
    ASSERT_NE(next_impl, nullptr);
    EXPECT_FALSE(IsLazyColumnForTest(
        next_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("int64"))));
    EXPECT_FALSE(lazy_column->IsMaterialized());
    EXPECT_TRUE(lazy_column->IsLazy());
}

class MilvusTableManifestLoadTest : public testing::Test {
 protected:
    static constexpr int64_t kSegmentId = 3193;
    const FieldId number_{100};
    const FieldId extra_{101};

    SchemaPtr
    TargetSchema() {
        auto schema = std::make_shared<Schema>();
        schema->AddField(FieldMeta(FieldName("number"),
                                   number_,
                                   DataType::INT64,
                                   false,
                                   std::nullopt,
                                   "number"));
        schema->AddField(FieldMeta(FieldName("extra"),
                                   extra_,
                                   DataType::VARCHAR,
                                   64,
                                   true,
                                   std::nullopt,
                                   "extra"));
        const FieldId pk(102);
        schema->AddField(FieldName(VIRTUAL_PK_FIELD_NAME),
                         pk,
                         DataType::INT64,
                         false,
                         std::nullopt);
        schema->AddField(FieldName("RowID"),
                         RowFieldID,
                         DataType::INT64,
                         false,
                         std::nullopt);
        schema->AddField(FieldName("Timestamp"),
                         TimestampFieldID,
                         DataType::INT64,
                         false,
                         std::nullopt);
        schema->set_primary_field_id(pk);
        schema->set_external_source("s3://test-bucket/snapshot");
        schema->set_external_spec(R"({"format":"milvus-table"})");
        return schema;
    }

    proto::segcore::SegmentLoadInfo
    WriteManifest(const std::string& path, bool include_extra) {
        auto source_schema = std::make_shared<Schema>();
        source_schema->AddField(
            FieldName("number"), number_, DataType::INT64, false, std::nullopt);
        arrow::Int64Builder number;
        EXPECT_TRUE(number.Append(42).ok());
        std::vector<std::shared_ptr<arrow::Array>> columns{
            number.Finish().ValueOrDie()};
        if (include_extra) {
            source_schema->AddField(FieldMeta(FieldName("extra"),
                                              FieldId(110),
                                              DataType::VARCHAR,
                                              64,
                                              true,
                                              std::nullopt));
            arrow::StringBuilder extra;
            EXPECT_TRUE(extra.Append("refreshed").ok());
            columns.push_back(extra.Finish().ValueOrDie());
        }

        const auto source_path = path + "/source";
        const auto target_path = path + "/target";
        auto batch = arrow::RecordBatch::Make(
            source_schema->ConvertToLoonArrowSchema(), 1, std::move(columns));
        const auto source_version = milvus::test::WriteRecordBatchesToV3(
            source_schema,
            source_path,
            {batch},
            include_extra ? "100|110" : "100");
        auto properties =
            storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
        auto source =
            GetLoonManifest(nlohmann::json({{"base_path", source_path},
                                            {"ver", source_version}})
                                .dump(),
                            properties);
        auto groups = source->columnGroups();
        for (auto& group : groups) {
            group = std::make_shared<milvus_storage::api::ColumnGroup>(*group);
            for (auto& file : group->files) {
                file.properties[kMilvusTableFieldIdMappingProperty] =
                    include_extra ? R"({"100":"100","101":"110"})"
                                  : R"({"100":"100"})";
            }
        }
        auto transaction = milvus_storage::api::transaction::Transaction::Open(
                               GetDefaultArrowFileSystem(), target_path)
                               .ValueOrDie();
        transaction->AppendFiles(groups);
        auto version = transaction->Commit().ValueOrDie();

        proto::segcore::SegmentLoadInfo info;
        info.set_segmentid(kSegmentId);
        info.set_collectionid(1);
        info.set_partitionid(1);
        info.set_num_of_rows(1);
        info.set_storageversion(STORAGE_V3);
        info.set_manifest_path(
            nlohmann::json({{"base_path", target_path}, {"ver", version}})
                .dump());
        return info;
    }
};

TEST_F(MilvusTableManifestLoadTest, LoadSkipsStatsForAnUnboundField) {
    const auto path = UniqueManifestTestPath("milvus_table_load");
    StorageV2TempDirGuard dir_guard(GetDefaultArrowFileSystem(), path);
    ChunkedSegmentSealedImpl segment(
        TargetSchema(), nullptr, SegcoreConfig::default_config(), kSegmentId);
    auto info = WriteManifest(path, false);
    auto& stale_stats = (*info.mutable_textstatslogs())[extra_.get()];
    stale_stats.set_fieldid(extra_.get());
    stale_stats.add_files("stale-text-index");
    segment.SetLoadInfo(std::move(info));

    milvus::tracer::TraceContext trace_ctx;
    ASSERT_NO_THROW(segment.Load(trace_ctx, nullptr));
    auto state = segment.TestGetPublishedStateSnapshot();
    EXPECT_FALSE(state->fields->has_field(extra_));
    EXPECT_FALSE(state->load_info->HasFieldInSchema(extra_));
    int64_t offset = 0;
    auto values = segment.bulk_subscript(nullptr, number_, &offset, 1);
    ASSERT_EQ(values->scalars().long_data().data_size(), 1);
    EXPECT_EQ(values->scalars().long_data().data(0), 42);
}

TEST_F(MilvusTableManifestLoadTest, ReopenLoadsNewlyBoundField) {
    const auto path = UniqueManifestTestPath("milvus_table_reopen");
    StorageV2TempDirGuard dir_guard(GetDefaultArrowFileSystem(), path);
    ChunkedSegmentSealedImpl segment(
        TargetSchema(), nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(WriteManifest(path + "/old", false));
    milvus::tracer::TraceContext trace_ctx;
    segment.Load(trace_ctx, nullptr);
    auto before = segment.TestGetPublishedStateSnapshot();
    ASSERT_FALSE(before->fields->has_field(extra_));

    milvus::OpContext op_ctx;
    segment.Reopen(&op_ctx, WriteManifest(path + "/new", true));

    auto after = segment.TestGetPublishedStateSnapshot();
    EXPECT_TRUE(after->fields->has_field(extra_));
    EXPECT_FALSE(before->fields->has_field(extra_));
    ASSERT_TRUE(after->load_info->HasFieldInSchema(extra_));
    int64_t offset = 0;
    auto values = segment.bulk_subscript(nullptr, extra_, &offset, 1);
    ASSERT_EQ(values->scalars().string_data().data_size(), 1);
    EXPECT_EQ(values->scalars().string_data().data(0), "refreshed");
}

TEST(LazyManifest, ExternalMappedColumnsStayColdUntilRead) {
    for (bool async_enabled : {false, true}) {
        SCOPED_TRACE(async_enabled);
        const auto previous_async = milvus::storage::LoadAsyncReadEnabled();
        auto restore_async = folly::makeGuard([previous_async] {
            milvus::storage::SetLoadAsyncReadEnabled(previous_async);
        });
        milvus::storage::SetLoadAsyncReadEnabled(async_enabled);
        LazyColumnGroupGuard lazy_group_guard(true);
        auto policies =
            cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
        policies.scalarFieldCacheWarmupPolicy =
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        CacheWarmupPolicyGuard warmup_guard(policies);

        const FieldId number(100), text(101), pk(102);
        auto source_schema = std::make_shared<Schema>();
        source_schema->AddField(FieldMeta(FieldName("number"),
                                          number,
                                          DataType::INT64,
                                          true,
                                          std::nullopt,
                                          "source_number"));
        source_schema->AddField(FieldMeta(FieldName("text"),
                                          text,
                                          DataType::VARCHAR,
                                          65535,
                                          true,
                                          std::nullopt,
                                          "source_text"));
        source_schema->set_external_source("s3://test-bucket/data");
        source_schema->set_external_spec(R"({"format":"parquet"})");
        const auto path = UniqueManifestTestPath("lazy_manifest_external");
        auto fs = GetDefaultArrowFileSystem();
        StorageV2TempDirGuard dir_guard(fs, path);
        constexpr int64_t rows = 8;
        milvus::test::V3SegmentTestData data(source_schema,
                                             1,
                                             rows,
                                             1,
                                             TestLocalPath,
                                             path,
                                             "source_number|source_text");
        ASSERT_EQ(data.NumColumnGroups(), 1);

        auto schema = std::make_shared<Schema>(*source_schema);
        schema->AddField(FieldMeta(
            FieldName("virtual_pk"), pk, DataType::INT64, false, std::nullopt));
        schema->AddField(FieldName("RowID"),
                         RowFieldID,
                         DataType::INT64,
                         false,
                         std::nullopt);
        schema->AddField(FieldName("Timestamp"),
                         TimestampFieldID,
                         DataType::INT64,
                         false,
                         std::nullopt);
        schema->set_primary_field_id(pk);

        // A cold external load must not need even the Parquet footer.
        const auto parquet_path =
            data.GetColumnGroups()->at(0)->files.front().path;
        const auto hidden_path = parquet_path + ".hidden";
        ASSERT_TRUE(fs->Move(parquet_path, hidden_path).ok());
        auto restore_file = folly::makeGuard(
            [&] { static_cast<void>(fs->Move(hidden_path, parquet_path)); });
        constexpr int64_t segment_id = 3190;
        auto segment = CreateSealedSegment(schema, nullptr, segment_id);
        proto::segcore::SegmentLoadInfo info;
        info.set_segmentid(segment_id);
        info.set_collectionid(1);
        info.set_partitionid(1);
        info.set_num_of_rows(rows);
        info.set_storageversion(STORAGE_V3);
        info.set_manifest_path(data.ManifestPathJson());
        auto* sample = info.add_binlog_paths();
        sample->set_fieldid(number.get());
        sample->add_binlogs()->set_memory_size(4096);
        segment->SetLoadInfo(info);
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        auto plan = sealed->PrepareLoadPlan(nullptr);
        {
            policies.scalarFieldCacheWarmupPolicy =
                CacheWarmupPolicy::CacheWarmupPolicy_Sync;
            CacheWarmupPolicyGuard enabled(policies);
            auto eager = sealed->PrepareLoadPlan(nullptr);
            const auto hot = EstimateLoadDiffResources(
                eager->load_info, eager->diff, eager->fields);
            EXPECT_GE(hot.profile.added_usage.memory_bytes +
                          hot.profile.added_usage.disk_bytes,
                      hot.non_evictable.memory_bytes + 4096);
            // A cold plan still owns proxy and schema metadata, but changing
            // the live policy must not make it reserve the sampled payload.
            const auto cold = EstimateLoadDiffResources(
                plan->load_info, plan->diff, plan->fields);
            EXPECT_GT(cold.non_evictable.memory_bytes, 0);
            EXPECT_EQ(cold.profile.added_usage.memory_bytes,
                      cold.non_evictable.memory_bytes);
            EXPECT_EQ(cold.profile.added_usage.disk_bytes, 0);
        }
        milvus::tracer::TraceContext trace_ctx;
        ASSERT_NO_THROW(segment->Load(trace_ctx, nullptr));
        auto state = sealed->TestGetPublishedStateSnapshot();
        auto number_column = std::dynamic_pointer_cast<ProxyChunkColumn>(
            state->runtime->fields.at(number));
        auto text_column = std::dynamic_pointer_cast<ProxyChunkColumn>(
            state->runtime->fields.at(text));
        ASSERT_NE(number_column, nullptr);
        ASSERT_NE(text_column, nullptr);
        ASSERT_TRUE(number_column->IsLazy());
        ASSERT_TRUE(text_column->IsLazy());
        EXPECT_FALSE(number_column->IsMaterialized());
        EXPECT_FALSE(text_column->IsMaterialized());
        EXPECT_NE(state->runtime->virtual_pk2offset, nullptr);
        EXPECT_EQ(state->runtime->pk_index_slot, nullptr);
        EXPECT_EQ(state->runtime->timestamp_index_slot, nullptr);

        int64_t offsets[] = {6, 0, 2, 6};
        auto pks = segment->bulk_subscript(nullptr, pk, offsets, 4);
        ASSERT_EQ(pks->scalars().long_data().data_size(), 4);
        Timestamp timestamps[4];
        static_cast<SegmentInternalInterface*>(segment.get())
            ->bulk_subscript(
                nullptr, SystemFieldType::Timestamp, offsets, 4, timestamps);
        for (int i = 0; i < 4; ++i) {
            EXPECT_EQ(pks->scalars().long_data().data(i),
                      (segment_id << 32) | offsets[i]);
            EXPECT_EQ(timestamps[i], 0);
        }
        EXPECT_FALSE(number_column->IsMaterialized());
        EXPECT_FALSE(text_column->IsMaterialized());

        ASSERT_TRUE(fs->Move(hidden_path, parquet_path).ok());
        restore_file.dismiss();
        auto take = number_column->Take(
            nullptr,
            ColumnInterface::TakeOptions{
                ColumnInterface::OffsetView::From(offsets, 4),
                ColumnInterface::TargetType::Int64,
                nullptr,
                TakePinPolicy::Batch});
        ASSERT_NE(take, nullptr);
        for (int i = 0; i < 4; ++i) {
            EXPECT_EQ(*take->Get<int64_t>(i).value, offsets[i]);
        }
        EXPECT_TRUE(number_column->IsMaterialized());
        // Separate Tasks from the same physical CG materialize independently.
        EXPECT_FALSE(text_column->IsMaterialized());
        auto expected =
            DataGen(source_schema, rows, 42).get_col<std::string>(text);
        auto text_take = text_column->Take(nullptr,
                                           {OffsetView::From(offsets, 4),
                                            TargetType::StringView,
                                            nullptr,
                                            TakePinPolicy::Batch});
        ASSERT_NE(text_take, nullptr);
        ASSERT_EQ(text_take->Size(), 4);
        const auto items = text_take->Access<std::string_view>();
        for (size_t i = 0; i < 4; ++i) {
            const auto item = items[i];
            EXPECT_TRUE(item.is_valid);
            ASSERT_TRUE(item.value);
            EXPECT_EQ(*item.value, expected[offsets[i]]);
        }
        EXPECT_TRUE(text_column->IsMaterialized());
    }
}

TEST_P(TestChunkSegmentStorageV2, ReduceStringPkWithSimulatedAnnResult) {
    constexpr int64_t nq = 4;
    constexpr int64_t candidate_topk = 500;
    constexpr int64_t final_topk = 32;
    constexpr int64_t pk_lookup_count = nq * candidate_topk;
    static_assert(pk_lookup_count == 2000);
    ASSERT_EQ(RowCount(), 1000000);
    ASSERT_EQ(fixed_string_width, 32);

    milvus::query::Plan plan(schema_);
    plan.plan_node_ = std::make_unique<milvus::query::VectorPlanNode>();
    plan.plan_node_->search_info_.topk_ = final_topk;
    plan.plan_node_->search_info_.metric_type_ = knowhere::metric::L2;
    plan.target_entries_.push_back(fields.at("string1"));

    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    auto offset_at = [this, candidate_topk](int64_t qi, int64_t rank) {
        auto lookup_index = qi * candidate_topk + rank;
        return (lookup_index * 499979 + qi * 9973) % RowCount();
    };

    auto make_result = [&]() {
        SearchResult result;
        result.total_nq_ = nq;
        result.unity_topK_ = candidate_topk;
        result.total_data_cnt_ = RowCount();
        result.segment_ = segment.get();
        result.read_lease_ =
            sealed->AcquireReadLease(folly::CancellationToken());
        result.seg_offsets_.resize(nq * candidate_topk);
        result.distances_.resize(nq * candidate_topk);
        for (int64_t qi = 0; qi < nq; ++qi) {
            for (int64_t rank = 0; rank < candidate_topk; ++rank) {
                auto loc = qi * candidate_topk + rank;
                result.seg_offsets_[loc] = offset_at(qi, rank);
                result.distances_[loc] = static_cast<float>(rank);
            }
        }
        return result;
    };

    auto fast_pk_result = make_result();
    auto generic_pk_result = make_result();
    auto start = std::chrono::steady_clock::now();
    segment->FillPrimaryKeys(&plan, fast_pk_result);
    auto fast_fill_us = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
    start = std::chrono::steady_clock::now();
    static_cast<SegmentInternalInterface*>(segment.get())
        ->SegmentInternalInterface::FillPrimaryKeys(&plan, generic_pk_result);
    auto generic_fill_us =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start)
            .count();
    RecordProperty("fast_pk_fill_us", fast_fill_us);
    RecordProperty("generic_pk_fill_us", generic_fill_us);
    RecordProperty("row_count", std::to_string(RowCount()));
    RecordProperty("varchar_pk_len", std::to_string(fixed_string_width));
    RecordProperty("pk_lookup_count", std::to_string(pk_lookup_count));

    ASSERT_EQ(fast_pk_result.pk_type_, DataType::VARCHAR);
    ASSERT_EQ(generic_pk_result.pk_type_, DataType::VARCHAR);
    ASSERT_EQ(fast_pk_result.primary_keys_.size(),
              generic_pk_result.primary_keys_.size());
    for (size_t i = 0; i < fast_pk_result.primary_keys_.size(); ++i) {
        ASSERT_EQ(std::get<std::string>(fast_pk_result.primary_keys_[i]),
                  std::get<std::string>(generic_pk_result.primary_keys_[i]));
    }

    auto reduce_result = make_result();
    std::vector<CSearchResult> c_search_results{
        reinterpret_cast<CSearchResult>(&reduce_result)};
    std::vector<int64_t> slice_nqs{nq};
    std::vector<int64_t> slice_topks{final_topk};
    int64_t all_search_count = 0;
    CTraceContext trace{0, 0, 0};
    auto status =
        PrepareSearchResultsForExport(trace,
                                      reinterpret_cast<CSearchPlan>(&plan),
                                      nullptr,
                                      c_search_results.data(),
                                      c_search_results.size(),
                                      slice_nqs.data(),
                                      slice_nqs.size(),
                                      slice_topks.data(),
                                      &all_search_count,
                                      nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ASSERT_EQ(all_search_count, reduce_result.total_data_cnt_);

    ASSERT_EQ(reduce_result.primary_keys_.size(), nq * candidate_topk);
    ASSERT_EQ(reduce_result.seg_offsets_.size(), nq * candidate_topk);
    ASSERT_EQ(reduce_result.topk_per_nq_prefix_sum_.size(), nq + 1);
    ASSERT_EQ(reduce_result.topk_per_nq_prefix_sum_.back(),
              nq * candidate_topk);

    for (int64_t qi = 0; qi < nq; ++qi) {
        for (int64_t rank = 0; rank < final_topk; ++rank) {
            auto loc = qi * candidate_topk + rank;
            auto expected_offset = offset_at(qi, rank);
            auto expected_string = string_data[expected_offset];
            ASSERT_EQ(reduce_result.seg_offsets_[loc], expected_offset);
            ASSERT_EQ(std::get<std::string>(reduce_result.primary_keys_[loc]),
                      expected_string);
            ASSERT_FLOAT_EQ(reduce_result.distances_[loc],
                            static_cast<float>(rank));
        }
    }

    std::vector<int32_t> result_seg_indices(nq * final_topk, 0);
    std::vector<int64_t> result_seg_offsets;
    result_seg_offsets.reserve(nq * final_topk);
    for (int64_t qi = 0; qi < nq; ++qi) {
        for (int64_t rank = 0; rank < final_topk; ++rank) {
            result_seg_offsets.push_back(offset_at(qi, rank));
        }
    }

    CProto c_proto{};
    status = FillOutputFieldsOrdered(c_search_results.data(),
                                     c_search_results.size(),
                                     reinterpret_cast<CSearchPlan>(&plan),
                                     result_seg_indices.data(),
                                     result_seg_offsets.data(),
                                     result_seg_offsets.size(),
                                     &c_proto,
                                     nullptr);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    ASSERT_GT(c_proto.proto_size, 0);
    milvus::proto::schema::SearchResultData search_result_data;
    ASSERT_TRUE(search_result_data.ParseFromArray(c_proto.proto_blob,
                                                  c_proto.proto_size));
    ASSERT_EQ(search_result_data.fields_data_size(), 1);
    const auto& marshaled_string_output =
        search_result_data.fields_data(0).scalars().string_data().data();
    ASSERT_EQ(marshaled_string_output.size(), nq * final_topk);
    free(const_cast<void*>(c_proto.proto_blob));

    for (int64_t qi = 0; qi < nq; ++qi) {
        for (int64_t rank = 0; rank < final_topk; ++rank) {
            auto loc = qi * final_topk + rank;
            auto expected_offset = offset_at(qi, rank);
            auto expected_string = string_data[expected_offset];
            ASSERT_EQ(marshaled_string_output.Get(loc), expected_string);
        }
    }
}

TEST_P(TestChunkSegmentStorageV2, TestTermExpr) {
    bool pk_is_string = GetParam();
    // query int64 expr
    std::vector<proto::plan::GenericValue> filter_data;
    for (int i = 1; i <= 10; ++i) {
        proto::plan::GenericValue v;
        v.set_int64_val(i);
        filter_data.push_back(v);
    }
    auto term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(fields.at("int64"), milvus::DataType::INT64),
        filter_data);
    BitsetType final;
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       term_filter_expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(10, final.count());

    std::vector<proto::plan::GenericValue> filter_str_data;
    for (int i = 1; i <= 10; ++i) {
        proto::plan::GenericValue v;
        v.set_string_val("test" + std::to_string(i));
        filter_str_data.push_back(v);
    }
    // query pk expr
    auto pk_term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(
            fields.at("pk"),
            pk_is_string ? milvus::DataType::VARCHAR : milvus::DataType::INT64),
        pk_is_string ? filter_str_data : filter_data);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                  pk_term_filter_expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(10, final.count());

    // query pk in second chunk
    std::vector<proto::plan::GenericValue> filter_data2;
    proto::plan::GenericValue v;
    if (pk_is_string) {
        v.set_string_val("test" + std::to_string(test_data_count + 1));
    } else {
        v.set_int64_val(test_data_count + 1);
    }
    filter_data2.push_back(v);

    pk_term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(
            fields.at("pk"),
            pk_is_string ? milvus::DataType::VARCHAR : milvus::DataType::INT64),
        filter_data2);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                  pk_term_filter_expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(1, final.count());
}

TEST_P(TestChunkSegmentStorageV2, TestCompareExpr) {
    srand(time(NULL));
    bool pk_is_string = GetParam();
    milvus::DataType pk_data_type =
        pk_is_string ? milvus::DataType::VARCHAR : milvus::DataType::INT64;
    auto expr = std::make_shared<expr::CompareExpr>(
        pk_is_string ? fields.at("string1") : fields.at("int64"),
        fields.at("pk"),
        pk_data_type,
        pk_data_type,
        proto::plan::OpType::Equal);
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    BitsetType final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(chunk_num * test_data_count, final.count());

    expr = std::make_shared<expr::CompareExpr>(fields.at("string1"),
                                               fields.at("string2"),
                                               milvus::DataType::VARCHAR,
                                               milvus::DataType::VARCHAR,
                                               proto::plan::OpType::Equal);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(chunk_num * test_data_count, final.count());

    // test with inverted index
    auto fid = fields.at("int64");
    std::vector<int64_t> data(test_data_count * chunk_num);
    auto pw = segment->chunk_data<int64_t>(nullptr, fid, 0);
    auto d = pw.get();
    std::copy(
        d.data(), d.data() + test_data_count, data.begin() + test_data_count);

    auto opened = BuildScalarReader<int64_t>(fid,
                                             DataType::INT64,
                                             index::INVERTED_INDEX_TYPE,
                                             data.size(),
                                             data.data());
    auto load_index_info =
        MakeLoadIndexInfo(std::move(opened), DataType::INT64, fid.get());
    segment->LoadIndex(load_index_info);

    expr = std::make_shared<expr::CompareExpr>(
        pk_is_string ? fields.at("string1") : fields.at("int64"),
        fields.at("pk"),
        pk_data_type,
        pk_data_type,
        proto::plan::OpType::Equal);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    final = query::ExecuteQueryExpr(
        plan, segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(chunk_num * test_data_count, final.count());
}

TEST(TestChunkSegmentStorageV2Regression,
     TestCompareExprFallsBackWhenColumnGroupChunksAreMisaligned) {
    StorageV2CellTargetGuard cell_target_guard(1 * 1024 * 1024);

    auto schema = std::make_shared<Schema>();
    auto left_fid = schema->AddDebugField("left", DataType::INT64, false);
    auto right_fid = schema->AddDebugField("right", DataType::INT64, false);
    schema->AddDebugField("payload", DataType::VARCHAR, false);
    schema->AddField(FieldName("ts"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(right_fid);

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    const std::string root =
        TestLocalPath + "test_compare_expr_misaligned_storage_v2";
    auto cleanup_status = fs->DeleteDir(root);
    (void)cleanup_status;
    ASSERT_TRUE(fs->CreateDir(root + "/0").ok());
    ASSERT_TRUE(
        fs->CreateDir(root + "/" + std::to_string(right_fid.get())).ok());

    std::vector<std::string> paths = {
        root + "/0/10000.parquet",
        root + "/" + std::to_string(right_fid.get()) + "/10001.parquet"};
    std::vector<std::vector<int>> column_groups = {{0, 2, 3}, {1}};
    auto storage_config = milvus_storage::StorageConfig();
    auto result = milvus_storage::PackedRecordBatchWriter::Make(
        fs,
        paths,
        schema->ConvertToArrowSchema(),
        storage_config,
        column_groups,
        16 * 1024 * 1024,
        ::parquet::default_writer_properties());
    ASSERT_TRUE(result.ok());
    auto writer = result.ValueOrDie();

    constexpr int64_t rows_per_batch = 10000;
    constexpr int64_t batch_count = 2;
    auto arrow_schema = schema->ConvertToArrowSchema();
    for (int64_t batch = 0; batch < batch_count; ++batch) {
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        auto start = batch * rows_per_batch;
        for (int i = 0; i < arrow_schema->fields().size(); ++i) {
            if (arrow_schema->fields()[i]->type()->id() == arrow::Type::INT64) {
                std::vector<int64_t> values(rows_per_batch);
                std::iota(values.begin(), values.end(), start);
                arrow::Int64Builder builder;
                ASSERT_TRUE(
                    builder.AppendValues(values.data(), rows_per_batch).ok());
                std::shared_ptr<arrow::Array> array;
                ASSERT_TRUE(builder.Finish(&array).ok());
                arrays.push_back(array);
            } else {
                arrow::StringBuilder builder;
                std::vector<std::string> values;
                values.reserve(rows_per_batch);
                for (int64_t row = 0; row < rows_per_batch; ++row) {
                    values.emplace_back(2048, 'x');
                }
                ASSERT_TRUE(builder.AppendValues(values).ok());
                std::shared_ptr<arrow::Array> array;
                ASSERT_TRUE(builder.Finish(&array).ok());
                arrays.push_back(array);
            }
        }

        auto record_batch =
            arrow::RecordBatch::Make(arrow_schema, rows_per_batch, arrays);
        ASSERT_TRUE(writer->Write(record_batch).ok());
    }
    ASSERT_TRUE(writer->Close().ok());

    const int64_t row_count = rows_per_batch * batch_count;
    LoadFieldDataInfo load_info;
    load_info.storage_version = 2;
    load_info.field_infos.emplace(
        int64_t(0),
        FieldBinlogInfo{int64_t(0),
                        row_count,
                        std::vector<int64_t>(row_count),
                        std::vector<int64_t>(row_count * 4),
                        false,
                        "",
                        std::vector<std::string>({paths[0]})});
    load_info.field_infos.emplace(
        right_fid.get(),
        FieldBinlogInfo{right_fid.get(),
                        row_count,
                        std::vector<int64_t>(row_count),
                        std::vector<int64_t>(row_count * 4),
                        false,
                        "",
                        std::vector<std::string>({paths[1]})});

    auto segment = segcore::CreateSealedSegment(
        schema, nullptr, -1, segcore::SegcoreConfig::default_config(), true);
    segment->AddFieldDataInfoForSealed(load_info);
    for (auto& [id, info] : load_info.field_infos) {
        LoadFieldDataInfo one_field;
        one_field.storage_version = 2;
        one_field.field_infos.emplace(id, info);
        segment->LoadFieldData(one_field);
    }

    ASSERT_GT(segment->num_chunk_data(left_fid),
              segment->num_chunk_data(right_fid));

    auto expr =
        std::make_shared<expr::CompareExpr>(left_fid,
                                            right_fid,
                                            milvus::DataType::INT64,
                                            milvus::DataType::INT64,
                                            proto::plan::OpType::GreaterEqual);
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

    auto final =
        query::ExecuteQueryExpr(plan, segment.get(), row_count, MAX_TIMESTAMP);
    ASSERT_EQ(row_count, final.count());

    ASSERT_TRUE(fs->DeleteDir(root).ok());
}

TEST_P(TestChunkSegmentStorageV2, TestColumnExprWithScalarIndexValueLookup) {
    LoadInt64ScalarIndex(index::ASCENDING_SORT);
    const auto field_id = fields.at("int64");
    const auto capabilities =
        segment->ResolveIndexCapability(nullptr, field_id);
    ASSERT_EQ(capabilities.entries().size(), 1);
    ASSERT_TRUE(capabilities.entries().front().caps.value_lookup);
    // Scalar values use the value-reader contract, independently of
    // HasRawData. Remove the column so the assertions exercise index lookup.
    segment->DropFieldData(field_id);
    ASSERT_FALSE(segment->HasFieldData(field_id));
    ASSERT_EQ(segment->num_chunk_data(field_id), 0);

    auto query_config = std::make_shared<exec::QueryConfig>(
        std::unordered_map<std::string, std::string>{
            {exec::QueryConfig::kExprEvalBatchSize, "4096"}});
    exec::QueryContext query_context("column_expr_scalar_index_raw_data",
                                     segment.get(),
                                     RowCount(),
                                     MAX_TIMESTAMP,
                                     0,
                                     0,
                                     query::PlanOptions(),
                                     query_config);
    exec::ExecContext exec_context(&query_context);

    std::vector<expr::TypedExprPtr> exprs{std::make_shared<expr::ColumnExpr>(
        expr::ColumnInfo(fields.at("int64"), milvus::DataType::INT64))};
    exec::ExprSet expr_set(exprs, &exec_context);
    exec::EvalCtx eval_context(&exec_context);

    int64_t offset = 0;
    while (offset < RowCount()) {
        std::vector<VectorPtr> results;
        expr_set.Eval(eval_context, results);
        ASSERT_EQ(1, results.size());

        auto column = std::dynamic_pointer_cast<ColumnVector>(results[0]);
        ASSERT_NE(column, nullptr);
        auto expected_batch_size = std::min<int64_t>(4096, RowCount() - offset);
        ASSERT_EQ(expected_batch_size, column->size());

        auto values = column->RawAsValues<int64_t>();
        for (int64_t i = 0; i < expected_batch_size; ++i) {
            ASSERT_TRUE(column->ValidAt(i));
            ASSERT_EQ(offset + i, values[i]);
        }
        offset += expected_batch_size;
    }
}

// A system PK lookup index load (DataCoord-declared pk_indexed, STL_SORT
// marker in the system-reserved index-param key) and a user scalar index on
// the SAME primary-key field coexist under distinct index identities without
// corrupting each other: both registrations remain present (one UNKNOWN, one
// STL_SORT), and PK lookups continue using the system STL_SORT index.
TEST_P(TestChunkSegmentStorageV2, LoadScalarIndexPkLookupConflict) {
    // Build unsorted segments so user scalar indexes and the system PK lookup
    // index on the PK field are tested in both load orders.
    const auto pk_field_id = fields.at("pk");
    auto pk_registrations = [&](const segcore::SegmentSealedUPtr& seg)
        -> std::vector<segcore::IndexRegistration> {
        auto* segment_impl = dynamic_cast<ChunkedSegmentSealedImpl*>(seg.get());
        if (segment_impl == nullptr) {
            return {};
        }
        auto snapshot = segment_impl->TestGetPublishedStateSnapshot();
        return snapshot->runtime->indexes.Entries(pk_field_id);
    };

    auto expect_coexistence = [&](const segcore::SegmentSealedUPtr& seg) {
        auto regs = pk_registrations(seg);
        ASSERT_EQ(regs.size(), 2u);
        size_t unknown_count = 0;
        size_t stl_sort_count = 0;
        for (const auto& reg : regs) {
            if (reg.pk_index_type == PkIndexType::UNKNOWN) {
                ++unknown_count;
            } else if (reg.pk_index_type == PkIndexType::STL_SORT) {
                ++stl_sort_count;
            }
        }
        EXPECT_EQ(unknown_count, 1u);
        EXPECT_EQ(stl_sort_count, 1u);

        auto* segment_impl = dynamic_cast<ChunkedSegmentSealedImpl*>(seg.get());
        ASSERT_NE(segment_impl, nullptr);
        EXPECT_TRUE(segment_impl->HasPkIndex());
        const auto caps = seg->ResolveIndexCapability(nullptr, pk_field_id);
        ASSERT_EQ(caps.entries().size(), 2u);
        size_t cap_stl_sort = 0;
        for (const auto& entry : caps.entries()) {
            if (entry.pk_index_type == PkIndexType::STL_SORT) {
                ++cap_stl_sort;
            }
        }
        EXPECT_EQ(cap_stl_sort, 1u);

        if (GetParam()) {
            EXPECT_TRUE(seg->Contain(string_data.front()));
        } else {
            EXPECT_TRUE(seg->Contain(int_pk_data.front()));
        }
    };

    // A plain user scalar index on the PK field: never carries the PK lookup
    // marker, so its registration stays PkIndexType::UNKNOWN.
    auto make_user_pk_index = [&]() -> LoadIndexInfo {
        LoadIndexInfo info;
        if (GetParam()) {
            auto opened =
                BuildScalarReader<std::string>(pk_field_id,
                                               DataType::VARCHAR,
                                               index::INVERTED_INDEX_TYPE,
                                               RowCount(),
                                               string_data.data());
            info = MakeLoadIndexInfo(
                std::move(opened), DataType::VARCHAR, pk_field_id.get());
        } else {
            auto opened = BuildScalarReader<int64_t>(pk_field_id,
                                                     DataType::INT64,
                                                     index::INVERTED_INDEX_TYPE,
                                                     RowCount(),
                                                     int_pk_data.data());
            info = MakeLoadIndexInfo(
                std::move(opened), DataType::INT64, pk_field_id.get());
        }
        return info;
    };

    // The system PK lookup index: STL_SORT over the PK column plus the fixed
    // system-reserved marker that the DataCoord sets for pk_indexed segments.
    auto make_system_pk_index = [&]() -> LoadIndexInfo {
        LoadIndexInfo info;
        if (GetParam()) {
            auto opened = BuildScalarReader<std::string>(pk_field_id,
                                                         DataType::VARCHAR,
                                                         index::ASCENDING_SORT,
                                                         RowCount(),
                                                         string_data.data());
            info = MakeLoadIndexInfo(
                std::move(opened), DataType::VARCHAR, pk_field_id.get());
        } else {
            auto opened = BuildScalarReader<int64_t>(pk_field_id,
                                                     DataType::INT64,
                                                     index::ASCENDING_SORT,
                                                     RowCount(),
                                                     int_pk_data.data());
            info = MakeLoadIndexInfo(
                std::move(opened), DataType::INT64, pk_field_id.get());
        }
        info.index_params[index::PK_INDEX_TYPE] = index::PK_INDEX_TYPE_STL_SORT;
        return info;
    };

    // Scenario B: user scalar index first, then the system PK lookup index.
    // Both coexist under distinct index identities without replacing each other.
    {
        auto segment_b = CreateSegment(false);
        auto user = make_user_pk_index();
        ASSERT_NO_THROW(segment_b->LoadIndex(user));
        auto before = pk_registrations(segment_b);
        ASSERT_EQ(before.size(), 1u);
        EXPECT_EQ(before.front().pk_index_type, PkIndexType::UNKNOWN);

        auto system = make_system_pk_index();
        ASSERT_NO_THROW(segment_b->LoadIndex(system));
        expect_coexistence(segment_b);
    }

    // Scenario A: system PK lookup index first, then a user scalar index on
    // the same PK field. Both coexist without corrupting the PK lookup index.
    {
        auto segment_a = CreateSegment(false);
        auto system = make_system_pk_index();
        ASSERT_NO_THROW(segment_a->LoadIndex(system));
        auto user = make_user_pk_index();
        ASSERT_NO_THROW(segment_a->LoadIndex(user));
        expect_coexistence(segment_a);
    }
}

TEST_P(TestChunkSegmentStorageV2,
       TestStringExpressionsWithSmallScanWindowsAndOffsets) {
    // Both fields contain identical strings in separate physical column groups.
    // Exercise the real ColumnExpr and CompareExpr consumers, including raw
    // fallback from an index that cannot reverse-lookup its string values.
    for (const bool indexed : {false, true}) {
        if (indexed) {
            LoadString1ScalarIndex(index::INVERTED_INDEX_TYPE);
            auto* sealed =
                dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
            ASSERT_NE(sealed, nullptr);
            ASSERT_FALSE(sealed->IndexHasRawData(fields.at("string1")));
            ASSERT_TRUE(segment->HasRawData(fields.at("string1").get()));
        }
        auto config = std::make_shared<exec::QueryConfig>(
            std::unordered_map<std::string, std::string>{
                {exec::QueryConfig::kExprEvalBatchSize, "17"}});
        exec::QueryContext query_context("string_reader_scan_take",
                                         segment.get(),
                                         RowCount(),
                                         MAX_TIMESTAMP,
                                         0,
                                         0,
                                         query::PlanOptions(),
                                         config);
        exec::ExecContext exec_context(&query_context);
        std::vector<expr::TypedExprPtr> exprs{
            std::make_shared<expr::ColumnExpr>(
                expr::ColumnInfo(fields.at("string1"), DataType::VARCHAR)),
            std::make_shared<expr::CompareExpr>(fields.at("string1"),
                                                fields.at("string2"),
                                                DataType::VARCHAR,
                                                DataType::VARCHAR,
                                                proto::plan::OpType::Equal)};
        exec::ExprSet expr_set(exprs, &exec_context);
        exec::EvalCtx eval_context(&exec_context);
        int64_t offset = 0;
        while (offset < RowCount()) {
            std::vector<VectorPtr> results;
            expr_set.Eval(eval_context, results);
            ASSERT_EQ(results.size(), 2);
            auto values = std::dynamic_pointer_cast<ColumnVector>(results[0]);
            auto matches = std::dynamic_pointer_cast<ColumnVector>(results[1]);
            ASSERT_NE(values, nullptr);
            ASSERT_NE(matches, nullptr);
            const auto count = std::min<int64_t>(17, RowCount() - offset);
            ASSERT_EQ(values->size(), count);
            TargetBitmapView bits(matches->GetRawData(), count);
            for (int64_t i = 0; i < count; ++i) {
                ASSERT_TRUE(values->ValidAt(i));
                EXPECT_EQ(values->RawAsValues<std::string>()[i],
                          string_data[offset + i]);
                EXPECT_TRUE(bits[i]);
            }
            offset += count;
        }
        exec::OffsetVector offsets;
        for (int32_t row :
             {static_cast<int32_t>(RowCount() - 1), 0, 10000, 16, 10000, 0}) {
            offsets.push_back(row);
        }
        exec::ExprSet offset_expr_set(exprs, &exec_context);
        exec::EvalCtx offset_context(&exec_context, &offsets);
        std::vector<VectorPtr> results;
        offset_expr_set.Eval(offset_context, results);
        ASSERT_EQ(results.size(), 2);
        auto values = std::dynamic_pointer_cast<ColumnVector>(results[0]);
        auto matches = std::dynamic_pointer_cast<ColumnVector>(results[1]);
        ASSERT_NE(values, nullptr);
        ASSERT_NE(matches, nullptr);
        TargetBitmapView bits(matches->GetRawData(), offsets.size());
        ASSERT_EQ(values->size(), offsets.size());
        for (int64_t i = 0; i < offsets.size(); ++i) {
            EXPECT_EQ(values->RawAsValues<std::string>()[i],
                      string_data[offsets[i]]);
            EXPECT_TRUE(bits[i]);
        }
    }
}

TEST_P(TestChunkSegmentStorageV2, ColumnGetterReadsRawFieldWithoutAnIndex) {
    auto column = segment->GetColumn(fields.at("int64"));
    ASSERT_NE(column, nullptr);
    ColumnGetter<int64_t> getter(nullptr, *column, GetterPinPolicy::Transient);
    EXPECT_EQ(getter.GetOwn(7), 7);
}

TEST_P(TestChunkSegmentStorageV2, IndexOnlyFieldDoesNotExposeRawColumn) {
    LoadString1ScalarIndex(index::INVERTED_INDEX_TYPE);
    segment->DropFieldData(fields.at("string1"));
    ASSERT_FALSE(segment->HasRawData(fields.at("string1").get()));
    EXPECT_EQ(segment->GetColumn(fields.at("string1")), nullptr);
}

TEST_P(TestChunkSegmentStorageV2,
       TestColumnExprOffsetInputFallsBackWhenScalarIndexHasNoRawData) {
    LoadInt64ScalarIndex(index::INVERTED_INDEX_TYPE);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    ASSERT_FALSE(sealed->IndexHasRawData(fields.at("int64")));
    ASSERT_TRUE(segment->HasRawData(fields.at("int64").get()));

    auto query_config = std::make_shared<exec::QueryConfig>(
        std::unordered_map<std::string, std::string>{
            {exec::QueryConfig::kExprEvalBatchSize, "4096"}});
    exec::QueryContext query_context("column_expr_offset_input",
                                     segment.get(),
                                     RowCount(),
                                     MAX_TIMESTAMP,
                                     0,
                                     0,
                                     query::PlanOptions(),
                                     query_config);
    exec::ExecContext exec_context(&query_context);

    std::vector<expr::TypedExprPtr> exprs{std::make_shared<expr::ColumnExpr>(
        expr::ColumnInfo(fields.at("int64"), milvus::DataType::INT64))};
    exec::ExprSet expr_set(exprs, &exec_context);

    exec::OffsetVector offsets;
    offsets.push_back(7);
    offsets.push_back(7000);
    exec::EvalCtx eval_context(&exec_context, &offsets);

    std::vector<VectorPtr> results;
    expr_set.Eval(eval_context, results);
    ASSERT_EQ(1, results.size());

    auto column = std::dynamic_pointer_cast<ColumnVector>(results[0]);
    ASSERT_NE(column, nullptr);
    ASSERT_EQ(offsets.size(), column->size());

    auto values = column->RawAsValues<int64_t>();
    for (size_t i = 0; i < offsets.size(); ++i) {
        ASSERT_TRUE(column->ValidAt(i));
        ASSERT_EQ(offsets[i], values[i]);
    }
}

TEST_P(TestChunkSegmentStorageV2,
       TestColumnExprOffsetInputThrowsWhenIndexAndRawDataAreUnavailable) {
    LoadString1ScalarIndex(index::INVERTED_INDEX_TYPE);
    segment->DropFieldData(fields.at("string1"));
    ASSERT_FALSE(segment->HasRawData(fields.at("string1").get()));
    ASSERT_EQ(0, segment->num_chunk_data(fields.at("string1")));

    auto query_config = std::make_shared<exec::QueryConfig>(
        std::unordered_map<std::string, std::string>{
            {exec::QueryConfig::kExprEvalBatchSize, "4096"}});
    exec::QueryContext query_context("column_expr_offset_input_no_raw_data",
                                     segment.get(),
                                     RowCount(),
                                     MAX_TIMESTAMP,
                                     0,
                                     0,
                                     query::PlanOptions(),
                                     query_config);
    exec::ExecContext exec_context(&query_context);

    std::vector<expr::TypedExprPtr> exprs{std::make_shared<expr::ColumnExpr>(
        expr::ColumnInfo(fields.at("string1"), milvus::DataType::VARCHAR))};
    exec::ExprSet expr_set(exprs, &exec_context);

    exec::OffsetVector offsets;
    offsets.push_back(0);
    exec::EvalCtx eval_context(&exec_context, &offsets);

    std::vector<VectorPtr> results;
    EXPECT_THROW(expr_set.Eval(eval_context, results), SegcoreError);
}

TEST_P(TestChunkSegmentStorageV2,
       TestCompareExprSkippedCursorWithScalarIndexWithoutRawData) {
    LoadInt64ScalarIndex(index::INVERTED_INDEX_TYPE);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    ASSERT_FALSE(sealed->IndexHasRawData(fields.at("int64")));
    ASSERT_TRUE(segment->HasRawData(fields.at("int64").get()));

    proto::plan::GenericValue threshold;
    threshold.set_int64_val(12000);
    auto range_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fields.at("int64"), milvus::DataType::INT64),
        proto::plan::OpType::GreaterEqual,
        threshold);
    auto right_field = GetParam() ? fields.at("int64") : fields.at("pk");
    auto compare_expr =
        std::make_shared<expr::CompareExpr>(fields.at("int64"),
                                            right_field,
                                            milvus::DataType::INT64,
                                            milvus::DataType::INT64,
                                            proto::plan::OpType::Equal);
    auto conjunct_expr = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, range_expr, compare_expr);
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       conjunct_expr);

    auto query_config = std::make_shared<exec::QueryConfig>(
        std::unordered_map<std::string, std::string>{
            {exec::QueryConfig::kExprEvalBatchSize, "6000"}});
    auto query_context =
        std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                             segment.get(),
                                             RowCount(),
                                             MAX_TIMESTAMP,
                                             0,
                                             0,
                                             query::PlanOptions(),
                                             query_config);
    auto plan_fragment = plan::PlanFragment(plan);
    auto row =
        query::ExecPlanNodeVisitor::ExecuteTask(plan_fragment, query_context);
    ASSERT_NE(row, nullptr);
    ASSERT_EQ(row->childrens().size(), 1);
    auto col_vec = std::dynamic_pointer_cast<ColumnVector>(row->childrens()[0]);
    ASSERT_NE(col_vec, nullptr);
    BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
    BitsetType final(view);
    final.flip();
    ASSERT_EQ(RowCount() - threshold.int64_val(), final.count());
}

TEST_P(TestChunkSegmentStorageV2, IndexedBM25SkipsSeparateRawGroup) {
    auto& config = SegcoreConfig::default_config();
    auto lazy = config.get_lazy_index_slot_enabled();
    auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard([&] {
        config.set_lazy_index_slot_enabled(lazy);
        config.set_prefer_field_data_when_index_has_raw_data(prefer);
    });
    config.set_lazy_index_slot_enabled(true);
    config.set_prefer_field_data_when_index_has_raw_data(false);

    auto schema_proto = schema_->ToProto();
    for (auto& field : *schema_proto.mutable_fields()) {
        if (field.fieldid() == TimestampFieldID.get()) {
            field.set_name("Timestamp");
        }
    }
    auto* sparse = schema_proto.add_fields();
    const FieldId id(200);
    sparse->set_fieldid(id.get());
    sparse->set_name("sparse");
    sparse->set_data_type(proto::schema::SparseFloatVector);
    sparse->set_is_function_output(true);
    auto* function = schema_proto.add_functions();
    function->set_type(proto::schema::BM25);
    function->add_output_field_ids(id.get());
    auto schema = Schema::ParseFrom(schema_proto);
    proto::segcore::SegmentLoadInfo target;
    target.set_segmentid(100);
    target.set_num_of_rows(RowCount());
    target.set_storageversion(2);
    for (const auto& [group_id, info] : load_info_.field_infos) {
        auto* group = target.add_binlog_paths();
        group->set_fieldid(group_id);
        if (group_id == 0) {
            group->add_child_fields(fields.at("int64").get());
            group->add_child_fields(fields.at("pk").get());
            group->add_child_fields(TimestampFieldID.get());
        } else {
            group->add_child_fields(group_id);
        }
        auto* log = group->add_binlogs();
        log->set_log_path(info.insert_files.front());
        log->set_entries_num(RowCount());
        log->set_memory_size(info.memory_sizes.front());
    }
    auto* group = target.add_binlog_paths();
    group->set_fieldid(id.get());
    group->add_child_fields(id.get());
    auto* log = group->add_binlogs();
    log->set_log_path("/missing-bm25-raw.parquet");
    log->set_entries_num(RowCount());
    auto* index = target.add_index_infos();
    index->set_fieldid(id.get());
    index->set_indexid(8001);
    index->add_index_file_paths("/unpinned-sparse-index");
    for (const auto& [key, value] :
         std::map<std::string, std::string>{{"index_type", "SPARSE_WAND"},
                                            {"metric_type", "BM25"},
                                            {"warmup", "disable"},
                                            {milvus::LOAD_PRIORITY, "HIGH"}}) {
        auto* param = index->add_index_params();
        param->set_key(key);
        param->set_value(value);
    }

    auto seg = CreateSegmentByLoadInfo(target, schema, true);
    auto* sealed = static_cast<ChunkedSegmentSealedImpl*>(seg.get());
    EXPECT_TRUE(sealed->HasIndex(id));
    EXPECT_FALSE(sealed->IndexHasRawData(id));
    EXPECT_FALSE(sealed->HasFieldData(id));
    EXPECT_TRUE(sealed->HasFieldData(fields.at("pk")));
}

TEST_P(TestChunkSegmentStorageV2, LoadGroupedBinlogPreservesChildFieldIds) {
    auto segment_load_info = proto::segcore::SegmentLoadInfo();
    segment_load_info.set_segmentid(100);
    segment_load_info.set_num_of_rows(chunk_num * test_data_count);
    segment_load_info.set_storageversion(2);
    segment_load_info.set_is_sorted(true);

    auto* grouped_binlog = segment_load_info.add_binlog_paths();
    // A commit timestamp replaces the values, not the group's Raw backing.
    const Timestamp commit_ts = GetParam() ? 42 : 0;
    grouped_binlog->set_fieldid(commit_ts ? 1 : 0);
    grouped_binlog->add_child_fields(fields.at("int64").get());
    grouped_binlog->add_child_fields(fields.at("pk").get());
    grouped_binlog->add_child_fields(TimestampFieldID.get());
    auto* grouped_log = grouped_binlog->add_binlogs();
    grouped_log->set_log_path(load_info_.field_infos.at(0).insert_files[0]);
    grouped_log->set_entries_num(chunk_num * test_data_count);
    grouped_log->set_memory_size(
        load_info_.field_infos.at(0).memory_sizes.front());

    auto* string1_binlog = segment_load_info.add_binlog_paths();
    string1_binlog->set_fieldid(102);
    string1_binlog->add_child_fields(fields.at("string1").get());
    auto* string1_log = string1_binlog->add_binlogs();
    string1_log->set_log_path(load_info_.field_infos.at(102).insert_files[0]);
    string1_log->set_entries_num(chunk_num * test_data_count);
    string1_log->set_memory_size(
        load_info_.field_infos.at(102).memory_sizes.front());

    auto* string2_binlog = segment_load_info.add_binlog_paths();
    string2_binlog->set_fieldid(103);
    string2_binlog->add_child_fields(fields.at("string2").get());
    auto* string2_log = string2_binlog->add_binlogs();
    string2_log->set_log_path(load_info_.field_infos.at(103).insert_files[0]);
    string2_log->set_entries_num(chunk_num * test_data_count);
    string2_log->set_memory_size(
        load_info_.field_infos.at(103).memory_sizes.front());

    auto loaded_segment =
        CreateSegmentByLoadInfo(std::move(segment_load_info), true, commit_ts);

    auto* sealed =
        dynamic_cast<ChunkedSegmentSealedImpl*>(loaded_segment.get());
    ASSERT_NE(sealed, nullptr);
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    const auto group = std::dynamic_pointer_cast<ProxyChunkColumn>(
        runtime->fields.at(fields.at("int64")));
    ASSERT_NE(group, nullptr);
    const auto group_bytes = group->Group().memory_size();
    const auto other_bytes =
        runtime->fields.at(fields.at("string1"))->DataByteSize() +
        runtime->fields.at(fields.at("string2"))->DataByteSize();
    EXPECT_EQ(sealed->GetMemoryUsageInBytes(), group_bytes + other_bytes);
    if (commit_ts) {
        EXPECT_EQ(sealed->get_max_timestamp(), commit_ts);
        EXPECT_TRUE(runtime->timestamps->is_constant_mode());
    }
    runtime->ReleaseColumnMemory(fields.at("int64"));
    runtime->ReleaseColumnMemory(fields.at("pk"));
    EXPECT_EQ(runtime->memory_size, group_bytes + other_bytes);
    runtime->ReleaseColumnMemory(TimestampFieldID);
    EXPECT_EQ(runtime->memory_size, other_bytes);

    auto int64_chunk =
        loaded_segment->chunk_data<int64_t>(nullptr, fields.at("int64"), 0);
    ASSERT_EQ(int64_chunk.get().row_count(), chunk_num * test_data_count);
    ASSERT_EQ(int64_chunk.get().data()[0], 0);
    ASSERT_EQ(int64_chunk.get().data()[1], 1);
    ASSERT_EQ(int64_chunk.get().data()[test_data_count], test_data_count);

    if (GetParam()) {
        auto pk_chunk = loaded_segment->get_batch_views<std::string_view>(
            nullptr, fields.at("pk"), 0, 0, chunk_num * test_data_count);
        ASSERT_EQ(pk_chunk.get().first.size(), chunk_num * test_data_count);
        ASSERT_EQ(pk_chunk.get().first[0], "test0");
        ASSERT_EQ(pk_chunk.get().first[1], "test1");
        ASSERT_EQ(pk_chunk.get().first[test_data_count],
                  std::string_view("test18999"));
    } else {
        auto pk_chunk =
            loaded_segment->chunk_data<int64_t>(nullptr, fields.at("pk"), 0);
        ASSERT_EQ(pk_chunk.get().row_count(), chunk_num * test_data_count);
        ASSERT_EQ(pk_chunk.get().data()[0], 0);
        ASSERT_EQ(pk_chunk.get().data()[1], 1);
        ASSERT_EQ(pk_chunk.get().data()[test_data_count], test_data_count);
    }

    std::vector<proto::plan::GenericValue> filter_data;
    for (int i = 1; i <= 10; ++i) {
        proto::plan::GenericValue value;
        value.set_int64_val(i);
        filter_data.push_back(value);
    }
    auto term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(fields.at("int64"), milvus::DataType::INT64),
        filter_data);
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       term_filter_expr);
    auto final = query::ExecuteQueryExpr(
        plan, loaded_segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(10, final.count());

    std::vector<proto::plan::GenericValue> pk_filter_data;
    proto::plan::GenericValue pk_value;
    if (GetParam()) {
        pk_value.set_string_val("test42");
    } else {
        pk_value.set_int64_val(42);
    }
    pk_filter_data.push_back(pk_value);
    auto pk_term_filter_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(
            fields.at("pk"),
            GetParam() ? milvus::DataType::VARCHAR : milvus::DataType::INT64),
        pk_filter_data);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                  pk_term_filter_expr);
    final = query::ExecuteQueryExpr(
        plan, loaded_segment.get(), chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(1, final.count());
}

// Test DropFieldData behavior based on parquet file structure.
// In this test setup, the parquet files are organized as:
//   - paths[0] contains columns {0, 4, 3} = int64, ts, string2 (multi-field column group)
//   - paths[1] contains column {2} = string1 (single-field group)
//   - paths[2] contains column {1} = pk (single-field group)
// When storage_version=2 reads a parquet file with multiple columns, they become
// a multi-field column group, so DropFieldData should be skipped for those fields.

TEST_P(TestChunkSegmentStorageV2, TestLazySystemIndexesOnUnsortedSegment) {
    auto unsorted_segment = CreateSegment(false);
    auto* segment_internal =
        dynamic_cast<SegmentInternalInterface*>(unsorted_segment.get());
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(unsorted_segment.get());
    ASSERT_NE(segment_internal, nullptr);
    ASSERT_NE(segment_impl, nullptr);

    PkType existing_pk;
    PkType missing_pk;
    std::unique_ptr<IdArray> delete_ids = std::make_unique<IdArray>();
    if (GetParam()) {
        existing_pk = std::string("test42");
        missing_pk = std::string("test_missing");
        delete_ids->mutable_str_id()->mutable_data()->Add("test42");
    } else {
        existing_pk = int64_t(42);
        missing_pk = int64_t(-1);
        delete_ids->mutable_int_id()->mutable_data()->Add(42);
    }

    EXPECT_TRUE(segment_impl->Contain(existing_pk));
    EXPECT_FALSE(segment_impl->Contain(missing_pk));

    Timestamp delete_ts = MAX_TIMESTAMP;
    auto status = unsorted_segment->Delete(1, delete_ids.get(), &delete_ts);
    ASSERT_TRUE(status.ok());

    BitsetType timestamp_mask(chunk_num * test_data_count);
    BitsetTypeView timestamp_mask_view(timestamp_mask);
    segment_internal->mask_with_timestamps(timestamp_mask_view, 41, 0);
    ASSERT_FALSE(timestamp_mask[41]);
    ASSERT_TRUE(timestamp_mask[42]);

    timestamp_mask.reset();
    segment_internal->mask_with_timestamps(timestamp_mask_view, 42, 0);
    ASSERT_FALSE(timestamp_mask[42]);
    ASSERT_TRUE(timestamp_mask[43]);

    BitsetType delete_mask(chunk_num * test_data_count);
    BitsetTypeView delete_mask_view(delete_mask);
    segment_internal->mask_with_delete(
        delete_mask_view, chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(1, delete_mask.count());
    ASSERT_EQ(1, unsorted_segment->get_deleted_count());
    ASSERT_EQ(chunk_num * test_data_count - 1,
              unsorted_segment->get_real_count());
}

// Verify that when delete_ts == insert_ts, the delete does NOT take effect.
// This tests the same-timestamp correctness check in DeletedRecord when
// insert_record_.timestamps_ is empty (StorageV2 lazy-init path).
TEST_P(TestChunkSegmentStorageV2, TestSameTimestampDeleteNotEffective) {
    auto unsorted_segment = CreateSegment(false);

    // Row 42 has insert timestamp = 42 (from sequential int64 data).
    // Deleting with the same timestamp should have no effect.
    std::unique_ptr<IdArray> delete_ids = std::make_unique<IdArray>();
    if (GetParam()) {
        delete_ids->mutable_str_id()->mutable_data()->Add("test42");
    } else {
        delete_ids->mutable_int_id()->mutable_data()->Add(42);
    }

    Timestamp delete_ts = 42;  // same as insert timestamp of row 42
    auto status = unsorted_segment->Delete(1, delete_ids.get(), &delete_ts);
    ASSERT_TRUE(status.ok());

    // The delete should not have taken effect because delete_ts == insert_ts
    ASSERT_EQ(0, unsorted_segment->get_deleted_count());
    ASSERT_EQ(chunk_num * test_data_count, unsorted_segment->get_real_count());
}

TEST_P(TestChunkSegmentStorageV2, TestLazySystemIndexesOnSortedSegment) {
    auto sorted_segment = CreateSegment(true);
    auto* segment_internal =
        dynamic_cast<SegmentInternalInterface*>(sorted_segment.get());
    auto* segment_impl =
        dynamic_cast<ChunkedSegmentSealedImpl*>(sorted_segment.get());
    ASSERT_NE(segment_internal, nullptr);
    ASSERT_NE(segment_impl, nullptr);

    PkType existing_pk;
    PkType missing_pk;
    std::unique_ptr<IdArray> delete_ids = std::make_unique<IdArray>();
    if (GetParam()) {
        existing_pk = std::string("test42");
        missing_pk = std::string("test_missing");
        delete_ids->mutable_str_id()->mutable_data()->Add("test42");
    } else {
        existing_pk = int64_t(42);
        missing_pk = int64_t(-1);
        delete_ids->mutable_int_id()->mutable_data()->Add(42);
    }

    EXPECT_TRUE(segment_impl->Contain(existing_pk));
    EXPECT_FALSE(segment_impl->Contain(missing_pk));

    Timestamp delete_ts = MAX_TIMESTAMP;
    auto status = sorted_segment->Delete(1, delete_ids.get(), &delete_ts);
    ASSERT_TRUE(status.ok());

    BitsetType timestamp_mask(chunk_num * test_data_count);
    BitsetTypeView timestamp_mask_view(timestamp_mask);
    segment_internal->mask_with_timestamps(timestamp_mask_view, 41, 0);
    ASSERT_FALSE(timestamp_mask[41]);
    ASSERT_TRUE(timestamp_mask[42]);

    timestamp_mask.reset();
    segment_internal->mask_with_timestamps(timestamp_mask_view, 42, 0);
    ASSERT_FALSE(timestamp_mask[42]);
    ASSERT_TRUE(timestamp_mask[43]);

    BitsetType delete_mask(chunk_num * test_data_count);
    BitsetTypeView delete_mask_view(delete_mask);
    segment_internal->mask_with_delete(
        delete_mask_view, chunk_num * test_data_count, MAX_TIMESTAMP);
    ASSERT_EQ(1, delete_mask.count());
    ASSERT_EQ(1, sorted_segment->get_deleted_count());
    ASSERT_EQ(chunk_num * test_data_count - 1,
              sorted_segment->get_real_count());

    if (!GetParam()) {
        int64_t seg_offsets[] = {0, 42};
        auto pk_result = sorted_segment->bulk_subscript(
            nullptr, fields.at("pk"), seg_offsets, 2);
        ASSERT_EQ(pk_result->scalars().long_data().data(0), 0);
        ASSERT_EQ(pk_result->scalars().long_data().data(1), 42);
    }
}

// A delete batch applied to a pk-sorted segment (merge against the sorted
// primary-key column) must mark exactly the rows the pk-index path marks on
// the unsorted segment with the same data, for stream deletes and for
// LoadDeletedRecord. The batch is unordered and contains duplicate pks, keys
// on both sides of a chunk boundary, the first and last rows, missing pks and
// deletes at or before the insert timestamp.
TEST_P(TestChunkSegmentStorageV2, TestSortedSegmentBatchDeleteMatchesPkIndex) {
    const int64_t rows = chunk_num * test_data_count;
    // Row r has pk r (or string_data[r]) and insert timestamp r.
    std::vector<std::pair<int64_t, Timestamp>> batch = {
        {700, 900},
        {rows - 1, MAX_TIMESTAMP},
        {test_data_count, 20000},
        {3, 2},  // before insert: no effect
        {test_data_count - 1, 20000},
        {700, 300},  // before insert: no effect
        {0, 5},
        {500, 500},  // same timestamp as insert: no effect
        {test_data_count - 1, 30000},
        {-1, 100},  // missing pk
        {1234, 5000},
        {rows + 5, 100},  // missing pk
        {1234, 5000},
    };
    auto ids = std::make_unique<IdArray>();
    std::vector<Timestamp> timestamps;
    for (auto& [pk, ts] : batch) {
        if (GetParam()) {
            ids->mutable_str_id()->mutable_data()->Add(
                pk >= 0 && pk < rows ? string_data[pk]
                                     : "missing" + std::to_string(pk));
        } else {
            ids->mutable_int_id()->mutable_data()->Add(pk);
        }
        timestamps.push_back(ts);
    }

    auto delete_mask_at = [&](SegmentSealed* segment, Timestamp query_ts) {
        auto* internal = dynamic_cast<SegmentInternalInterface*>(segment);
        BitsetType mask(rows);
        BitsetTypeView view(mask);
        internal->mask_with_delete(view, rows, query_ts);
        return mask;
    };
    auto expected_at = [&](Timestamp query_ts) {
        BitsetType mask(rows);
        for (auto& [pk, ts] : batch) {
            if (pk >= 0 && pk < rows && static_cast<Timestamp>(pk) < ts &&
                ts <= query_ts) {
                mask.set(pk);
            }
        }
        return mask;
    };

    auto sorted = CreateSegment(true);
    auto unsorted = CreateSegment(false);
    auto loaded = CreateSegment(true);
    ASSERT_TRUE(
        sorted->Delete(batch.size(), ids.get(), timestamps.data()).ok());
    ASSERT_TRUE(
        unsorted->Delete(batch.size(), ids.get(), timestamps.data()).ok());
    LoadDeletedRecordInfo info{
        timestamps.data(), ids.get(), static_cast<int64_t>(batch.size())};
    loaded->LoadDeletedRecord(info);

    // Returns the first row where the masks differ, or -1.
    auto first_mismatch = [&](const BitsetType& a, const BitsetType& b) {
        for (int64_t r = 0; r < rows; ++r) {
            if (a[r] != b[r]) {
                return r;
            }
        }
        return int64_t(-1);
    };
    for (Timestamp query_ts :
         {Timestamp(800), Timestamp(25000), MAX_TIMESTAMP}) {
        auto expected = expected_at(query_ts);
        EXPECT_EQ(
            first_mismatch(delete_mask_at(sorted.get(), query_ts), expected),
            -1)
            << "stream delete, query_ts=" << query_ts;
        EXPECT_EQ(
            first_mismatch(delete_mask_at(unsorted.get(), query_ts), expected),
            -1)
            << "pk index path, query_ts=" << query_ts;
        EXPECT_EQ(
            first_mismatch(delete_mask_at(loaded.get(), query_ts), expected),
            -1)
            << "load replay, query_ts=" << query_ts;
    }
    auto deleted = expected_at(MAX_TIMESTAMP).count();
    EXPECT_EQ(sorted->get_real_count(), rows - deleted);
    EXPECT_EQ(unsorted->get_real_count(), rows - deleted);
}

// ─────────────────────────────────────────────────────────────────────────
// PR #51441 skip-index regression tests (storage v2). Two dimensions:
//  1. Correctness: real queries return the exact count -- a mis-aligned cell,
//     a use-after-free VARCHAR bound, or a wrong metric would drop rows.
//  2. Skip effect: with the flag ON the footer skip index actually prunes
//     lower cells; with it OFF storage-v2 scalar columns get none.
// ─────────────────────────────────────────────────────────────────────────
namespace {
constexpr int64_t kSkipMeasureNullEvery = 10;

std::string
SkipMeasurePayloadAt(int64_t row) {
    auto digits = std::to_string(row);
    auto prefix = digits.size() >= 8
                      ? digits
                      : std::string(8 - digits.size(), '0') + digits;
    return prefix + std::string(2040, 'x');
}

// val(INT64 monotonic 0..N-1) + payload(bloated VARCHAR -> many row groups)
// + ts share one column group; pk sits alone. Writes two parquet files under
// `root`; returns the row count. `writer_mem` tunes row groups per file.
int64_t
WriteSkipMeasureV2Parquet(
    const std::shared_ptr<Schema>& schema,
    FieldId pk_fid,
    const std::string& root,
    int64_t writer_mem,
    std::shared_ptr<::parquet::WriterProperties> writer_properties =
        ::parquet::default_writer_properties(),
    bool all_null_val = false) {
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
    EXPECT_TRUE(fs->CreateDir(root + "/0").ok());
    EXPECT_TRUE(fs->CreateDir(root + "/" + std::to_string(pk_fid.get())).ok());
    std::vector<std::string> paths = {
        root + "/0/10000.parquet",
        root + "/" + std::to_string(pk_fid.get()) + "/10001.parquet"};
    std::vector<std::vector<int>> column_groups = {{0, 2, 3}, {1}};
    auto storage_config = milvus_storage::StorageConfig();
    auto result = milvus_storage::PackedRecordBatchWriter::Make(
        fs,
        paths,
        schema->ConvertToArrowSchema(),
        storage_config,
        column_groups,
        writer_mem,
        writer_properties);
    EXPECT_TRUE(result.ok());
    auto writer = result.ValueOrDie();

    constexpr int64_t rows_per_batch = 10000;
    constexpr int64_t batch_count = 4;
    const int64_t N = rows_per_batch * batch_count;  // val 0..39999
    auto arrow_schema = schema->ConvertToArrowSchema();
    for (int64_t batch = 0; batch < batch_count; ++batch) {
        const int64_t start = batch * rows_per_batch;
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        for (int i = 0; i < arrow_schema->fields().size(); ++i) {
            if (arrow_schema->fields()[i]->type()->id() == arrow::Type::INT64 &&
                arrow_schema->fields()[i]->nullable()) {
                arrow::Int64Builder builder;
                for (int64_t row = 0; row < rows_per_batch; ++row) {
                    const int64_t value = start + row;
                    if (all_null_val || value % kSkipMeasureNullEvery == 0) {
                        EXPECT_TRUE(builder.AppendNull().ok());
                    } else {
                        EXPECT_TRUE(builder.Append(value).ok());
                    }
                }
                std::shared_ptr<arrow::Array> array;
                EXPECT_TRUE(builder.Finish(&array).ok());
                arrays.push_back(array);
            } else if (arrow_schema->fields()[i]->type()->id() ==
                       arrow::Type::INT64) {
                std::vector<int64_t> values(rows_per_batch);
                std::iota(values.begin(), values.end(), start);  // monotonic
                arrow::Int64Builder builder;
                EXPECT_TRUE(
                    builder.AppendValues(values.data(), rows_per_batch).ok());
                std::shared_ptr<arrow::Array> array;
                EXPECT_TRUE(builder.Finish(&array).ok());
                arrays.push_back(array);
            } else if (arrow_schema->fields()[i]->type()->id() ==
                       arrow::Type::INT32) {
                std::vector<int32_t> values(rows_per_batch);
                std::iota(values.begin(),
                          values.end(),
                          static_cast<int32_t>(start));  // monotonic
                arrow::Int32Builder builder;
                EXPECT_TRUE(
                    builder.AppendValues(values.data(), rows_per_batch).ok());
                std::shared_ptr<arrow::Array> array;
                EXPECT_TRUE(builder.Finish(&array).ok());
                arrays.push_back(array);
            } else {
                arrow::StringBuilder builder;
                std::vector<std::string> values;
                values.reserve(rows_per_batch);
                for (int64_t row = 0; row < rows_per_batch; ++row) {
                    values.push_back(SkipMeasurePayloadAt(start + row));
                }
                EXPECT_TRUE(builder.AppendValues(values).ok());
                std::shared_ptr<arrow::Array> array;
                EXPECT_TRUE(builder.Finish(&array).ok());
                arrays.push_back(array);
            }
        }
        auto rb =
            arrow::RecordBatch::Make(arrow_schema, rows_per_batch, arrays);
        EXPECT_TRUE(writer->Write(rb).ok());
    }
    EXPECT_TRUE(writer->Close().ok());
    return N;
}

int64_t
WriteOneSidedVarcharStatsV2Parquet(const std::shared_ptr<Schema>& schema,
                                   FieldId pk_fid,
                                   const std::string& root) {
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
    EXPECT_TRUE(fs->CreateDir(root + "/0").ok());
    EXPECT_TRUE(fs->CreateDir(root + "/" + std::to_string(pk_fid.get())).ok());
    std::vector<std::string> paths = {
        root + "/0/10000.parquet",
        root + "/" + std::to_string(pk_fid.get()) + "/10001.parquet"};
    std::vector<std::vector<int>> column_groups = {{0, 2, 3}, {1}};
    auto storage_config = milvus_storage::StorageConfig();
    auto arrow_schema = schema->ConvertToArrowSchema();
    auto result = milvus_storage::PackedRecordBatchWriter::Make(
        fs,
        paths,
        arrow_schema,
        storage_config,
        column_groups,
        16 * 1024 * 1024,
        ::parquet::default_writer_properties());
    EXPECT_TRUE(result.ok());
    auto writer = result.ValueOrDie();

    constexpr int64_t N = 2;
    const std::vector<int64_t> integer_values = {0, 1};
    const std::vector<std::string> varchar_values = {"a",
                                                     std::string(4097, 'z')};
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (const auto& field : arrow_schema->fields()) {
        std::shared_ptr<arrow::Array> array;
        if (field->type()->id() == arrow::Type::STRING) {
            arrow::StringBuilder builder;
            EXPECT_TRUE(builder.AppendValues(varchar_values).ok());
            EXPECT_TRUE(builder.Finish(&array).ok());
        } else {
            arrow::Int64Builder builder;
            EXPECT_TRUE(builder.AppendValues(integer_values).ok());
            EXPECT_TRUE(builder.Finish(&array).ok());
        }
        arrays.push_back(std::move(array));
    }
    auto batch = arrow::RecordBatch::Make(arrow_schema, N, std::move(arrays));
    EXPECT_TRUE(writer->Write(batch).ok());
    EXPECT_TRUE(writer->Close().ok());
    return N;
}

std::shared_ptr<Schema>
MakeSkipMeasureSchema(FieldId& val_fid,
                      FieldId& pk_fid,
                      FieldId* payload_fid = nullptr,
                      bool nullable_val = false,
                      DataType val_type = DataType::INT64) {
    auto schema = std::make_shared<Schema>();
    val_fid = schema->AddDebugField("val", val_type, nullable_val);
    pk_fid = schema->AddDebugField("pk", DataType::INT64, false);
    auto payload = schema->AddDebugField("payload", DataType::VARCHAR, false);
    if (payload_fid != nullptr) {
        *payload_fid = payload;
    }
    schema->AddField(FieldName("ts"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk_fid);
    return schema;
}

SegmentSealedUPtr
LoadSkipMeasureV2Segment(const std::shared_ptr<Schema>& schema,
                         FieldId pk_fid,
                         int64_t N,
                         const std::string& root) {
    LoadFieldDataInfo load_info;
    load_info.storage_version = 2;
    load_info.field_infos.emplace(
        int64_t(0),
        FieldBinlogInfo{int64_t(0),
                        N,
                        std::vector<int64_t>(N),
                        std::vector<int64_t>(N * 4),
                        false,
                        "",
                        std::vector<std::string>({root + "/0/10000.parquet"})});
    load_info.field_infos.emplace(
        pk_fid.get(),
        FieldBinlogInfo{pk_fid.get(),
                        N,
                        std::vector<int64_t>(N),
                        std::vector<int64_t>(N * 4),
                        false,
                        "",
                        std::vector<std::string>({root + "/" +
                                                  std::to_string(pk_fid.get()) +
                                                  "/10001.parquet"})});
    auto segment = segcore::CreateSealedSegment(
        schema, nullptr, -1, segcore::SegcoreConfig::default_config(), true);
    segment->AddFieldDataInfoForSealed(load_info);
    for (auto& [id, info] : load_info.field_infos) {
        LoadFieldDataInfo one;
        one.storage_version = 2;
        one.field_infos.emplace(id, info);
        segment->LoadFieldData(one);
    }
    return segment;
}

using milvus::test::DriverPrefetchGuard;

class ParquetStatsSkipIndexGuard {
 public:
    explicit ParquetStatsSkipIndexGuard(bool enabled)
        : old_(milvus::ENABLE_PARQUET_STATS_SKIP_INDEX.load()) {
        Set(enabled);
    }

    ~ParquetStatsSkipIndexGuard() {
        milvus::SetDefaultEnableParquetStatsSkipIndex(old_);
    }

    void
    Set(bool enabled) {
        milvus::SetDefaultEnableParquetStatsSkipIndex(enabled);
    }

 private:
    bool old_;
};

class StorageUsageTrackingGuard {
 public:
    StorageUsageTrackingGuard()
        : old_(milvus::cachinglayer::TieredStorageConfig::GetInstance()
                   .storage_usage_tracking_enabled()) {
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .SetStorageUsageTrackingEnabled(true);
    }

    ~StorageUsageTrackingGuard() {
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .SetStorageUsageTrackingEnabled(old_);
    }

 private:
    bool old_;
};

struct ScanTraffic {
    int64_t count;
    int64_t total_bytes;
};

ScanTraffic
RunWithStorageUsage(const std::shared_ptr<milvus::plan::PlanNode>& plan,
                    const milvus::segcore::SegmentInternalInterface* segment,
                    int64_t active_count) {
    auto fragment = milvus::plan::PlanFragment(plan);
    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, active_count, MAX_TIMESTAMP);
    milvus::OpContext op_context;
    query_context->set_op_context(&op_context);

    auto row = milvus::query::ExecPlanNodeVisitor::ExecuteTask(fragment,
                                                               query_context);
    auto column = milvus::query::GetColumnVectorForTest(row->childrens()[0]);
    BitsetType selected{BitsetTypeView(column->GetRawData(), column->size())};
    selected.flip();
    return {static_cast<int64_t>(selected.count()),
            op_context.storage_usage.scanned_total_bytes.load()};
}

std::shared_ptr<milvus::plan::PlanNode>
UnaryRangePlan(FieldId field_id, proto::plan::OpType op, int64_t threshold) {
    proto::plan::GenericValue value;
    value.set_int64_val(threshold);
    auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(field_id, DataType::INT64), op, value);
    return std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
}

std::shared_ptr<milvus::plan::PlanNode>
BinaryRangePlan(FieldId field_id,
                DataType data_type,
                int64_t lower,
                int64_t upper) {
    proto::plan::GenericValue lower_value;
    lower_value.set_int64_val(lower);
    proto::plan::GenericValue upper_value;
    upper_value.set_int64_val(upper);
    auto expr = std::make_shared<expr::BinaryRangeFilterExpr>(
        expr::ColumnInfo(field_id, data_type),
        lower_value,
        upper_value,
        /*lower_inclusive=*/true,
        /*upper_inclusive=*/true);
    return std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
}

std::shared_ptr<milvus::plan::PlanNode>
BinaryArithPlan(FieldId field_id,
                proto::plan::OpType op,
                proto::plan::ArithOpType arithmetic,
                int64_t value,
                int64_t right_operand) {
    proto::plan::GenericValue value_arg;
    value_arg.set_int64_val(value);
    proto::plan::GenericValue right_arg;
    right_arg.set_int64_val(right_operand);
    auto expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        expr::ColumnInfo(field_id, DataType::INT64),
        op,
        arithmetic,
        value_arg,
        right_arg);
    return std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
}

ScanTraffic
RunByOffsetsWithStorageUsage(
    const std::shared_ptr<milvus::plan::PlanNode>& plan,
    const milvus::segcore::SegmentInternalInterface* segment,
    int64_t active_count,
    milvus::exec::OffsetVector& offsets) {
    auto filter = std::dynamic_pointer_cast<milvus::plan::FilterBitsNode>(plan);
    AssertInfo(filter != nullptr, "expected FilterBitsNode");
    std::vector<milvus::expr::TypedExprPtr> filters{filter->filter()};

    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, active_count, MAX_TIMESTAMP);
    milvus::OpContext op_context;
    query_context->set_op_context(&op_context);
    auto exec_context =
        std::make_unique<milvus::exec::ExecContext>(query_context.get());
    auto expressions =
        std::make_unique<milvus::exec::ExprSet>(filters, exec_context.get());

    std::vector<VectorPtr> results;
    milvus::exec::EvalCtx eval_context(exec_context.get(), &offsets);
    expressions->Eval(0, 1, true, eval_context, results);
    auto column = milvus::query::GetColumnVectorForTest(results[0]);
    BitsetTypeView selected(column->GetRawData(), column->size());
    return {static_cast<int64_t>(selected.count()),
            op_context.storage_usage.scanned_total_bytes.load()};
}
}  // namespace

// Correctness: run real UnaryRange filters end-to-end and compare against the
// exact expected counts. A materialization that dropped rows (mis-alignment,
// VARCHAR use-after-free, wrong metric) would make a count too low.
TEST(SkipIndexPr51441, StorageV2SkipQueryResultsCorrect) {
    // Large target: without the force many row groups pack into few cells;
    // with the flag ON the force makes 1 rg/cell and many cells.
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    StorageV2CellTargetGuard cell_target_guard(256 * 1024 * 1024);
    FieldId val_fid, pk_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid);
    const std::string root = TestLocalPath + "skip_pr51441_query_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 4 * 1024 * 1024);

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    const int64_t num_cells = segment->num_chunk_data(val_fid);

    auto run_count = [&](proto::plan::OpType op, int64_t threshold) -> int64_t {
        proto::plan::GenericValue value;
        value.set_int64_val(threshold);
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, milvus::DataType::INT64), op, value);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final =
            query::ExecuteQueryExpr(plan, segment.get(), N, MAX_TIMESTAMP);
        return static_cast<int64_t>(final.count());
    };
    // val holds 0..N-1: #>T = N-1-T, #<T = T, #==T = 1.
    for (int64_t T :
         {int64_t(5000), int64_t(20000), int64_t(30000), int64_t(37777)}) {
        EXPECT_EQ(run_count(proto::plan::OpType::GreaterThan, T), N - 1 - T)
            << "val > " << T << " (cells=" << num_cells << ")";
        EXPECT_EQ(run_count(proto::plan::OpType::LessThan, T), T)
            << "val < " << T;
        EXPECT_EQ(run_count(proto::plan::OpType::Equal, T), int64_t(1))
            << "val == " << T;
    }
    EXPECT_GT(num_cells, 1) << "force 1 rg/cell should yield many cells";

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

// Skip effect: flag ON prunes lower cells (but never a cell holding a match);
// flag OFF prunes nothing (storage-v2 scalar columns get no index).
TEST(SkipIndexPr51441, StorageV2CellPruneByFlag) {
    ParquetStatsSkipIndexGuard skip_index_guard(false);
    StorageV2CellTargetGuard cell_target_guard(64 * 1024);
    FieldId val_fid, pk_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid);
    const std::string root = TestLocalPath + "skip_pr51441_prune_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 16 * 1024 * 1024);
    const int64_t threshold = N - 10000;  // 30000; only the top batch matches

    auto build_and_count = [&](bool flag) -> std::pair<int64_t, int64_t> {
        skip_index_guard.Set(flag);
        auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
        const int64_t cells = segment->num_chunk_data(val_fid);
        auto skip = segment->GetFieldSkipMetrics(val_fid);
        int64_t skipped = 0;
        for (int64_t c = 0; c < cells; ++c) {
            if (skip.CanSkipUnaryRange<int64_t>(
                    c, OpType::GreaterThan, threshold)) {
                ++skipped;
            }
        }
        return {skipped, cells};
    };
    auto [skipped_on, cells_on] = build_and_count(true);
    auto [skipped_off, cells_off] = build_and_count(false);

    ASSERT_GT(cells_on, 1) << "need multiple cells to measure pruning";
    EXPECT_GT(skipped_on, 0);
    EXPECT_LT(skipped_on, cells_on);  // never prune a cell that holds a match
    EXPECT_EQ(skipped_off, 0);

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

TEST(SkipIndexPr51441, StorageV2PackingFollowsFlagRegardlessOfFooterMetrics) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    StorageV2CellTargetGuard cell_target_guard(256 * 1024 * 1024);
    FieldId val_fid, pk_fid, payload_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid, &payload_fid, true);
    const std::string root = TestLocalPath + "skip_pr51441_packing_metrics_v2";
    for (bool all_null : {false, true}) {
        SCOPED_TRACE(all_null);
        ::parquet::WriterProperties::Builder properties;
        if (all_null) {
            // The packed writer copies global writer properties, but Arrow
            // does not preserve per-column overrides in that copy. Keep the
            // null count while omitting the long payload's min/max bounds.
            properties.enable_statistics();
            properties.max_statistics_size(1);
        } else {
            properties.disable_statistics();
        }
        const auto rows = WriteSkipMeasureV2Parquet(schema,
                                                    pk_fid,
                                                    root,
                                                    4 * 1024 * 1024,
                                                    properties.build(),
                                                    all_null);
        auto metadata = LoadGroupChunkMetadata({root + "/0/10000.parquet"},
                                               {{val_fid, DataType::INT64}},
                                               "packing_regression");
        const auto row_groups = metadata.row_group_meta_list.at(0).size();
        ASSERT_GT(row_groups, 1);
        for (const auto& metric :
             metadata.skip_metrics_by_field.at(val_fid.get())) {
            EXPECT_FALSE(metric->HasUsableStats());
            EXPECT_EQ(metric->GetNullState() ==
                          index::FieldChunkMetrics::NullState::AllNulls,
                      all_null);
        }

        for (bool force : {false, true}) {
            SCOPED_TRACE(force);
            skip_index_guard.Set(force);
            auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, rows, root);
            EXPECT_EQ(segment->num_chunk_data(val_fid), force ? row_groups : 1);
            auto view = segment->GetFieldSkipMetrics(val_fid);
            EXPECT_EQ(view.HasMetrics(), force && all_null);
            EXPECT_EQ(
                view.CanSkipUnaryRange<int64_t>(0, OpType::GreaterThan, 0),
                force && all_null);
            // Layout is forced even for fields without statistics, but they
            // must not acquire useless filters.
            EXPECT_FALSE(
                segment->GetFieldSkipMetrics(payload_fid).HasMetrics());
            auto plan = UnaryRangePlan(val_fid, OpType::GreaterThan, 0);
            auto result = query::ExecuteQueryExpr(
                plan, segment.get(), rows, MAX_TIMESTAMP);
            const auto expected =
                all_null ? 0
                         : rows - (rows + kSkipMeasureNullEvery - 1) /
                                      kSkipMeasureNullEvery;
            EXPECT_EQ(result.count(), expected);
        }
    }
    (void)milvus::segcore::GetDefaultArrowFileSystem()->DeleteDir(root);
}

TEST(SkipIndexPr51441, StorageV2VarcharInPrunesOnExecutedPath) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    StorageUsageTrackingGuard tracking_guard;
    StorageV2CellTargetGuard cell_target_guard(64 * 1024);
    FieldId val_fid, pk_fid, payload_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid, &payload_fid);
    const std::string root = TestLocalPath + "skip_pr51441_varchar_in_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 16 * 1024 * 1024);

    auto make_plan = [&](const std::vector<std::string>& strings) {
        std::vector<proto::plan::GenericValue> values;
        values.reserve(strings.size());
        for (const auto& string : strings) {
            proto::plan::GenericValue value;
            value.set_string_val(string);
            values.push_back(std::move(value));
        }
        auto expr = std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(payload_fid, DataType::VARCHAR), values);
        return std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                      expr);
    };

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    ASSERT_GT(segment->num_chunk_data(payload_fid), 1);

    const std::vector<std::string> wanted = {SkipMeasurePayloadAt(N - 5000),
                                             SkipMeasurePayloadAt(N - 3000)};
    auto hash_values = wanted;
    hash_values.insert(hash_values.end(),
                       {"", "x", "y", std::string(128, 'z')});
    for (bool driver_prefetch : {false, true}) {
        DriverPrefetchGuard prefetch_guard(driver_prefetch);
        for (const auto& values : {wanted, hash_values}) {
            // Exercise both small-list and hash-set evaluation. The local
            // GenericValues in make_plan are gone before prefetch/scan start;
            // borrowed skip strings must be backed by the retained expression.
            auto matching =
                RunWithStorageUsage(make_plan(values), segment.get(), N);
            EXPECT_EQ(matching.count, static_cast<int64_t>(wanted.size()));
        }

        // All stored maxima start with a digit. The long query literal is
        // outside every range and must not cause a prefetch or scan read.
        std::vector<std::string> outside_values;
        for (int i = 0; i < 1024; ++i) {
            outside_values.push_back(std::string(128, 'z') + std::to_string(i));
        }
        for (const auto& values :
             {std::vector<std::string>{std::string(128, 'z')},
              outside_values}) {
            auto all_pruned =
                RunWithStorageUsage(make_plan(values), segment.get(), N);
            EXPECT_EQ(all_pruned.count, 0);
            EXPECT_EQ(all_pruned.total_bytes, 0)
                << "driver prefetch=" << driver_prefetch;
        }
    }

    // Unsorted and repeated offsets cross pruned and matching cells. Reuse the
    // same IN parameters without changing candidate order or multiplicity.
    exec::OffsetVector offsets{static_cast<int32_t>(N - 3000),
                               1,
                               static_cast<int32_t>(N - 5000),
                               2,
                               static_cast<int32_t>(N - 3000)};
    EXPECT_EQ(RunByOffsetsWithStorageUsage(
                  make_plan(wanted), segment.get(), N, offsets)
                  .count,
              3);

    skip_index_guard.Set(false);
    auto without_skip = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    for (bool driver_prefetch : {false, true}) {
        DriverPrefetchGuard prefetch_guard(driver_prefetch);
        EXPECT_EQ(
            RunWithStorageUsage(make_plan(hash_values), without_skip.get(), N)
                .count,
            static_cast<int64_t>(wanted.size()));
    }

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

TEST(SkipIndexPr51441, StorageV2OneSidedVarcharFooterStatsFailOpen) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    FieldId val_fid, pk_fid, payload_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid, &payload_fid);
    const std::string root =
        TestLocalPath + "skip_pr51441_one_sided_varchar_v2";
    const int64_t N = WriteOneSidedVarcharStatsV2Parquet(schema, pk_fid, root);

    // Exercise the real Arrow writer/reader boundary.  Arrow's default 4 KiB
    // statistics cap drops only the 4097-byte maximum while retaining "a".
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto reader_result =
        milvus_storage::FileRowGroupReader::Make(fs, root + "/0/10000.parquet");
    ASSERT_TRUE(reader_result.ok()) << reader_result.status().ToString();
    auto reader = reader_result.ValueOrDie();
    auto file_metadata = reader->file_metadata();
    auto field_mapping = file_metadata->GetFieldIDMapping();
    auto parquet_metadata = file_metadata->GetParquetMetadata();
    ASSERT_EQ(parquet_metadata->num_row_groups(), 1);
    auto column_chunk = parquet_metadata->RowGroup(0)->ColumnChunk(
        field_mapping.at(payload_fid.get()).col_index);
    ASSERT_TRUE(column_chunk->is_stats_set());
    auto statistics = column_chunk->statistics();
    ASSERT_TRUE(statistics->HasMinMax());
    EXPECT_EQ(statistics->EncodeMin(), "a");
    EXPECT_TRUE(statistics->EncodeMax().empty());
    ASSERT_TRUE(reader->Close().ok());

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    ASSERT_EQ(segment->num_chunk_data(payload_fid), 1);
    EXPECT_FALSE(segment->GetFieldSkipMetrics(payload_fid)
                     .CanSkipUnaryRange<std::string>(0, OpType::Equal, "a"));

    proto::plan::GenericValue value;
    value.set_string_val("a");
    auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(payload_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        value);
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    auto result =
        query::ExecuteQueryExpr(plan, segment.get(), N, MAX_TIMESTAMP);
    EXPECT_EQ(result.count(), 1);

    (void)fs->DeleteDir(root);
}

TEST(SkipIndexPr51441, PrunedCellsAreNotPrefetchedOrPinned) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    StorageUsageTrackingGuard tracking_guard;
    StorageV2CellTargetGuard cell_target_guard(64 * 1024);
    FieldId val_fid, pk_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid);
    const std::string root = TestLocalPath + "skip_pr51441_no_touch_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 16 * 1024 * 1024);

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    ASSERT_GT(segment->num_chunk_data(val_fid), 1);

    for (bool driver_prefetch : {false, true}) {
        DriverPrefetchGuard prefetch_guard(driver_prefetch);
        auto all_pruned = RunWithStorageUsage(
            UnaryRangePlan(val_fid, proto::plan::OpType::GreaterThan, N),
            segment.get(),
            N);
        auto full = RunWithStorageUsage(
            UnaryRangePlan(val_fid, proto::plan::OpType::GreaterThan, -1),
            segment.get(),
            N);
        EXPECT_EQ(all_pruned.count, 0);
        EXPECT_EQ(all_pruned.total_bytes, 0)
            << "driver prefetch=" << driver_prefetch;
        EXPECT_EQ(full.count, N);
        EXPECT_GT(full.total_bytes, 0);
    }

    // Iterative filtering supplies offsets and reaches ProcessDataByOffsets.
    // Spread candidates over every part of the segment so pre-fix code must
    // pin multiple cells before discovering they are all prunable.
    milvus::exec::OffsetVector offsets;
    for (int64_t row = 0; row < N; row += std::max<int64_t>(1, N / 500)) {
        offsets.push_back(static_cast<int32_t>(row));
    }
    {
        DriverPrefetchGuard prefetch_guard(false);
        auto all_pruned = RunByOffsetsWithStorageUsage(
            UnaryRangePlan(val_fid, proto::plan::OpType::GreaterThan, N),
            segment.get(),
            N,
            offsets);
        auto full = RunByOffsetsWithStorageUsage(
            UnaryRangePlan(val_fid, proto::plan::OpType::GreaterThan, -1),
            segment.get(),
            N,
            offsets);
        EXPECT_EQ(all_pruned.count, 0);
        EXPECT_EQ(all_pruned.total_bytes, 0);
        EXPECT_EQ(full.count, static_cast<int64_t>(offsets.size()));
        EXPECT_GT(full.total_bytes, 0);
    }

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

// A binary-range literal that does not fit the column's physical type must
// reach the same skip decision on the prefetch side as PreCheckOverflow<T>
// reaches on the scan side. A bound past the far end of T makes the range
// provably empty (the scan then reads nothing at all for a non-nullable
// column); a bound past the near end constrains nothing and the remaining
// bound must still prune. Before this was fixed, PrefetchRawData bailed out to
// the whole-field overload and pulled every cell in for both shapes.
TEST(SkipIndexPr51441, OutOfRangeBinaryRangePrefetchMatchesScan) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    StorageUsageTrackingGuard tracking_guard;
    StorageV2CellTargetGuard cell_target_guard(64 * 1024);
    FieldId val_fid, pk_fid;
    auto schema = MakeSkipMeasureSchema(val_fid,
                                        pk_fid,
                                        /*payload_fid=*/nullptr,
                                        /*nullable_val=*/false,
                                        DataType::INT32);
    const std::string root =
        TestLocalPath + "skip_pr51441_out_of_range_range_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 16 * 1024 * 1024);

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    ASSERT_GT(segment->num_chunk_data(val_fid), 1);

    constexpr int64_t kAboveInt32Max = 3000000000LL;
    constexpr int64_t kBelowInt32Min = -3000000000LL;

    for (bool driver_prefetch : {false, true}) {
        DriverPrefetchGuard prefetch_guard(driver_prefetch);

        // Lower bound above INT32_MAX: the range cannot contain any value of
        // the column's type, so nothing may be read.
        auto empty = RunWithStorageUsage(
            BinaryRangePlan(
                val_fid, DataType::INT32, kAboveInt32Max, kAboveInt32Max + 1),
            segment.get(),
            N);
        EXPECT_EQ(empty.count, 0);
        EXPECT_EQ(empty.total_bytes, 0)
            << "provably empty range still fetched cells; driver prefetch="
            << driver_prefetch;

        // Lower bound below INT32_MIN clamps away, leaving `val <= 5000`, which
        // the skip index must still use to prune the higher cells.
        auto clamped = RunWithStorageUsage(
            BinaryRangePlan(val_fid, DataType::INT32, kBelowInt32Min, 5000),
            segment.get(),
            N);
        auto full = RunWithStorageUsage(
            BinaryRangePlan(val_fid, DataType::INT32, kBelowInt32Min, N),
            segment.get(),
            N);
        EXPECT_EQ(clamped.count, 5001);
        EXPECT_EQ(full.count, N);
        EXPECT_GT(full.total_bytes, 0);
        EXPECT_LT(clamped.total_bytes, full.total_bytes)
            << "clamped bound lost its pruning; driver prefetch="
            << driver_prefetch;
    }

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

TEST(SkipIndexPr51441, ArithmeticPredicatesDoNotUseSkipIndex) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    StorageUsageTrackingGuard tracking_guard;
    StorageV2CellTargetGuard cell_target_guard(64 * 1024);
    FieldId val_fid, pk_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid);
    const std::string root = TestLocalPath + "skip_pr51441_arithmetic_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 16 * 1024 * 1024);

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    ASSERT_GT(segment->num_chunk_data(val_fid), 1);

    for (bool driver_prefetch : {false, true}) {
        DriverPrefetchGuard prefetch_guard(driver_prefetch);
        auto no_match = RunWithStorageUsage(
            BinaryArithPlan(val_fid,
                            proto::plan::OpType::GreaterThan,
                            proto::plan::ArithOpType::Add,
                            N,
                            1),
            segment.get(),
            N);
        auto full = RunWithStorageUsage(
            BinaryArithPlan(val_fid,
                            proto::plan::OpType::GreaterThan,
                            proto::plan::ArithOpType::Add,
                            0,
                            1),
            segment.get(),
            N);
        EXPECT_EQ(no_match.count, 0);
        EXPECT_EQ(full.count, N);
        EXPECT_GT(full.total_bytes, 0);
        EXPECT_EQ(no_match.total_bytes, full.total_bytes)
            << "arithmetic predicate still pruned chunks; driver prefetch="
            << driver_prefetch;
    }

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

TEST(SkipIndexPr51441, NullableSkippedCellsPreserveNotSemantics) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    DriverPrefetchGuard prefetch_guard(false);
    StorageV2CellTargetGuard cell_target_guard(64 * 1024);
    FieldId val_fid, pk_fid;
    auto schema = MakeSkipMeasureSchema(
        val_fid, pk_fid, /*payload_fid=*/nullptr, /*nullable_val=*/true);
    const std::string root = TestLocalPath + "skip_pr51441_nullable_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 16 * 1024 * 1024);
    const int64_t threshold = N - 10000;

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    ASSERT_GT(segment->num_chunk_data(val_fid), 1);

    auto skip_index = segment->GetFieldSkipMetrics(val_fid);
    int64_t skipped_cells = 0;
    for (int64_t cell_id = 0; cell_id < segment->num_chunk_data(val_fid);
         ++cell_id) {
        if (skip_index.CanSkipUnaryRange<int64_t>(
                cell_id, OpType::GreaterThan, threshold)) {
            ++skipped_cells;
        }
    }
    EXPECT_GT(skipped_cells, 0);
    EXPECT_LT(skipped_cells, segment->num_chunk_data(val_fid));

    int64_t expected_greater = 0;
    int64_t expected_not = 0;
    for (int64_t value = 0; value < N; ++value) {
        if (value % kSkipMeasureNullEvery == 0) {
            continue;
        }
        if (value > threshold) {
            ++expected_greater;
        } else {
            ++expected_not;
        }
    }

    auto greater_plan =
        UnaryRangePlan(val_fid, proto::plan::OpType::GreaterThan, threshold);
    auto greater =
        query::ExecuteQueryExpr(greater_plan, segment.get(), N, MAX_TIMESTAMP);
    EXPECT_EQ(static_cast<int64_t>(greater.count()), expected_greater);

    proto::plan::GenericValue value;
    value.set_int64_val(threshold);
    auto inner = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(val_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        value);
    auto logical_not = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, inner);
    auto not_plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           logical_not);
    auto not_result =
        query::ExecuteQueryExpr(not_plan, segment.get(), N, MAX_TIMESTAMP);
    EXPECT_EQ(static_cast<int64_t>(not_result.count()), expected_not)
        << "NOT must not turn NULL rows in a skipped cell into matches";

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

// Regression for https://github.com/milvus-io/milvus/issues/46053, re-based on
// the storage-v2 footer-statistics path. When SkipIndex prunes a cell the scan
// must still advance its per-batch cursor; otherwise the active-row bitmap it
// hands to the next predicate of the conjunction is shifted and a matching row
// is silently dropped. The original coverage drove pruning through the Storage
// V1 lazy-compute skip index, which no longer exists (see the design doc), so
// it is expressed here through footer statistics instead.
TEST(SkipIndexPr51441, ConjunctBitmapInputStaysAlignedAcrossPrunedCells) {
    ParquetStatsSkipIndexGuard skip_index_guard(true);
    DriverPrefetchGuard prefetch_guard(false);
    StorageUsageTrackingGuard tracking_guard;
    StorageV2CellTargetGuard cell_target_guard(64 * 1024);
    FieldId val_fid, pk_fid, payload_fid;
    auto schema = MakeSkipMeasureSchema(val_fid, pk_fid, &payload_fid);
    const std::string root = TestLocalPath + "skip_pr51441_conjunct_cursor_v2";
    const int64_t N =
        WriteSkipMeasureV2Parquet(schema, pk_fid, root, 16 * 1024 * 1024);
    const int64_t threshold = N - 10000;

    auto segment = LoadSkipMeasureV2Segment(schema, pk_fid, N, root);
    ASSERT_GT(segment->num_chunk_data(val_fid), 1);

    auto skip_index = segment->GetFieldSkipMetrics(val_fid);
    int64_t pruned_cells = 0;
    for (int64_t cell = 0; cell < segment->num_chunk_data(val_fid); ++cell) {
        if (skip_index.CanSkipUnaryRange<int64_t>(
                cell, OpType::GreaterThan, threshold)) {
            ++pruned_cells;
        }
    }
    ASSERT_GT(pruned_cells, 0) << "the range leaf must actually prune cells";

    // `val > threshold` prunes every cell below the threshold and produces the
    // active-row bitmap that the payload equality leaf then consumes. Build a
    // conjunction over an arbitrary range threshold so the same plan can be run
    // once with a pruning threshold and once with a non-pruning one.
    auto make_conjunct_plan = [&](int64_t range_threshold, int64_t target_row) {
        proto::plan::GenericValue threshold_value;
        threshold_value.set_int64_val(range_threshold);
        auto range = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(val_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            threshold_value);

        proto::plan::GenericValue payload_value;
        payload_value.set_string_val(SkipMeasurePayloadAt(target_row));
        auto match = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(payload_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            payload_value);

        auto and_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, range, match);
        return std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                      and_expr);
    };

    // A row above the threshold survives both leaves ...
    auto above = RunWithStorageUsage(
        make_conjunct_plan(threshold, N - 5000), segment.get(), N);
    EXPECT_EQ(above.count, 1) << "a matching row was lost across a pruned cell";
    // ... and one inside the pruned range is correctly excluded.
    EXPECT_EQ(RunWithStorageUsage(
                  make_conjunct_plan(threshold, 1000), segment.get(), N)
                  .count,
              0);

    // Pin the reorder order behaviorally: ReorderConjunctExpr schedules the
    // numeric range leaf before the VARCHAR equality leaf (Expr.cpp:884), and
    // val + payload share a column group, so the range leaf's footer stats prune
    // the bloated payload cells BEFORE the equality leaf materializes them.
    // Compare the pruning conjunction against the same conjunction with a
    // non-pruning threshold (`val > -1` matches every cell): the pruning plan
    // must read strictly fewer bytes. If the range leaf no longer ran first and
    // pruned first, the payload column would be read for every cell and the
    // byte counts would converge.
    auto full =
        RunWithStorageUsage(make_conjunct_plan(-1, N - 5000), segment.get(), N);
    EXPECT_EQ(full.count, 1);
    EXPECT_GT(full.total_bytes, 0);
    EXPECT_LT(above.total_bytes, full.total_bytes)
        << "the numeric range leaf did not prune payload cells before the "
           "string leaf materialized them (reorder order regressed?)";

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    (void)fs->DeleteDir(root);
}

// Driver prefetch (off by default) through the real search path: Search ->
// ExecPlanNodeVisitor -> Task/Driver, on a manifest segment whose raw vectors
// are loaded lazily and are cold before the first query. With prefetch on,
// MvccNode prefetches the timestamp column and VectorSearchNode the raw
// vectors (no vector index is loaded) on the prefetch pool. The query
// timestamp hides later inserts and one of two deletes, so MvccNode changes
// the result, and the result must be the same with and without prefetch.
TEST_P(TestLazyManifest, DriverPrefetchSearchMatchesNoPrefetch) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.vectorFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    constexpr int64_t kNumRows = 1000;
    constexpr int64_t kDim = 4;
    constexpr Timestamp kQueryTs = 601;
    auto schema = GenChunkedSegmentTestSchema(GetParam());
    auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, kDim, knowhere::metric::L2);
    const auto base_path =
        UniqueManifestTestPath(std::string("driver_prefetch_search_") +
                               (GetParam() ? "varchar" : "int64"));
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, base_path);
    milvus::test::V3SegmentTestData test_data(
        schema,
        1,
        kNumRows,
        kDim,
        TestLocalPath,
        base_path,
        LazyManifestTestGroupPattern(schema));
    auto segment = CreateV3ManifestSegment(
        test_data, 3196 + (GetParam() ? 100 : 0), 0, schema);

    // Row i has the insert timestamp i and int64 value i; delete the rows
    // [0, 100) before the query timestamp and [100, 150) after it.
    auto dataset = DataGen(schema, kNumRows, 42);
    const auto pk_fid = schema->get_primary_field_id().value();
    auto delete_rows = [&](int64_t begin, int64_t end, Timestamp timestamp) {
        auto ids = std::make_unique<IdArray>();
        if (GetParam()) {
            auto pks = dataset.get_col<std::string>(pk_fid);
            for (int64_t row = begin; row < end; ++row) {
                ids->mutable_str_id()->add_data(pks[row]);
            }
        } else {
            auto pks = dataset.get_col<int64_t>(pk_fid);
            for (int64_t row = begin; row < end; ++row) {
                ids->mutable_int_id()->add_data(pks[row]);
            }
        }
        std::vector<Timestamp> timestamps(end - begin, timestamp);
        LoadDeletedRecordInfo info = {
            timestamps.data(), ids.get(), end - begin};
        segment->LoadDeletedRecord(info);
    };
    delete_rows(0, 100, 300);
    delete_rows(100, 150, 900);

    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    ASSERT_EQ(runtime->fields.count(TimestampFieldID), 1);
    auto vector_column =
        std::dynamic_pointer_cast<ProxyChunkColumn>(runtime->fields.at(vec));
    ASSERT_NE(vector_column, nullptr);
    ASSERT_TRUE(vector_column->IsLazy());
    ASSERT_FALSE(vector_column->IsMaterialized());
    auto timestamps = std::make_shared<PrefetchWorkerRecordingColumn>(
        runtime->GetChunkColumn(TimestampFieldID));
    auto vectors =
        std::make_shared<PrefetchWorkerRecordingColumn>(vector_column);
    runtime->fields.insert_or_assign(TimestampFieldID, timestamps);
    runtime->fields.insert_or_assign(vec, vectors);
    sealed->TestPublishRuntimeResourceState(std::move(runtime));

    ScopedSchemaHandle handle(*schema);
    auto plan_bytes =
        handle.ParseSearch("int64 % 2 == 0", "vec", kNumRows, "L2");
    auto plan = query::CreateSearchPlanByExpr(
        schema, plan_bytes.data(), plan_bytes.size());
    auto ph_group_raw = CreatePlaceholderGroup(1, kDim, 1024);
    auto ph_group = query::ParsePlaceholderGroup(
        plan.get(), ph_group_raw.SerializeAsString());
    auto search = [&](bool driver_prefetch) {
        DriverPrefetchGuard prefetch_guard(driver_prefetch);
        return segment->Search(plan.get(), ph_group.get(), kQueryTs);
    };
    std::set<int64_t> expected;
    for (int64_t row = 100; row < kQueryTs; row += 2) {
        expected.insert(row);
    }
    auto hits = [](const SearchResult& result) {
        std::set<int64_t> rows;
        for (auto offset : result.seg_offsets_) {
            if (offset != INVALID_SEG_OFFSET) {
                rows.insert(offset);
            }
        }
        return rows;
    };
    auto all_chunks = [](const ChunkStorage& column) {
        std::set<int64_t> ids;
        for (int64_t id = 0; id < column.num_chunks(); ++id) {
            ids.insert(id);
        }
        return ids;
    };

    // Search with prefetch first: the vectors are still cold, so the prefetch
    // has real loading to do. A failing prefetch fails this search only; the
    // search without prefetch below still runs.
    std::unique_ptr<SearchResult> with_prefetch;
    EXPECT_NO_THROW(with_prefetch = search(true));
    const auto timestamp_requests = timestamps->WorkerRequests();
    const auto vector_requests = vectors->WorkerRequests();

    auto without_prefetch = search(false);
    ASSERT_NE(without_prefetch, nullptr);
    EXPECT_EQ(hits(*without_prefetch), expected);
    EXPECT_EQ(timestamps->WorkerRequests(), timestamp_requests);
    EXPECT_EQ(vectors->WorkerRequests(), vector_requests);

    ASSERT_NE(with_prefetch, nullptr);
    EXPECT_EQ(with_prefetch->seg_offsets_, without_prefetch->seg_offsets_);
    EXPECT_EQ(with_prefetch->distances_, without_prefetch->distances_);
    // Both operators requested every chunk of their column on the pool.
    EXPECT_GE(timestamp_requests, 1);
    EXPECT_EQ(timestamps->WorkerChunkIds(), all_chunks(*timestamps));
    EXPECT_GE(vector_requests, 1);
    EXPECT_EQ(vectors->WorkerChunkIds(), all_chunks(*vectors));
}

namespace {

// A 2.6.0/2.6.1 StorageV2 segment: every column in column group 0 and no
// FieldBinlog.child_fields, so the loader learns the stored fields only from
// the packed file footer. items[source] is a nullable struct sub-field with
// row 1 null and rows 0, 2, 3 holding two elements each.
struct LegacyStructSegmentFiles {
    SchemaPtr old_schema;
    SchemaPtr new_schema;
    FieldId pk;
    FieldId source;
    FieldId added;
    std::string root;
    std::string path;
    int64_t rows = 4;
    std::vector<std::vector<int32_t>> source_values;

    proto::segcore::SegmentLoadInfo
    LoadInfo() const {
        proto::segcore::SegmentLoadInfo info;
        info.set_segmentid(1);
        info.set_collectionid(1);
        info.set_partitionid(1);
        info.set_num_of_rows(rows);
        info.set_storageversion(2);
        auto* group = info.add_binlog_paths();
        group->set_fieldid(0);
        auto* log = group->add_binlogs();
        log->set_log_path(path);
        log->set_entries_num(rows);
        log->set_memory_size(1024);
        return info;
    }
};

SchemaPtr
MakeLegacyStructSchema(FieldId pk,
                       FieldId source,
                       std::optional<FieldId> added,
                       int64_t version) {
    auto schema = std::make_shared<Schema>();
    schema->set_schema_version(version);
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->AddField(FieldName("pk"), pk, DataType::INT64, false, std::nullopt);
    schema->set_primary_field_id(pk);
    schema->AddField(FieldName("items[source]"),
                     source,
                     DataType::ARRAY,
                     DataType::INT32,
                     true,
                     false);
    if (added.has_value()) {
        schema->AddField(FieldName("items[added]"),
                         *added,
                         DataType::ARRAY,
                         DataType::INT32,
                         true,
                         true);
    }
    return schema;
}

LegacyStructSegmentFiles
WriteLegacyStructSegment(const std::string& name) {
    LegacyStructSegmentFiles files;
    files.pk = FieldId(START_USER_FIELDID);
    files.source = FieldId(START_USER_FIELDID + 1);
    files.added = FieldId(START_USER_FIELDID + 2);
    files.old_schema =
        MakeLegacyStructSchema(files.pk, files.source, std::nullopt, 1);
    files.new_schema =
        MakeLegacyStructSchema(files.pk, files.source, files.added, 2);
    files.source_values = {{1, 2}, {}, {5, 6}, {7, 8}};

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    files.root = UniqueManifestTestPath(name);
    files.path = files.root + "/0/1.parquet";
    EXPECT_TRUE(fs->CreateDir(files.root + "/0").ok());

    auto arrow_schema = files.old_schema->ConvertToArrowSchema();
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (const auto& field : arrow_schema->fields()) {
        auto field_id =
            FieldId(std::stoll(field->metadata()
                                   ->Get(milvus_storage::ARROW_FIELD_ID_KEY)
                                   .ValueOrDie()));
        if (field_id != files.source) {
            arrow::Int64Builder builder;
            for (int64_t row = 0; row < files.rows; ++row) {
                EXPECT_TRUE(builder.Append(row).ok());
            }
            arrays.push_back(builder.Finish().ValueOrDie());
            continue;
        }
        // 2.6.0/2.6.1 store an Array as a serialized ScalarField per row.
        arrow::BinaryBuilder builder;
        for (int64_t row = 0; row < files.rows; ++row) {
            if (row == 1) {
                EXPECT_TRUE(builder.AppendNull().ok());
                continue;
            }
            proto::schema::ScalarField value;
            for (auto element : files.source_values[row]) {
                value.mutable_int_data()->add_data(element);
            }
            EXPECT_TRUE(builder.Append(value.SerializeAsString()).ok());
        }
        arrays.push_back(builder.Finish().ValueOrDie());
    }

    std::vector<std::string> paths{files.path};
    std::vector<std::vector<int>> column_groups{{0, 1, 2, 3}};
    auto storage_config = milvus_storage::StorageConfig();
    auto writer = milvus_storage::PackedRecordBatchWriter::Make(
                      fs,
                      paths,
                      arrow_schema,
                      storage_config,
                      column_groups,
                      16 * 1024 * 1024,
                      ::parquet::default_writer_properties())
                      .ValueOrDie();
    EXPECT_TRUE(
        writer
            ->Write(arrow::RecordBatch::Make(arrow_schema, files.rows, arrays))
            .ok());
    EXPECT_TRUE(writer->Close().ok());
    return files;
}

void
ExpectLegacyStructRows(SegmentSealed* segment,
                       const LegacyStructSegmentFiles& files) {
    std::vector<int64_t> row_ids(files.rows);
    std::iota(row_ids.begin(), row_ids.end(), 0);
    milvus::OpContext op_ctx;

    auto source = segment->bulk_subscript(
        &op_ctx, files.source, row_ids.data(), files.rows);
    const auto& source_validity = GetFieldDataRowValidData(*source);
    ASSERT_EQ(source_validity.size(), files.rows);
    for (int64_t row = 0; row < files.rows; ++row) {
        EXPECT_EQ(source_validity[row], row != 1) << "row " << row;
        const auto& values =
            source->scalars().array_data().data(row).int_data().data();
        EXPECT_EQ(std::vector<int32_t>(values.begin(), values.end()),
                  files.source_values[row])
            << "row " << row;
    }

    auto added = segment->bulk_subscript(
        &op_ctx, files.added, row_ids.data(), files.rows);
    const auto& added_validity = GetFieldDataRowValidData(*added);
    ASSERT_EQ(added_validity.size(), files.rows);
    ASSERT_EQ(added->scalars().array_data().data_size(), files.rows);
    for (int64_t row = 0; row < files.rows; ++row) {
        // A null struct row stays a null row; every other row gets one null
        // element per element of its stored sibling.
        EXPECT_EQ(added_validity[row], row != 1) << "row " << row;
        const auto& row_data = added->scalars().array_data().data(row);
        EXPECT_EQ(row_data.valid_data_size(),
                  static_cast<int>(files.source_values[row].size()))
            << "row " << row;
        for (bool valid : row_data.valid_data()) {
            EXPECT_FALSE(valid) << "row " << row;
        }
    }

    for (auto field_id : {files.source, files.added}) {
        auto offsets = segment->GetStructElementOffsets(field_id);
        ASSERT_NE(offsets, nullptr);
        EXPECT_EQ(offsets->GetTotalElementCount(), 6);
    }
}

std::unique_ptr<SegmentSealed>
LoadLegacyStructSegment(const SchemaPtr& schema,
                        proto::segcore::SegmentLoadInfo info) {
    auto segment = segcore::CreateSealedSegment(
        schema, nullptr, 1, segcore::SegcoreConfig::default_config(), false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    EXPECT_NE(sealed, nullptr);
    sealed->SetLoadInfo(std::move(info));
    milvus::OpContext op_ctx;
    milvus::tracer::TraceContext trace_ctx;
    sealed->Load(trace_ctx, &op_ctx);
    return segment;
}

class FailingOpenFileSystem : public arrow::fs::internal::MockFileSystem {
 public:
    explicit FailingOpenFileSystem(arrow::Status status)
        : MockFileSystem(arrow::fs::TimePoint{}), status_(std::move(status)) {
    }

    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const std::string&) override {
        return status_;
    }

 private:
    arrow::Status status_;
};

ErrorCode
FooterReadErrorCode(const milvus_storage::ArrowFileSystemPtr& fs,
                    const std::string& path) {
    try {
        storage::GetPackedFileColumnFieldIDs(fs, path);
    } catch (const SegcoreError& e) {
        return e.get_error_code();
    }
    return ErrorCode::Success;
}

}  // namespace

// A segment written by 2.6.0/2.6.1 has no child_fields. Loading it with a
// schema that added an element-nullable struct sub-field must keep the stored
// sub-field and give the new one N null elements per row (a null struct row
// stays null), both on a direct load and on a schema-only reopen.
TEST(ChunkedSegmentSealedStorageV2,
     LegacyGroupWithoutChildFieldsBackfillsAddedStructChild) {
    auto files = WriteLegacyStructSegment("legacy_struct_child");
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto cleanup = folly::makeGuard([&] { (void)fs->DeleteDir(files.root); });

    EXPECT_EQ(storage::GetPackedFileColumnFieldIDs(fs, files.path),
              (std::vector<int64_t>{RowFieldID.get(),
                                    TimestampFieldID.get(),
                                    files.pk.get(),
                                    files.source.get()}));

    {
        SCOPED_TRACE("load with the new schema");
        auto segment =
            LoadLegacyStructSegment(files.new_schema, files.LoadInfo());
        ExpectLegacyStructRows(segment.get(), files);
    }
    {
        SCOPED_TRACE("load with the old schema, then reopen");
        auto segment =
            LoadLegacyStructSegment(files.old_schema, files.LoadInfo());
        segment->Reopen(files.new_schema);
        ExpectLegacyStructRows(segment.get(), files);
        // Go re-sends the same legacy load info on later reopens.
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        milvus::OpContext op_ctx;
        sealed->Reopen(&op_ctx, files.LoadInfo());
        ExpectLegacyStructRows(segment.get(), files);
    }
}

TEST(ChunkedSegmentSealedStorageV2, PackedFooterFieldIDReadErrorsKeepClass) {
    // A transient object-storage failure stays the retriable 2045.
    auto transient =
        std::make_shared<FailingOpenFileSystem>(milvus_storage::MakeExtendError(
            milvus_storage::ExtendStatusCode::StorageTransientThrottling,
            "slow down"));
    EXPECT_EQ(FooterReadErrorCode(transient, "any/1.parquet"),
              ErrorCode::StorageTransientError);

    // A missing object is permanent, not an input error.
    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto root = UniqueManifestTestPath("packed_footer_errors");
    ASSERT_TRUE(fs->CreateDir(root).ok());
    auto cleanup = folly::makeGuard([&] { (void)fs->DeleteDir(root); });
    EXPECT_EQ(FooterReadErrorCode(fs, root + "/missing.parquet"),
              ErrorCode::ObjectNotExist);

    // A parquet file whose columns carry no field id is broken data.
    auto plain_schema =
        arrow::schema({arrow::field("c", arrow::int64(), false)});
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.Append(1).ok());
    auto table =
        arrow::Table::Make(plain_schema, {builder.Finish().ValueOrDie()});
    auto path = root + "/no_field_id.parquet";
    auto sink = fs->OpenOutputStream(path).ValueOrDie();
    ASSERT_TRUE(parquet::arrow::WriteTable(
                    *table, arrow::default_memory_pool(), sink, 1)
                    .ok());
    ASSERT_TRUE(sink->Close().ok());
    EXPECT_EQ(FooterReadErrorCode(fs, path), ErrorCode::DataFormatBroken);
}

// Regression: a PK whose rows straddle a chunk boundary of a sorted sealed
// segment must be found completely by pk == X (pk_range) and pk in [X]
// (search_ids / TermExpr). pk_lower_bound's chunk-level binary search stops at
// the first chunk whose [min,max] covers the pk, which is not necessarily the
// earliest chunk containing it, so rows in the previous chunk are missed.
TEST_P(TestChunkSegmentStorageV2, DupPkAcrossChunkBoundary) {
    bool pk_is_string = GetParam();
    ASSERT_TRUE(dup_pk_test);
    const int64_t expected = dup_end - dup_begin;
    auto pk_fid = fields.at("pk");
    auto pk_type =
        pk_is_string ? milvus::DataType::VARCHAR : milvus::DataType::INT64;

    // actual chunk layout of the pk column
    const int64_t num_chunk = segment->num_chunk(pk_fid);
    std::string layout;
    std::vector<int64_t> chunk_start(num_chunk + 1);
    for (int64_t c = 0; c < num_chunk; c++) {
        chunk_start[c] = segment->num_rows_until_chunk(pk_fid, c);
        layout += fmt::format("[c{} start={} rows={}]",
                              c,
                              chunk_start[c],
                              segment->chunk_size(pk_fid, c));
    }
    chunk_start[num_chunk] = RowCount();
    std::cout << "pk column chunks=" << num_chunk << " layout=" << layout
              << " dup_run=[" << dup_begin << "," << dup_end << ")"
              << std::endl;
    ASSERT_GE(num_chunk, 3) << layout;
    // the chunk the chunk-level binary search visits first
    const int64_t mid = (num_chunk - 1) / 2;
    ASSERT_GT(mid, 0) << layout;
    // the duplicated run must start before chunk `mid` and cover its first row,
    // so pk_lower_bound stops at chunk `mid` although earlier chunks hold the PK
    ASSERT_LT(dup_begin, chunk_start[mid]) << layout;
    ASSERT_GT(dup_end, chunk_start[mid]) << layout;

    PkType dup = pk_is_string ? PkType(string_data[dup_begin])
                              : PkType(int_pk_data[dup_begin]);
    const int64_t b = dup_end;  // first row after the run (distinct PKs)

    // 1. pk == X  (segment-level pk_range, used by UnaryExpr on sorted pk)
    {
        BitsetType bitset(RowCount(), false);
        BitsetTypeView view(bitset);
        segment->pk_range(nullptr, proto::plan::OpType::Equal, dup, view);
        EXPECT_EQ(expected, bitset.count())
            << "pk_range(Equal) missed rows of a PK run straddling a chunk "
               "boundary";
    }
    // 2. pk in [X]  (segment-level search_ids -> search_pks)
    {
        IdArray ids;
        if (pk_is_string) {
            ids.mutable_str_id()->add_data(std::get<std::string>(dup));
        } else {
            ids.mutable_int_id()->add_data(std::get<int64_t>(dup));
        }
        BitsetType bitset(RowCount(), false);
        segment->search_ids(bitset, ids);
        EXPECT_EQ(expected, bitset.count())
            << "search_ids missed rows of a PK run straddling a chunk boundary";
    }
    // 3. pk in [X, <another pk in chunk 2>]: two-pointer path with a 2nd key
    {
        IdArray ids;
        if (pk_is_string) {
            ids.mutable_str_id()->add_data(std::get<std::string>(dup));
            ids.mutable_str_id()->add_data(string_data[b + 10]);
        } else {
            ids.mutable_int_id()->add_data(std::get<int64_t>(dup));
            ids.mutable_int_id()->add_data(int_pk_data[b + 10]);
        }
        BitsetType bitset(RowCount(), false);
        segment->search_ids(bitset, ids);
        EXPECT_EQ(expected + 1, bitset.count())
            << "search_ids (2 keys) missed rows of a PK run straddling a chunk "
               "boundary";
    }
    // 4. expression path pk == X
    {
        proto::plan::GenericValue v;
        if (pk_is_string) {
            v.set_string_val(std::get<std::string>(dup));
        } else {
            v.set_int64_val(std::get<int64_t>(dup));
        }
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, pk_type), proto::plan::OpType::Equal, v);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final = query::ExecuteQueryExpr(
            plan, segment.get(), RowCount(), MAX_TIMESTAMP);
        EXPECT_EQ(expected, final.count())
            << "UnaryRangeFilterExpr(pk == X) missed straddling rows";
    }
    // 5. expression path pk in [X]
    {
        std::vector<proto::plan::GenericValue> vals(1);
        if (pk_is_string) {
            vals[0].set_string_val(std::get<std::string>(dup));
        } else {
            vals[0].set_int64_val(std::get<int64_t>(dup));
        }
        auto expr = std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(pk_fid, pk_type), vals);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final = query::ExecuteQueryExpr(
            plan, segment.get(), RowCount(), MAX_TIMESTAMP);
        EXPECT_EQ(expected, final.count())
            << "TermFilterExpr(pk in [X]) missed straddling rows";
    }
    // control: a PK fully inside chunk 2 is found
    {
        PkType single = pk_is_string ? PkType(string_data[b + 10])
                                     : PkType(int_pk_data[b + 10]);
        BitsetType bitset(RowCount(), false);
        BitsetTypeView view(bitset);
        segment->pk_range(nullptr, proto::plan::OpType::Equal, single, view);
        EXPECT_EQ(1, bitset.count());
    }
}

// Same layout as DupPkAcrossChunkBoundary; checks the four range branches of
// pk_range on a PK whose duplicates straddle a chunk boundary.
//   >= X : rows [dup_begin, N)      > X : rows [dup_end, N)
//   <= X : rows [0, dup_end)        < X : rows [0, dup_begin)
TEST_P(TestChunkSegmentStorageV2, DupPkAcrossChunkBoundaryRangeOps) {
    bool pk_is_string = GetParam();
    ASSERT_TRUE(dup_pk_test);
    auto pk_fid = fields.at("pk");
    auto pk_type =
        pk_is_string ? milvus::DataType::VARCHAR : milvus::DataType::INT64;
    const int64_t n = RowCount();
    PkType dup = pk_is_string ? PkType(string_data[dup_begin])
                              : PkType(int_pk_data[dup_begin]);
    proto::plan::GenericValue v;
    if (pk_is_string) {
        v.set_string_val(std::get<std::string>(dup));
    } else {
        v.set_int64_val(std::get<int64_t>(dup));
    }
    struct Case {
        proto::plan::OpType op;
        int64_t expected;
        const char* name;
    };
    const Case cases[] = {
        {proto::plan::OpType::GreaterEqual, n - dup_begin, ">="},
        {proto::plan::OpType::GreaterThan, n - dup_end, ">"},
        {proto::plan::OpType::LessEqual, dup_end, "<="},
        {proto::plan::OpType::LessThan, dup_begin, "<"},
    };
    for (const auto& c : cases) {
        BitsetType bitset(n, false);
        BitsetTypeView view(bitset);
        segment->pk_range(nullptr, c.op, dup, view);
        std::cout << "pk_range(" << c.name << ") count=" << bitset.count()
                  << " expected=" << c.expected << std::endl;
        EXPECT_EQ(c.expected, bitset.count()) << "pk_range " << c.name;

        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, pk_type), c.op, v);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final =
            query::ExecuteQueryExpr(plan, segment.get(), n, MAX_TIMESTAMP);
        EXPECT_EQ(c.expected, final.count())
            << "UnaryRangeFilterExpr(pk " << c.name << " X)";
    }
}

TEST(LazyManifest, OrdinaryStructAddedChildRequiresRefreshedManifest) {
    auto fs = GetDefaultArrowFileSystem();
    const auto path = UniqueManifestTestPath("ordinary_struct_reopen");
    StorageV2TempDirGuard guard(fs, path);
    ASSERT_TRUE(fs->CreateDir(path).ok());
    proto::schema::CollectionSchema source;
    source.set_external_source("s3://test-bucket/data");
    source.set_external_spec(R"({"format":"parquet"})");
    auto* pk = source.add_fields();
    pk->set_fieldid(100);
    pk->set_name(VIRTUAL_PK_FIELD_NAME);
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    auto* parent = source.add_struct_array_fields();
    parent->set_name("items");
    parent->set_external_field("physical");
    parent->set_fieldid(200);
    auto* first = parent->add_fields();
    first->set_fieldid(201);
    first->set_name("items[a]");
    first->set_external_field("physical[a]");
    first->set_data_type(proto::schema::DataType::Array);
    first->set_element_type(proto::schema::DataType::Int64);
    auto original_schema = Schema::ParseFrom(source);
    auto* added = parent->add_fields();
    added->CopyFrom(*first);
    added->set_name("items[b]");
    added->set_external_field("physical[b]");
    added->set_fieldid(202);
    added->set_element_nullable(true);
    auto marker = added->add_type_params();
    marker->set_key("__struct_sub_field_added__");
    marker->set_value("true");
    auto* added_vec = parent->add_fields();
    added_vec->set_fieldid(203);
    added_vec->set_name("items[vec]");
    added_vec->set_external_field("physical[vec]");
    added_vec->set_data_type(proto::schema::DataType::ArrayOfVector);
    added_vec->set_element_type(proto::schema::DataType::FloatVector);
    added_vec->set_element_nullable(true);
    auto vec_dim = added_vec->add_type_params();
    vec_dim->set_key("dim");
    vec_dim->set_value("2");
    auto vec_marker = added_vec->add_type_params();
    vec_marker->set_key("__struct_sub_field_added__");
    vec_marker->set_value("true");
    source.set_version(2);
    auto new_schema = Schema::ParseFrom(source);

    auto write_group = [&](const std::vector<std::string>& names,
                           bool include_vec) {
        arrow::ArrayVector values;
        std::vector<std::string> field_names = names;
        for (size_t i = 0; i < names.size(); ++i) {
            arrow::Int64Builder builder;
            EXPECT_TRUE(builder.Append(11 + i).ok());
            values.push_back(builder.Finish().ValueOrDie());
        }
        if (include_vec) {
            field_names.push_back("vec");
            arrow::FixedSizeBinaryBuilder vec_builder(
                arrow::fixed_size_binary(2 * sizeof(float)));
            const float vec[2] = {1.5f, 2.5f};
            EXPECT_TRUE(
                vec_builder.Append(reinterpret_cast<const uint8_t*>(vec)).ok());
            values.push_back(vec_builder.Finish().ValueOrDie());
        }
        auto items = arrow::StructArray::Make(values, field_names).ValueOrDie();
        auto table = arrow::Table::Make(
            arrow::schema({arrow::field("physical", items->type())}), {items});
        const auto file = path + "/" + field_names.back() +
                          (include_vec ? "_v" : "") + ".parquet";
        auto sink = fs->OpenOutputStream(file).ValueOrDie();
        EXPECT_TRUE(parquet::arrow::WriteTable(
                        *table, arrow::default_memory_pool(), sink, 1)
                        .ok());
        EXPECT_TRUE(sink->Close().ok());
        auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
        group->format = "parquet";
        group->columns = {"physical"};
        milvus_storage::api::ColumnGroupFile fragment;
        fragment.path = file;
        fragment.start_index = 0;
        fragment.end_index = 1;
        group->files.push_back(fragment);
        return group;
    };
    auto txn = milvus_storage::api::transaction::Transaction::Open(fs, path)
                   .ValueOrDie();
    txn->AddColumnGroup(write_group({"a"}, false));
    const auto initial = txn->Commit().ValueOrDie();
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(3198);
    info.set_collectionid(1);
    info.set_partitionid(1);
    info.set_num_of_rows(1);
    info.set_storageversion(STORAGE_V3);
    auto manifest_path = [&](int64_t version) {
        return nlohmann::json({{"base_path", path}, {"ver", version}}).dump();
    };
    info.set_manifest_path(manifest_path(initial));
    ChunkedSegmentSealedImpl segment(
        original_schema, nullptr, SegcoreConfig::default_config(), 3198);
    segment.SetLoadInfo(info);
    milvus::tracer::TraceContext trace_ctx;
    segment.Load(trace_ctx, nullptr);
    segment.Reopen(new_schema);
    ASSERT_TRUE(segment.HasFieldInLoadedManifest(FieldId(201)));
    ASSERT_FALSE(segment.HasFieldInLoadedManifest(FieldId(202)));
    ASSERT_FALSE(segment.HasFieldInLoadedManifest(FieldId(203)));
    auto before_refresh =
        segment.ToPublishedState(segment.CaptureReadSnapshot());
    auto expect_child = [&](int64_t id, int64_t expected) {
        int64_t offset = 0;
        auto result = segment.bulk_subscript(nullptr, FieldId(id), &offset, 1);
        const auto& rows = result->scalars().array_data();
        ASSERT_EQ(rows.data_size(), 1);
        const auto& values = rows.data(0).long_data();
        ASSERT_EQ(values.data_size(), 1);
        EXPECT_EQ(values.data(0), expected);
    };
    expect_child(201, 11);

    auto props =
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    storage::FieldDataMeta meta{1, 1, 3198, 202, *added};
    storage::FieldDataMeta vec_meta{1, 1, 3198, 203, *added_vec};
    try {
        storage::VisitFieldDataFromManifest(
            info.manifest_path(),
            props,
            meta,
            DataType::ARRAY,
            1,
            DataType::INT64,
            std::nullopt,
            [](FieldDataPtr) { return storage::VisitControl::Continue; });
        FAIL() << "indexed an unbound Struct child";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), FieldNotLoaded);
    }
    try {
        storage::VisitFieldDataFromManifest(
            info.manifest_path(),
            props,
            vec_meta,
            DataType::VECTOR_ARRAY,
            2,
            DataType::VECTOR_FLOAT,
            std::nullopt,
            [](FieldDataPtr) { return storage::VisitControl::Continue; });
        FAIL() << "indexed an unbound Struct vector child";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), FieldNotLoaded);
    }
    txn = milvus_storage::api::transaction::Transaction::Open(fs, path, initial)
              .ValueOrDie();
    txn->DropColumn("physical");
    txn->AddColumnGroup(write_group({"a", "b"}, true));
    milvus_storage::api::Statistics bindings;
    bindings.metadata = {{"201", "physical[a]"},
                         {"202", "physical[b]"},
                         {"203", "physical[vec]"}};
    txn->UpdateStat(kExternalStructBindingsStatKey, bindings);
    auto next = txn->Commit().ValueOrDie();
    ASSERT_EQ(next, initial + 1);
    info.set_manifest_path(manifest_path(next));
    OpContext ctx;
    // Exercise the prepared C boundary with the already opened manifest: both
    // column groups and child bindings must survive the asynchronous handoff.
    const auto manifest = GetLoonManifest(info.manifest_path(), props);
    LoonManifest* c_manifest = nullptr;
    ASSERT_TRUE(milvus_storage::manifest_export(manifest, &c_manifest).ok());
    auto manifest_guard =
        folly::makeGuard([&] { loon_manifest_destroy(c_manifest); });
    const auto load_blob = info.SerializeAsString();
    milvus::segcore::Collection collection(new_schema);
    const int64_t fields[] = {100, 201, 202, 203};
    auto* future = AsyncPrepareSegmentLoadPlan(
        &segment,
        reinterpret_cast<const uint8_t*>(load_blob.data()),
        load_blob.size(),
        c_manifest,
        &collection,
        fields,
        std::size(fields));
    auto future_guard = folly::makeGuard([&] { future_destroy(future); });
    while (!future_is_ready(future)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    void* result = nullptr;
    auto status = future_leak_and_get(future, &result);
    auto status_guard = folly::makeGuard([&] {
        if (status.error_code != 0) {
            free(const_cast<char*>(status.error_msg));
        }
    });
    ASSERT_EQ(status.error_code, 0) << status.error_msg;
    auto plan = std::unique_ptr<ChunkedSegmentSealedImpl::PreparedLoadPlan>(
        static_cast<ChunkedSegmentSealedImpl::PreparedLoadPlan*>(result));
    ASSERT_TRUE(plan->load_info.GetCachedManifestMetadata().struct_bindings);
    EXPECT_TRUE(plan->fields->HasManifestBinding(FieldId(202)));
    EXPECT_TRUE(plan->fields->HasManifestBinding(FieldId(203)));
    ASSERT_TRUE(segment.ExecuteLoadPlan(&ctx, *plan));
    segment.Reopen(&ctx, info);
    EXPECT_TRUE(segment.HasFieldInLoadedManifest(FieldId(202)));
    EXPECT_TRUE(segment.HasFieldInLoadedManifest(FieldId(203)));
    EXPECT_TRUE(segment.HasFieldInLoadedManifestFromState(*before_refresh,
                                                          FieldId(201)));
    EXPECT_FALSE(segment.HasFieldInLoadedManifestFromState(*before_refresh,
                                                           FieldId(202)));
    EXPECT_FALSE(segment.HasFieldInLoadedManifestFromState(*before_refresh,
                                                           FieldId(203)));
    expect_child(201, 11);
    expect_child(202, 12);

    // After refresh, added ARRAY child 202 passes the manifest binding gate
    // (no longer FieldNotLoaded) and reaches the existing native-list ARRAY
    // index guard, while original ARRAY child 201 and added VECTOR_ARRAY child
    // 203 both complete VisitFieldDataFromManifest with exact values.
    try {
        storage::VisitFieldDataFromManifest(
            info.manifest_path(),
            props,
            meta,
            DataType::ARRAY,
            1,
            DataType::INT64,
            std::nullopt,
            [](FieldDataPtr) { return storage::VisitControl::Continue; });
        FAIL() << "expected native-list ARRAY index guard";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), NotImplemented);
    }

    storage::FieldDataMeta orig_meta{1, 1, 3198, 201, *first};
    int64_t visited_orig = 0;
    auto orig_outcome = storage::VisitFieldDataFromManifest(
        info.manifest_path(),
        props,
        orig_meta,
        DataType::ARRAY,
        1,
        DataType::INT64,
        std::nullopt,
        [&](FieldDataPtr data) {
            EXPECT_EQ(data->get_num_rows(), 1);
            const auto* arr =
                static_cast<const milvus::Array*>(data->RawValue(0));
            EXPECT_EQ(arr->length(), 1);
            const auto proto_arr = arr->output_data();
            EXPECT_EQ(proto_arr.long_data().data_size(), 1);
            visited_orig = proto_arr.long_data().data(0);
            return storage::VisitControl::Continue;
        });
    EXPECT_EQ(orig_outcome, storage::VisitOutcome::Exhausted);
    EXPECT_EQ(visited_orig, 11);

    std::vector<float> visited_vec;
    auto vec_outcome = storage::VisitFieldDataFromManifest(
        info.manifest_path(),
        props,
        vec_meta,
        DataType::VECTOR_ARRAY,
        2,
        DataType::VECTOR_FLOAT,
        std::nullopt,
        [&](FieldDataPtr data) {
            EXPECT_EQ(data->get_num_rows(), 1);
            const auto* vec_arr =
                static_cast<const milvus::VectorArray*>(data->RawValue(0));
            EXPECT_EQ(vec_arr->length(), 1);
            const auto proto_vec = vec_arr->output_data();
            visited_vec.assign(proto_vec.float_vector().data().begin(),
                               proto_vec.float_vector().data().end());
            return storage::VisitControl::Continue;
        });
    EXPECT_EQ(vec_outcome, storage::VisitOutcome::Exhausted);
    EXPECT_EQ(visited_vec, (std::vector<float>{1.5f, 2.5f}));
}

TEST(LazyManifest, ValidateExternalStructFooterSchemaAndZeroRowVectors) {
    auto fs = GetDefaultArrowFileSystem();
    const auto path = UniqueManifestTestPath("ordinary_struct_footer_validate");
    StorageV2TempDirGuard guard(fs, path);
    ASSERT_TRUE(fs->CreateDir(path).ok());

    proto::schema::CollectionSchema schema;
    schema.set_external_source(path);
    schema.set_external_spec(R"({"format":"parquet"})");
    auto* parent = schema.add_struct_array_fields();
    parent->set_name("items");
    parent->set_external_field("physical");
    parent->set_fieldid(200);
    auto* child_a = parent->add_fields();
    child_a->set_fieldid(201);
    child_a->set_name("items[a]");
    child_a->set_external_field("physical[a]");
    child_a->set_data_type(proto::schema::DataType::Array);
    child_a->set_element_type(proto::schema::DataType::Int64);
    auto* child_b = parent->add_fields();
    child_b->set_fieldid(202);
    child_b->set_name("items[b]");
    child_b->set_external_field("physical[b]");
    child_b->set_data_type(proto::schema::DataType::Array);
    child_b->set_element_type(proto::schema::DataType::Int64);
    child_b->set_element_nullable(true);
    auto* child_vec = parent->add_fields();
    child_vec->set_fieldid(203);
    child_vec->set_name("items[vec]");
    child_vec->set_external_field("physical[vec]");
    child_vec->set_data_type(proto::schema::DataType::ArrayOfVector);
    child_vec->set_element_type(proto::schema::DataType::FloatVector);
    child_vec->set_element_nullable(true);
    auto* dim = child_vec->add_type_params();
    dim->set_key("dim");
    dim->set_value("2");

    auto vec_meta = FieldMeta::ParseFrom(*child_vec);
    auto null_buf_floats = arrow::MakeArray(
        arrow::ArrayData::Make(arrow::float32(), 0, {nullptr, nullptr}, 0));
    const std::vector<int32_t> empty_offset_values{0};
    auto empty_offsets = arrow::Buffer::Wrap(empty_offset_values);
    auto empty_var_list_vec = std::make_shared<arrow::ListArray>(
        arrow::list(arrow::float32()), 0, empty_offsets, null_buf_floats);
    auto empty_struct_var =
        arrow::StructArray::Make({empty_var_list_vec},
                                 std::vector<std::string>{"vec"})
            .ValueOrDie();
    EXPECT_NO_THROW(storage::NormalizeExternalArrow(
        empty_struct_var, vec_meta, false, "physical"));

    auto bad_fsl_vec = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 3), 0, null_buf_floats);
    auto bad_struct_fsl =
        arrow::StructArray::Make({bad_fsl_vec}, std::vector<std::string>{"vec"})
            .ValueOrDie();
    EXPECT_THROW(storage::NormalizeExternalArrow(
                     bad_struct_fsl, vec_meta, false, "physical"),
                 SegcoreError);

    auto write_parquet = [&](const std::string& name,
                             const std::vector<std::string>& ints,
                             int vec_dim) {
        arrow::ArrayVector cols;
        std::vector<std::string> names = ints;
        for (size_t i = 0; i < ints.size(); ++i) {
            arrow::Int64Builder b;
            EXPECT_TRUE(b.Append(static_cast<int64_t>(i + 1)).ok());
            cols.push_back(b.Finish().ValueOrDie());
        }
        if (vec_dim > 0) {
            names.push_back("vec");
            arrow::FloatBuilder fb;
            for (int d = 0; d < vec_dim; ++d) {
                EXPECT_TRUE(fb.Append(1.0f).ok());
            }
            auto floats = fb.Finish().ValueOrDie();
            auto fsl = arrow::FixedSizeListArray::FromArrays(floats, vec_dim)
                           .ValueOrDie();
            cols.push_back(fsl);
        }
        auto st = arrow::StructArray::Make(cols, names).ValueOrDie();
        auto tbl = arrow::Table::Make(
            arrow::schema({arrow::field("physical", st->type())}), {st});
        const auto file = path + "/" + name;
        auto sink = fs->OpenOutputStream(file).ValueOrDie();
        EXPECT_TRUE(::parquet::arrow::WriteTable(
                        *tbl,
                        arrow::default_memory_pool(),
                        sink,
                        1,
                        ::parquet::default_writer_properties(),
                        ::parquet::ArrowWriterProperties::Builder()
                            .store_schema()
                            ->build())
                        .ok());
        EXPECT_TRUE(sink->Close().ok());
        return file;
    };

    const auto f_ok = write_parquet("ok.parquet", {"a", "b"}, 2);
    const auto f_extra = write_parquet("extra.parquet", {"a", "b", "c"}, 2);
    const auto f_missing = write_parquet("missing.parquet", {"a"}, 2);
    const auto f_baddim = write_parquet("baddim.parquet", {"a", "b"}, 3);

    std::string serialized;
    ASSERT_TRUE(schema.SerializeToString(&serialized));
    CProto c_schema{serialized.data(), static_cast<int64_t>(serialized.size())};
    const char* prop_keys[] = {loon_properties_fs_storage_type,
                               loon_properties_fs_root_path};
    const char* prop_values[] = {"local", "/"};
    LoonProperties props{};
    auto props_res = loon_properties_create(prop_keys, prop_values, 2, &props);
    ASSERT_NE(loon_ffi_is_success(&props_res), 0);
    loon_ffi_free_result(&props_res);
    SCOPE_EXIT {
        loon_properties_free(&props);
    };

    auto free_cstatus = [](CStatus& s) {
        if (s.error_code != Success && s.error_msg != nullptr) {
            free(const_cast<char*>(s.error_msg));
            s.error_msg = nullptr;
        }
    };

    auto run_validate = [&](const std::vector<std::string>& files) -> CStatus {
        const char* col = "physical";
        std::vector<const char*> c_paths;
        std::vector<int64_t> starts(files.size(), 0);
        std::vector<int64_t> ends(files.size(), 1);
        std::vector<LoonProperties> file_props(files.size(),
                                               LoonProperties{nullptr, 0});
        for (const auto& f : files) {
            c_paths.push_back(f.c_str());
        }
        LoonColumnGroups* cgs = nullptr;
        auto res = loon_column_groups_create(&col,
                                             1,
                                             const_cast<char*>("parquet"),
                                             const_cast<char**>(c_paths.data()),
                                             starts.data(),
                                             ends.data(),
                                             file_props.data(),
                                             files.size(),
                                             &cgs);
        EXPECT_NE(loon_ffi_is_success(&res), 0);
        loon_ffi_free_result(&res);
        auto status = ValidateExternalStructColumnGroups(cgs, &props, c_schema);
        loon_column_groups_destroy(cgs);
        return status;
    };

    auto ok_status = run_validate({f_ok, f_extra});
    EXPECT_EQ(ok_status.error_code, Success)
        << (ok_status.error_msg ? ok_status.error_msg : "");
    free_cstatus(ok_status);

    auto miss_status = run_validate({f_ok, f_missing});
    EXPECT_EQ(miss_status.error_code, DataFormatBroken);
    ASSERT_NE(miss_status.error_msg, nullptr);
    EXPECT_NE(std::string(miss_status.error_msg).find("child 'b' not found"),
              std::string::npos);
    free_cstatus(miss_status);

    auto dim_status = run_validate({f_ok, f_baddim});
    EXPECT_EQ(dim_status.error_code, DataFormatBroken);
    ASSERT_NE(dim_status.error_msg, nullptr);
    EXPECT_NE(std::string(dim_status.error_msg).find("length mismatch"),
              std::string::npos);
    free_cstatus(dim_status);
}

static proto::segcore::SegmentLoadInfo
WriteVortexGroup(const std::string& path,
                 const std::shared_ptr<arrow::RecordBatch>& batch,
                 int64_t start_row = 0) {
    const auto fs = GetDefaultArrowFileSystem();
    EXPECT_TRUE(fs->CreateDir(path).ok());
    auto writer =
        milvus_storage::vortex::VortexFileWriter::Open(
            fs,
            batch->schema(),
            path + "/data.vortex",
            storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties())
            .ValueOrDie();
    EXPECT_TRUE(writer->Write(batch).ok());
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    group->columns = batch->schema()->field_names();
    group->format = LOON_FORMAT_VORTEX;
    group->files = {writer->Close().ValueOrDie()};
    group->files.front().start_index = start_row;
    auto txn = milvus_storage::api::transaction::Transaction::Open(fs, path)
                   .ValueOrDie();
    txn->AppendFiles({group});
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(3200);
    info.set_num_of_rows(batch->num_rows() - start_row);
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(nlohmann::json({{"base_path", path},
                                           {"ver", txn->Commit().ValueOrDie()}})
                               .dump());
    return info;
}

TEST(LazyManifest, VortexSliceReopensWithAlias) {
    const FieldId text(101), alias(102);
    const LoadScope text_only({text.get()});
    const LoadScope alias_scope({text.get(), alias.get()});
    proto::schema::CollectionSchema source;
    source.set_external_source("s3://bucket/path");
    source.set_external_spec(R"({"format":"vortex"})");
    auto* pk = source.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    auto* field = source.add_fields();
    field->set_fieldid(text.get());
    field->set_name("text");
    field->set_external_field("shared");
    field->set_data_type(proto::schema::DataType::VarChar);
    auto* length = field->add_type_params();
    length->set_key("max_length");
    length->set_value("1024");
    auto* warmup = field->add_type_params();
    warmup->set_key("warmup");
    warmup->set_value("sync");
    auto* other = source.add_fields();
    *other = *field;
    other->set_fieldid(alias.get());
    other->set_name("alias");
    auto* format = field->add_type_params();
    format->set_key(LOCAL_FORMAT_KEY);
    format->set_value(LOCAL_FORMAT_VORTEX);
    const auto expanded = Schema::ParseFrom(source);
    auto* mmap = field->add_type_params();
    mmap->set_key(MMAP_ENABLED_KEY);
    mmap->set_value("true");
    auto* alias_mmap = other->add_type_params();
    alias_mmap->set_key(MMAP_ENABLED_KEY);
    alias_mmap->set_value("false");
    // Expanding the async alias with a sync sibling forces a Raw group rebind.
    other->mutable_type_params(1)->set_value("async");
    const auto mapped = Schema::ParseFrom(source);
    other->mutable_type_params(1)->set_value("sync");
    mmap->set_value("false");
    const auto in_memory = Schema::ParseFrom(source);
    other->mutable_type_params()->RemoveLast();
    field->mutable_type_params()->RemoveLast();
    *other->add_type_params() = *format;
    const auto aliases = Schema::ParseFrom(source);
    source.mutable_fields()->RemoveLast();
    const auto schema = Schema::ParseFrom(source);

    const auto path = UniqueManifestTestPath("vortex_slice_alias");
    const auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    constexpr int64_t rows = 1024;
    const std::string value(1024, 'v');
    const auto values =
        arrow::MakeArrayFromScalar(arrow::StringScalar(value), rows)
            .ValueOrDie();
    const auto info = WriteVortexGroup(
        path,
        arrow::RecordBatch::Make(
            arrow::schema({arrow::field("shared", arrow::utf8())}),
            rows,
            {values}),
        rows - 2);
    ChunkedSegmentSealedImpl segment(
        std::make_shared<const SealedFieldLayout>(schema, text_only),
        nullptr,
        SegcoreConfig::default_config(),
        info.segmentid());
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    segment.Load(trace, nullptr);
    const auto initial = segment.TestGetPublishedStateSnapshot();
    const auto* old = dynamic_cast<const VortexColumn*>(
        initial->runtime->fields.at(text).get());
    const auto bytes =
        fs->GetFileInfo(path + "/data.vortex").ValueOrDie().size();
    ASSERT_NE(old, nullptr);
    EXPECT_EQ(old->DataByteSize(), bytes);
    const auto& original = old->Group().files().front();
    // The manifest selects only the last two rows. Derive their cost directly
    // from the physical ranges, independently of the loader's Cell selection.
    const auto& cells = original.PlanFor("shared").planner->cell_metas();
    uint64_t selected_bytes = 0;
    for (const auto& cell : cells) {
        const auto start =
            std::max<uint64_t>(rows - info.num_of_rows(), cell.row_offset);
        const auto end = cell.row_offset + cell.row_count;
        if (end > start) {
            selected_bytes += std::max(cell.memory_bytes, cell.storage_bytes) *
                              (end - start) / cell.row_count;
        }
    }
    const auto avg = std::max<int64_t>(1, selected_bytes / info.num_of_rows());
    EXPECT_EQ(segment.get_field_avg_size(text), avg);

    OpContext ctx;
    // A replacement cannot keep serving "shared" from the old file.
    const auto missing = WriteVortexGroup(
        path + "/missing",
        arrow::RecordBatch::Make(
            arrow::schema({arrow::field("renamed", arrow::utf8())}),
            rows,
            {values}),
        rows - 2);
    try {
        segment.Reopen(&ctx, missing, schema, text_only);
        FAIL() << "expected a missing replacement column to fail";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::DataFormatBroken);
    }
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), initial);

    auto redirected = segment.PinReadState();
    source.set_external_source("s3://bucket/other");
    redirected->Reopen(&ctx, info, Schema::ParseFrom(source), text_only);
    const auto updated =
        redirected->TestGetPublishedStateSnapshot()->runtime->fields.at(text);
    EXPECT_NE(dynamic_cast<const VortexColumn&>(*updated)
                  .Group()
                  .files()
                  .front()
                  .slot,
              original.slot);

    // Change only the preload hint. The original generation stays cold.
    auto preloaded = segment.PinReadState();
    preloaded->Reopen(
        &ctx, info, schema, LoadScope({text.get()}, {text.get()}));
    const int64_t row = 0;
    EXPECT_TRUE(preloaded->TestGetPublishedStateSnapshot()
                    ->runtime->fields.at(text)
                    ->CellsLoaded(&row, 1));
    EXPECT_FALSE(old->CellsLoaded(&row, 1));

    // The compressed estimate fits, but the two decoded values do not.
    ASSERT_LT(2 * avg, value.size());
    auto plan = std::make_unique<query::RetrievePlan>(schema);
    plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    plan->plan_node_->plannodes_ = milvus::test::CreateRetrievePlanByExpr(
        std::make_shared<expr::AlwaysTrueExpr>());
    plan->field_ids_ = {text};
    const SegmentInterface& reader = segment;
    const auto result = reader.Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_EQ(result->offset_size(), 2);
    ASSERT_EQ(result->fields_data_size(), 1);
    ASSERT_EQ(result->fields_data(0).scalars().string_data().data_size(), 2);
    EXPECT_EQ(result->fields_data(0).scalars().string_data().data(1), value);
    EXPECT_THROW(reader.Retrieve(
                     nullptr, plan.get(), MAX_TIMESTAMP, value.size(), false),
                 SegcoreError);

    auto projected = segment.PinReadState();
    auto projection = projected->PrepareLoadPlan(
        &ctx,
        &info,
        std::make_shared<const SealedFieldLayout>(aliases, alias_scope));
    // Admission must see the same shared projection that execution binds.
    size_t actions = 0;
    projection->diff.ForEachColumnGroup([&](const auto& action) {
        ++actions;
        ASSERT_TRUE(action.policy.reuse_vortex.has_value());
        EXPECT_EQ(action.policy.reuse_vortex->group_key, text);
        EXPECT_EQ(action.policy.reuse_vortex->file_bytes, bytes);
        EXPECT_EQ(action.policy.reuse_vortex->file_count, 1);
        EXPECT_TRUE(action.defer_payload);
        EXPECT_EQ(action.field_ids.size(), 2);
        EXPECT_EQ(std::unordered_set<FieldId>(action.field_ids.begin(),
                                              action.field_ids.end()),
                  (std::unordered_set<FieldId>{text, alias}));
    });
    EXPECT_EQ(actions, 1);
    ASSERT_TRUE(projected->ExecuteLoadPlan(&ctx, *projection));
    EXPECT_EQ(projected->get_field_avg_size(text), avg);
    EXPECT_EQ(projected->get_field_avg_size(alias), avg);
    const auto next = projected->TestGetPublishedStateSnapshot();
    for (const auto id : {text, alias}) {
        const auto& column =
            dynamic_cast<const VortexColumn&>(*next->runtime->fields.at(id));
        EXPECT_EQ(column.Group().files().front().slot, original.slot);
        EXPECT_TRUE(column.IsInMultiFieldColumnGroup());
    }
    EXPECT_FALSE(old->IsInMultiFieldColumnGroup());
    EXPECT_EQ(projected->GetMemoryUsageInBytes(),
              segment.GetMemoryUsageInBytes());

    // Both eager aliases fall back to Raw. Only one requires mmap.
    auto fallback = segment.PinReadState();
    const LoadScope both({text.get(), alias.get()}, {text.get(), alias.get()});
    auto grouped = segment.PinReadState();
    grouped->Reopen(&ctx, info, in_memory, both);
    // Both names refer to the same physical values, not a share of the group.
    EXPECT_EQ(grouped->get_field_avg_size(text), avg);
    auto estimate = grouped->EstimateFieldSize(alias);
    EXPECT_EQ(estimate.avg_bytes, avg);
    EXPECT_TRUE(estimate.requires_decoded_check);
    grouped->Reopen(&ctx, info, mapped, both);
    estimate = grouped->EstimateFieldSize(alias);
    EXPECT_EQ(estimate.avg_bytes, avg);
    EXPECT_TRUE(estimate.requires_decoded_check);

    fallback->Reopen(&ctx, info, mapped, both);
    const auto shared = fallback->TestGetPublishedStateSnapshot()->runtime;
    ASSERT_TRUE(shared->mmap_field_ids.contains(alias));
    estimate = fallback->EstimateFieldSize(alias);
    EXPECT_EQ(estimate.avg_bytes, avg);
    EXPECT_TRUE(estimate.requires_decoded_check);
    auto raw_plan = std::make_unique<query::RetrievePlan>(mapped);
    raw_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    raw_plan->plan_node_->plannodes_ = milvus::test::CreateRetrievePlanByExpr(
        std::make_shared<expr::AlwaysTrueExpr>());
    raw_plan->field_ids_ = {alias};
    const SegmentInterface& raw_reader = *fallback;
    try {
        raw_reader.Retrieve(
            nullptr, raw_plan.get(), MAX_TIMESTAMP, value.size(), false);
        FAIL() << "expected size check for Raw mmap with a compressed estimate";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::RetrieveError);
    }
    // Shrink the shared projection without changing the retained mmap policy.
    fallback->Reopen(&ctx, info, mapped, LoadScope({text.get()}, {text.get()}));
    const auto narrow = fallback->TestGetPublishedStateSnapshot()->runtime;
    EXPECT_FALSE(narrow->fields.at(text)->IsInMultiFieldColumnGroup());
    fallback->Reopen(&ctx, info, mapped, both);
    const auto expanded_raw =
        fallback->TestGetPublishedStateSnapshot()->runtime;
    EXPECT_EQ(expanded_raw->fields.at(text), narrow->fields.at(text));
    EXPECT_TRUE(expanded_raw->mmap_field_ids.contains(alias));
    EXPECT_EQ(fallback->get_field_avg_size(text), avg);
    fallback->Reopen(
        &ctx, info, mapped, LoadScope({alias.get()}, {alias.get()}));
    const auto single = fallback->TestGetPublishedStateSnapshot()->runtime;
    EXPECT_FALSE(single->mmap_field_ids.contains(alias));
    EXPECT_NE(single->fields.at(alias), shared->fields.at(alias));
    const auto raw_avg = fallback->get_field_avg_size(alias);
    ASSERT_GT(raw_avg, 0);
    auto raw_group = fallback->PinReadState();
    raw_group->Reopen(&ctx, info, in_memory, both);
    ASSERT_TRUE(raw_group->TestGetPublishedStateSnapshot()
                    ->runtime->fields.at(alias)
                    ->IsInMultiFieldColumnGroup());
    estimate = raw_group->EstimateFieldSize(alias);
    EXPECT_EQ(estimate.avg_bytes, raw_avg);
    EXPECT_TRUE(estimate.requires_decoded_check);
    fallback->Reopen(&ctx, info, mapped, both);
    EXPECT_EQ(fallback->get_field_avg_size(alias), raw_avg);
    EXPECT_TRUE(fallback->TestGetPublishedStateSnapshot()
                    ->runtime->mmap_field_ids.contains(alias));
    EXPECT_FALSE(single->mmap_field_ids.contains(alias));

    for (const bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        LazyColumnGroupGuard lazy_guard(lazy);
        auto policies =
            cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
        policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Disable;
        CacheWarmupPolicyGuard warmup_guard(policies);
        auto fork = segment.PinReadState();
        fork->Reopen(&ctx, info, expanded, alias_scope);
        const auto state = fork->TestGetPublishedStateSnapshot();
        for (const auto id : {text, alias}) {
            const auto raw = std::dynamic_pointer_cast<ProxyChunkColumn>(
                state->runtime->fields.at(id));
            ASSERT_NE(raw, nullptr);
            EXPECT_EQ(raw->IsLazy(), lazy);
            const auto [size, check_size] = fork->EstimateFieldSize(id);
            EXPECT_EQ(check_size, id == text || lazy);
            if (lazy) {
                EXPECT_EQ(size, avg);
                EXPECT_FALSE(raw->IsMaterialized());
            }
        }
        auto changed = std::make_shared<Schema>(*expanded);
        changed->set_external_source("s3://bucket/other");
        if (!lazy) {
            auto invalid = info;
            invalid.set_num_of_rows(0);
            EXPECT_THROW(fork->Reopen(&ctx, invalid, changed, alias_scope),
                         SegcoreError);
            EXPECT_EQ(fork->TestGetPublishedStateSnapshot(), state);
        }
        fork->Reopen(&ctx, info, changed, alias_scope);
        const auto rebound_raw = fork->TestGetPublishedStateSnapshot();
        EXPECT_NE(rebound_raw->runtime->fields.at(text),
                  state->runtime->fields.at(text));
        EXPECT_NE(rebound_raw->runtime->reader, state->runtime->reader);
        if (!lazy) {
            EXPECT_EQ(
                rebound_raw->runtime->variable_fields_avg_size.at(text).rows,
                2);
        }
        changed = std::make_shared<Schema>(*schema);
        changed->set_external_source("s3://bucket/other");
        fork->Reopen(&ctx, info, changed, text_only);
        EXPECT_NE(dynamic_cast<const VortexColumn*>(
                      fork->TestGetPublishedStateSnapshot()
                          ->runtime->fields.at(text)
                          .get()),
                  nullptr);
        auto mapped_fork = segment.PinReadState();
        mapped_fork->Reopen(&ctx, info, mapped, alias_scope);
        const auto runtime =
            mapped_fork->TestGetPublishedStateSnapshot()->runtime;
        ASSERT_TRUE(runtime->mmap_field_ids.contains(text));
        const auto raw = std::dynamic_pointer_cast<ProxyChunkColumn>(
            runtime->fields.at(text));
        ASSERT_NE(raw, nullptr);
        EXPECT_EQ(mapped_fork->get_field_avg_size(text), avg);
        if (lazy) {
            EXPECT_FALSE(raw->IsMaterialized());
        }
        mapped_fork->Reopen(&ctx, info, mapped, both);
        EXPECT_EQ(mapped_fork->get_field_avg_size(text), avg);
        mapped_fork->Reopen(&ctx, info, mapped, alias_scope);
        EXPECT_EQ(mapped_fork->get_field_avg_size(text), avg);
        const SegmentInterface& rebound = *mapped_fork;
        EXPECT_THROW(
            rebound.Retrieve(
                nullptr, plan.get(), MAX_TIMESTAMP, value.size(), false),
            SegcoreError);
        changed = std::make_shared<Schema>(*mapped);
        changed->set_external_source("s3://bucket/other");
        mapped_fork->Reopen(&ctx, info, changed, alias_scope);
        estimate = mapped_fork->EstimateFieldSize(text);
        EXPECT_EQ(estimate.avg_bytes, 0);
        EXPECT_TRUE(estimate.requires_decoded_check);
        EXPECT_THROW(
            rebound.Retrieve(
                nullptr, plan.get(), MAX_TIMESTAMP, value.size(), false),
            SegcoreError);
        // Same source and mmap, but the sync preload hint must open the group.
        mapped_fork->Reopen(&ctx, info, changed, both);
        const auto warmed = mapped_fork->TestGetPublishedStateSnapshot();
        EXPECT_TRUE(warmed->runtime->fields.at(text)->CellsLoaded(&row, 1));
    }
}

TEST(LazyManifest, ExpandingVortexStructSharesOnePhysicalGroup) {
    const FieldId a(201), b(202), extra(203);
    proto::schema::CollectionSchema source;
    source.set_external_source("s3://bucket/path");
    source.set_external_spec(R"({"format":"vortex"})");
    auto* pk = source.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    auto* parent = source.add_struct_array_fields();
    parent->set_name("items");
    parent->set_fieldid(200);
    for (const auto id : {a, b}) {
        auto* child = parent->add_fields();
        child->set_fieldid(id.get());
        child->set_name(id == a ? "items[a]" : "items[b]");
        child->set_external_field(child->name());
        child->set_data_type(proto::schema::DataType::Array);
        child->set_element_type(proto::schema::DataType::Int64);
        auto* format = child->add_type_params();
        format->set_key(LOCAL_FORMAT_KEY);
        format->set_value(LOCAL_FORMAT_VORTEX);
    }
    auto* scalar = source.add_fields();
    scalar->set_fieldid(extra.get());
    scalar->set_name("extra");
    scalar->set_external_field("extra");
    scalar->set_data_type(proto::schema::DataType::Int64);
    auto* format = scalar->add_type_params();
    format->set_key(LOCAL_FORMAT_KEY);
    format->set_value(LOCAL_FORMAT_VORTEX);
    const auto schema = Schema::ParseFrom(source);

    const auto path = UniqueManifestTestPath("vortex_struct_expand");
    const auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    constexpr int64_t rows = 2;
    auto values =
        arrow::MakeArrayFromScalar(arrow::Int64Scalar(7), rows).ValueOrDie();
    auto items = arrow::StructArray::Make({values, values},
                                          std::vector<std::string>{"a", "b"})
                     .ValueOrDie();
    auto physical = arrow::schema({arrow::field("items", items->type()),
                                   arrow::field("extra", values->type())});
    const auto info = WriteVortexGroup(
        path, arrow::RecordBatch::Make(physical, rows, {items, values}));
    const auto file_size =
        fs->GetFileInfo(path + "/data.vortex").ValueOrDie().size();
    ASSERT_GT(file_size, 0);
    ChunkedSegmentSealedImpl segment(
        std::make_shared<const SealedFieldLayout>(schema, LoadScope({a.get()})),
        nullptr,
        SegcoreConfig::default_config(),
        info.segmentid());
    segment.SetLoadInfo(info);
    tracer::TraceContext trace_ctx;
    segment.Load(trace_ctx, nullptr);
    const auto before = segment.TestGetPublishedStateSnapshot();
    ASSERT_TRUE(before->runtime->fields.contains(a));
    const auto* old_a =
        dynamic_cast<const VortexColumn*>(before->runtime->fields.at(a).get());
    ASSERT_NE(old_a, nullptr);
    ASSERT_EQ(old_a->DataByteSize(), file_size);
    const auto& file = old_a->Group().files().front();
    const auto child_avg = std::max<int64_t>(
        1, file.PlanFor("items").planner->memory_bytes() / 2 / rows);
    EXPECT_EQ(segment.get_field_avg_size(a), child_avg);
    const auto memory_before = segment.GetMemoryUsageInBytes();

    OpContext ctx;
    const auto offsets = segment.GetStructElementOffsets(a);
    ASSERT_NE(offsets, nullptr);
    segment.Reopen(&ctx, info, schema, LoadScope({a.get(), extra.get()}));
    EXPECT_EQ(segment.GetStructElementOffsets(a), offsets);
    segment.Reopen(&ctx, info, schema, LoadScope({a.get()}));
    segment.Reopen(&ctx, info, schema, LoadScope({a.get(), b.get()}));
    const auto after = segment.TestGetPublishedStateSnapshot();
    ASSERT_TRUE(after->runtime->fields.contains(a));
    ASSERT_TRUE(after->runtime->fields.contains(b));
    const auto& new_a = after->runtime->fields.at(a);
    const auto& new_b = after->runtime->fields.at(b);
    EXPECT_TRUE(new_a->IsInMultiFieldColumnGroup());
    EXPECT_TRUE(new_b->IsInMultiFieldColumnGroup());
    EXPECT_EQ(new_a->DataByteSize() + new_b->DataByteSize(), file_size);
    EXPECT_EQ(segment.GetMemoryUsageInBytes(), memory_before);
    // Adding siblings must not change the estimate or charge the scalar.
    for (const auto id : {a, b}) {
        EXPECT_EQ(segment.get_field_avg_size(id), child_avg);
    }
    EXPECT_FALSE(before->runtime->fields.contains(b));
    EXPECT_FALSE(old_a->IsInMultiFieldColumnGroup());
    EXPECT_EQ(old_a->DataByteSize(), file_size);

    segment.Reopen(&ctx, info, schema, LoadScope({a.get()}));
    EXPECT_EQ(segment.GetMemoryUsageInBytes(), memory_before);
    auto fork = segment.PinReadState();
    EXPECT_EQ(fork->GetMemoryUsageInBytes(), memory_before);
    fork->Reopen(&ctx, info, schema, LoadScope({a.get(), b.get()}));
    EXPECT_EQ(fork->GetMemoryUsageInBytes(), memory_before);

    auto* mmap = parent->mutable_fields(1)->add_type_params();
    mmap->set_key(MMAP_ENABLED_KEY);
    mmap->set_value("true");
    auto mapped = segment.PinReadState();
    mapped->Reopen(
        &ctx, info, Schema::ParseFrom(source), LoadScope({a.get(), b.get()}));
    ASSERT_TRUE(mapped->TestGetPublishedStateSnapshot()
                    ->runtime->mmap_field_ids.contains(a));
    EXPECT_EQ(mapped->GetMemoryUsageInBytes(), memory_before - file_size);
    for (const auto id : {a, b}) {
        EXPECT_EQ(mapped->get_field_avg_size(id), child_avg);
    }
    EXPECT_EQ(segment.GetMemoryUsageInBytes(), memory_before);
    segment.AdoptReadState(*mapped);
    EXPECT_EQ(segment.GetMemoryUsageInBytes(), memory_before - file_size);
    EXPECT_EQ(fork->GetMemoryUsageInBytes(), memory_before);

    // Removing the only mmap-enabled child must restore an in-memory group.
    segment.Reopen(&ctx, info, Schema::ParseFrom(source), LoadScope({a.get()}));
    const auto shrunk = segment.TestGetPublishedStateSnapshot();
    EXPECT_FALSE(shrunk->runtime->mmap_field_ids.contains(a));
    EXPECT_FALSE(shrunk->runtime->fields.at(a)->IsInMultiFieldColumnGroup());
    EXPECT_EQ(shrunk->runtime->fields.at(a)->DataByteSize(), file_size);
    EXPECT_EQ(segment.GetMemoryUsageInBytes(), memory_before);

    // The manifest still names the retired external scalar.
    source.mutable_fields()->RemoveLast();
    segment.Reopen(&ctx, info, Schema::ParseFrom(source), LoadScope({a.get()}));
    EXPECT_NE(dynamic_cast<const ProxyChunkColumn*>(
                  segment.TestGetPublishedStateSnapshot()
                      ->runtime->fields.at(a)
                      .get()),
              nullptr);
}

TEST(LazyManifest, NativeVortexReopenReusesCompatiblePhysicalGroup) {
    const FieldId a(201), b(202);
    proto::schema::CollectionSchema source;
    auto* items = source.add_struct_array_fields();
    items->set_name("items");
    items->set_fieldid(200);
    for (const auto id : {FieldId(100), a, b}) {
        auto* field = id == b ? items->add_fields() : source.add_fields();
        field->set_fieldid(id.get());
        if (id == b) {
            field->set_name("items[b]");
            field->set_data_type(proto::schema::DataType::Array);
            field->set_element_type(proto::schema::DataType::Int64);
        } else {
            field->set_name("f" + std::to_string(id.get()));
            field->set_data_type(proto::schema::DataType::Int64);
        }
        if (id.get() == 100) {
            field->set_is_primary_key(true);
        } else {
            auto* format = field->add_type_params();
            format->set_key(LOCAL_FORMAT_KEY);
            format->set_value(LOCAL_FORMAT_VORTEX);
            auto* warmup = field->add_type_params();
            warmup->set_key("warmup");
            warmup->set_value("sync");
        }
    }
    const auto schema = Schema::ParseFrom(source);
    const auto path = UniqueManifestTestPath("native_vortex_expand");
    StorageV2TempDirGuard dir_guard(GetDefaultArrowFileSystem(), path);
    auto values =
        arrow::MakeArrayFromScalar(arrow::Int64Scalar(7), 2).ValueOrDie();
    // Native legacy ARRAY uses Binary(ScalarField) for both local formats.
    proto::schema::ScalarField row_data;
    row_data.mutable_long_data()->add_data(7);
    row_data.mutable_long_data()->add_data(7);
    auto arrays = arrow::MakeArrayFromScalar(
                      arrow::BinaryScalar(row_data.SerializeAsString()), 2)
                      .ValueOrDie();
    auto physical = arrow::schema({arrow::field("201", values->type()),
                                   arrow::field("202", arrays->type())});
    auto info = WriteVortexGroup(
        path, arrow::RecordBatch::Make(physical, 2, {values, arrays}));
    ChunkedSegmentSealedImpl segment(
        std::make_shared<const SealedFieldLayout>(
            schema, LoadScope({a.get()}, {a.get()})),
        nullptr,
        SegcoreConfig::default_config(),
        info.segmentid());
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    segment.Load(trace, nullptr);
    const auto before = segment.GetMemoryUsageInBytes();
    ASSERT_GT(before, 0);
    const auto estimate = segment.EstimateFieldSize(a);
    EXPECT_EQ(estimate.avg_bytes, sizeof(int64_t));
    EXPECT_TRUE(estimate.requires_decoded_check);
    const int64_t row = 0;
    const auto original =
        segment.TestGetPublishedStateSnapshot()->runtime->fields.at(a);
    ASSERT_TRUE(original->CellsLoaded(&row, 1));
    const auto& slot = dynamic_cast<const VortexColumn&>(*original)
                           .Group()
                           .files()
                           .front()
                           .slot;
    OpContext ctx;
    auto disjoint = segment.PinReadState();
    disjoint->Reopen(&ctx, info, schema, LoadScope({b.get()}, {b.get()}));
    const auto other =
        disjoint->TestGetPublishedStateSnapshot()->runtime->fields.at(b);
    EXPECT_EQ(
        dynamic_cast<const VortexColumn&>(*other).Group().files().front().slot,
        slot);
    // A new revision alone must not evict a compatible native group.
    auto manifest = nlohmann::json::parse(info.manifest_path());
    auto txn = milvus_storage::api::transaction::Transaction::Open(
                   GetDefaultArrowFileSystem(),
                   path,
                   manifest.at("ver").get<int64_t>())
                   .ValueOrDie();
    milvus_storage::api::Statistics stats;
    stats.metadata = {{"version", "2"}};
    txn->UpdateStat("unrelated", stats);
    manifest["ver"] = txn->Commit().ValueOrDie();
    info.set_manifest_path(manifest.dump());
    segment.Reopen(
        &ctx, info, schema, LoadScope({a.get(), b.get()}, {a.get()}));
    const auto state = segment.TestGetPublishedStateSnapshot();
    EXPECT_NE(
        dynamic_cast<const VortexColumn*>(state->runtime->fields.at(b).get()),
        nullptr);
    EXPECT_TRUE(state->runtime->fields.at(a)->CellsLoaded(&row, 1));
    for (const auto id : {a, b}) {
        const auto& column =
            dynamic_cast<const VortexColumn&>(*state->runtime->fields.at(id));
        EXPECT_EQ(column.Group().files().front().slot, slot);
        EXPECT_TRUE(column.IsInMultiFieldColumnGroup());
    }
    const auto offsets = segment.GetStructElementOffsets(b);
    ASSERT_NE(offsets, nullptr);
    // Mixing formats switches both fields to Raw without replacing the files.
    auto mixed = source;
    mixed.mutable_fields(1)->mutable_type_params(0)->set_value(
        LOCAL_FORMAT_RAW);
    auto raw = segment.PinReadState();
    raw->Reopen(&ctx,
                info,
                Schema::ParseFrom(mixed),
                LoadScope({a.get(), b.get()}, {a.get(), b.get()}));
    const auto rebound = raw->TestGetPublishedStateSnapshot()->runtime;
    EXPECT_EQ(raw->GetStructElementOffsets(b), offsets);
    ASSERT_NE(
        dynamic_cast<const ProxyChunkColumn*>(rebound->fields.at(b).get()),
        nullptr);
    ASSERT_TRUE(rebound->fields.at(b)->IsInMultiFieldColumnGroup());
    EXPECT_EQ(rebound->variable_fields_avg_size.at(b),
              state->runtime->variable_fields_avg_size.at(b));
    auto cold = segment.PinReadState();
    cold->Reopen(&ctx, info, schema, LoadScope({a.get(), b.get()}));
    EXPECT_EQ(cold->GetStructElementOffsets(b), offsets);
    EXPECT_FALSE(cold->TestGetPublishedStateSnapshot()
                     ->runtime->fields.at(b)
                     ->CellsLoaded(&row, 1));
    segment.Reopen(&ctx, info, schema, LoadScope({a.get()}, {a.get()}));
    const auto retained =
        segment.TestGetPublishedStateSnapshot()->runtime->fields.at(a);
    EXPECT_FALSE(retained->IsInMultiFieldColumnGroup());
    EXPECT_EQ(dynamic_cast<const VortexColumn&>(*retained)
                  .Group()
                  .files()
                  .front()
                  .slot,
              slot);
    segment.Reopen(&ctx, info, schema, LoadScope({a.get()}));
    EXPECT_FALSE(segment.TestGetPublishedStateSnapshot()
                     ->runtime->fields.at(a)
                     ->CellsLoaded(&row, 1));
    EXPECT_EQ(segment.GetMemoryUsageInBytes(), before);

    // The physical group still lists 202. Without its schema binding the
    // whole group resolves to Raw, even though 201 has not moved.
    source.clear_struct_array_fields();
    segment.Reopen(&ctx, info, Schema::ParseFrom(source), LoadScope({a.get()}));
    EXPECT_NE(dynamic_cast<const ProxyChunkColumn*>(
                  segment.TestGetPublishedStateSnapshot()
                      ->runtime->fields.at(a)
                      .get()),
              nullptr);
    segment.Reopen(&ctx, info, schema, LoadScope({a.get()}));
    EXPECT_NE(dynamic_cast<const VortexColumn*>(
                  segment.TestGetPublishedStateSnapshot()
                      ->runtime->fields.at(a)
                      .get()),
              nullptr);
}

TEST(LazyManifest, RawDropAndMmapReplacementRefundOnlyChargedFields) {
    const FieldId a(201), b(202);
    proto::schema::CollectionSchema source;
    for (const auto id : {FieldId(100), a, b}) {
        auto* field = source.add_fields();
        field->set_fieldid(id.get());
        field->set_name("f" + std::to_string(id.get()));
        field->set_data_type(proto::schema::DataType::Int64);
        field->set_is_primary_key(id.get() == 100);
        field->set_nullable(id == b);
    }
    auto* mmap = source.add_properties();
    mmap->set_key(MMAP_ENABLED_KEY);
    mmap->set_value("false");
    const LoadScope scope({a.get(), b.get()}, {a.get(), b.get()});
    const auto path = UniqueManifestTestPath("raw_default_mmap");
    StorageV2TempDirGuard dir_guard(GetDefaultArrowFileSystem(), path);
    auto values =
        arrow::MakeArrayFromScalar(arrow::Int64Scalar(7), 2).ValueOrDie();
    auto first = arrow::schema({arrow::field("201", values->type())});
    auto both = arrow::schema({arrow::field("201", values->type()),
                               arrow::field("202", values->type())});
    const auto old = WriteVortexGroup(
        path + "/old", arrow::RecordBatch::Make(first, 2, {values}));
    ChunkedSegmentSealedImpl segment(std::make_shared<const SealedFieldLayout>(
                                         Schema::ParseFrom(source), scope),
                                     nullptr,
                                     SegcoreConfig::default_config(),
                                     old.segmentid());
    segment.SetLoadInfo(old);
    tracer::TraceContext trace;
    segment.Load(trace, nullptr);
    const auto state = segment.TestGetPublishedStateSnapshot();
    const auto charged = state->runtime->fields.at(a)->DataByteSize();
    ASSERT_GT(charged, 0);
    const auto before = segment.GetMemoryUsageInBytes();
    auto fork = segment.PinReadState();
    fork->DropFieldData(a);
    EXPECT_EQ(fork->GetMemoryUsageInBytes(), before - charged);
    const auto& placeholder = state->runtime->GetChunkColumn(b);
    auto pins = placeholder->GetAllChunks(nullptr);
    ASSERT_GT(placeholder->DataByteSize(), 0);
    const auto next = WriteVortexGroup(
        path + "/both", arrow::RecordBatch::Make(both, 2, {values, values}));
    OpContext ctx;
    auto grouped = segment.PinReadState();
    grouped->Reopen(&ctx, next, Schema::ParseFrom(source), scope);
    const auto fields = grouped->TestGetPublishedStateSnapshot();
    ASSERT_TRUE(fields->runtime->fields.at(b)->IsInMultiFieldColumnGroup());
    const auto grouped_bytes = grouped->GetMemoryUsageInBytes();
    const auto& raw_group =
        dynamic_cast<const ProxyChunkColumn&>(*fields->runtime->fields.at(a))
            .Group();
    EXPECT_EQ(grouped_bytes, before - charged + raw_group.memory_size());
    grouped->DropFieldData(b);
    EXPECT_EQ(grouped->GetMemoryUsageInBytes(), grouped_bytes);
    grouped->DropFieldData(a);
    EXPECT_EQ(grouped->GetMemoryUsageInBytes(), before - charged);

    mmap->set_value("true");
    segment.Reopen(&ctx, next, Schema::ParseFrom(source), scope);
    ASSERT_TRUE(segment.TestGetPublishedStateSnapshot()
                    ->runtime->mmap_field_ids.contains(b));
    EXPECT_EQ(segment.GetMemoryUsageInBytes(), before - charged);
}

TEST(LazyManifest, ReplacingRawTimestampWithMmapReleasesGroupCharge) {
    // Disabled warmup would load RowID and Timestamp as separate tasks.
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy = CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard warmup_guard(policies);
    proto::schema::CollectionSchema source;
    auto* row_id = source.add_fields();
    row_id->set_name("RowID");
    row_id->set_fieldid(RowFieldID.get());
    row_id->set_data_type(proto::schema::DataType::Int64);
    auto* ts = source.add_fields();
    ts->set_name("Timestamp");
    ts->set_fieldid(TimestampFieldID.get());
    ts->set_data_type(proto::schema::DataType::Int64);
    auto* pk = source.add_fields();
    pk->set_name("pk");
    pk->set_fieldid(100);
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    auto* mmap = source.add_properties();
    mmap->set_key(MMAP_ENABLED_KEY);
    mmap->set_value("false");
    const auto schema = Schema::ParseFrom(source);
    const auto path = UniqueManifestTestPath("raw_timestamp_mmap");
    StorageV2TempDirGuard dir_guard(GetDefaultArrowFileSystem(), path);
    auto values =
        arrow::MakeArrayFromScalar(arrow::Int64Scalar(7), 2).ValueOrDie();
    auto physical = arrow::schema(
        {arrow::field("0", values->type()), arrow::field("1", values->type())});
    auto batch = arrow::RecordBatch::Make(physical, 2, {values, values});
    auto old = WriteVortexGroup(path + "/old", batch);
    auto next = WriteVortexGroup(path + "/new", batch);
    const LoadScope scope({RowFieldID.get(), TimestampFieldID.get()});
    for (Timestamp commit_ts : {0, 42}) {
        SCOPED_TRACE(commit_ts);
        old.set_commit_timestamp(commit_ts);
        next.set_commit_timestamp(commit_ts);
        ChunkedSegmentSealedImpl segment(
            std::make_shared<const SealedFieldLayout>(schema, scope),
            nullptr,
            SegcoreConfig::default_config(),
            old.segmentid());
        segment.SetLoadInfo(old);
        tracer::TraceContext trace;
        segment.Load(trace, nullptr);
        const auto before = segment.GetMemoryUsageInBytes();
        const auto state = segment.TestGetPublishedStateSnapshot();
        const auto column = std::dynamic_pointer_cast<ProxyChunkColumn>(
            state->runtime->fields.at(TimestampFieldID));
        ASSERT_NE(column, nullptr);
        ASSERT_EQ(column->Group().NumFieldsInGroup(), 2);
        const auto bytes = column->Group().memory_size();
        ASSERT_GT(bytes, 0);
        EXPECT_EQ(state->runtime->timestamps->OwnedByteSize(), 0);
        const auto value = commit_ts ? commit_ts : 7;
        EXPECT_EQ(segment.get_max_timestamp(), value);
        EXPECT_EQ((*state->runtime->timestamps)[1], value);
        const auto& index = *state->runtime->timestamp_index;
        EXPECT_EQ(index.get_active_range(value - 1),
                  (std::pair<int64_t, int64_t>{0, 0}));
        EXPECT_EQ(index.get_active_range(value),
                  (std::pair<int64_t, int64_t>{2, 2}));
        mmap->set_value("true");
        OpContext ctx;
        segment.Reopen(&ctx, next, Schema::ParseFrom(source), scope);
        const auto after = segment.TestGetPublishedStateSnapshot();
        ASSERT_TRUE(after->runtime->mmap_field_ids.contains(TimestampFieldID));
        EXPECT_EQ(segment.get_max_timestamp(), value);
        EXPECT_EQ(segment.GetMemoryUsageInBytes(), before - bytes);
    }
}

TEST(LazyManifest, EmptyExternalStructViewDoesNotRegisterChildren) {
    milvus::proto::schema::CollectionSchema source;
    source.set_external_source("s3://bucket/path");
    source.set_external_spec(R"({"format":"parquet"})");
    auto* pk = source.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(milvus::proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    // The primary key is virtual; the empty View selects no user fields.
    auto* parent = source.add_struct_array_fields();
    parent->set_name("items");
    parent->set_fieldid(200);
    for (int64_t id : {201, 202}) {
        auto* child = parent->add_fields();
        child->set_fieldid(id);
        child->set_name(id == 201 ? "items[a]" : "items[b]");
        child->set_external_field(child->name());
        child->set_data_type(milvus::proto::schema::DataType::Array);
        child->set_element_type(milvus::proto::schema::DataType::Int64);
    }
    auto schema = Schema::ParseFrom(source);

    auto physical = std::make_shared<Schema>();
    physical->AddField(FieldMeta(FieldName("items"),
                                 FieldId(201),
                                 DataType::INT64,
                                 true,
                                 std::nullopt,
                                 "items"));
    physical->set_external_source(source.external_source());
    physical->set_external_spec(source.external_spec());
    const auto path = UniqueManifestTestPath("empty_external_struct_view");
    auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    constexpr int64_t rows = 8;
    milvus::test::V3SegmentTestData data(
        physical, 1, rows, 1, TestLocalPath, path, "items");
    ASSERT_EQ(data.NumColumnGroups(), 1);
    // Remove the payload. A correctly empty load scope must never open it,
    // even though the manifest still contains a real target Struct parent.
    const auto payload = data.GetColumnGroups()->at(0)->files.front().path;
    ASSERT_TRUE(fs->DeleteFile(payload).ok());
    auto layout =
        std::make_shared<const SealedFieldLayout>(schema, LoadScope({}));
    ASSERT_TRUE(layout->IsOrdinaryExternalStruct("items"));
    ASSERT_TRUE(
        layout->GetOrdinaryStructProjections(schema->get_field_ids()).empty());
    constexpr int64_t segment_id = 3199;
    ChunkedSegmentSealedImpl segment(
        layout, nullptr, SegcoreConfig::default_config(), segment_id);
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(segment_id);
    info.set_collectionid(1);
    info.set_partitionid(1);
    info.set_num_of_rows(rows);
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(data.ManifestPathJson());
    segment.SetLoadInfo(info);
    milvus::tracer::TraceContext trace_ctx;
    ASSERT_NO_THROW(segment.Load(trace_ctx, nullptr));
    const auto state = segment.TestGetPublishedStateSnapshot();
    EXPECT_EQ(state->runtime->fields.count(FieldId(201)), 0);
    EXPECT_EQ(state->runtime->fields.count(FieldId(202)), 0);
    EXPECT_FALSE(state->fields->has_field(FieldId(201)));
    EXPECT_FALSE(state->fields->has_field(FieldId(202)));
}

TEST(LazyManifest, MilvusTableRefreshWithoutSchemaLoadsNewBinding) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    policies.scalarIndexCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard warmup_guard(policies);
    const FieldId first(100), added(101), pk(102);
    auto source = std::make_shared<Schema>();
    source->AddField(FieldMeta(
        FieldName("first"), first, DataType::INT64, false, std::nullopt));
    auto expanded = std::make_shared<Schema>(*source);
    expanded->AddField(FieldMeta(
        FieldName("added"), added, DataType::INT64, false, std::nullopt));
    auto fs = GetDefaultArrowFileSystem();
    auto old_path = UniqueManifestTestPath("deferred_old");
    auto new_path = UniqueManifestTestPath("deferred_new");
    StorageV2TempDirGuard old_guard(fs, old_path), new_guard(fs, new_path);
    milvus::test::V3SegmentTestData old_data(
        source, 1, 8, 1, TestLocalPath, old_path, "100");
    milvus::test::V3SegmentTestData new_data(
        expanded, 1, 8, 1, TestLocalPath, new_path, "100|101");
    auto target = std::make_shared<Schema>(*expanded);
    target->set_external_source("s3://bucket/snapshot");
    target->set_external_spec(R"({"format":"milvus-table"})");
    target->AddField(FieldMeta(
        FieldName("__virtual_pk__"), pk, DataType::INT64, false, std::nullopt));
    target->set_primary_field_id(pk);
    target->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    target->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    auto segment = CreateSealedSegment(target, nullptr, 3198);
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(3198);
    info.set_collectionid(1);
    info.set_partitionid(1);
    info.set_num_of_rows(8);
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(old_data.ManifestPathJson());
    segment->SetLoadInfo(info);
    milvus::tracer::TraceContext trace;
    ASSERT_NO_THROW(segment->Load(trace, nullptr));
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    ASSERT_FALSE(sealed->HasFieldInLoadedManifest(added));
    // A second native caller must not silently discard an index for the newly
    // bound field while constructing its load-info cache from the old view.
    auto indexed_segment = CreateSealedSegment(target, nullptr, 3199);
    auto index_info = info;
    index_info.set_segmentid(3199);
    indexed_segment->SetLoadInfo(index_info);
    ASSERT_NO_THROW(indexed_segment->Load(trace, nullptr));
    auto* indexed =
        dynamic_cast<ChunkedSegmentSealedImpl*>(indexed_segment.get());
    ASSERT_NE(indexed, nullptr);
    index_info.set_manifest_path(new_data.ManifestPathJson());
    auto* missing_index = index_info.add_index_infos();
    missing_index->set_fieldid(added.get());
    missing_index->set_indexid(9001);
    missing_index->set_buildid(9002);
    missing_index->set_index_version(1);
    missing_index->set_enable_index(true);
    missing_index->add_index_file_paths(new_path + "/missing-index");
    auto* type = missing_index->add_index_params();
    type->set_key("index_type");
    type->set_value("INVERTED");
    auto* priority = missing_index->add_index_params();
    priority->set_key(milvus::LOAD_PRIORITY);
    priority->set_value("HIGH");
    milvus::OpContext index_ctx;
    EXPECT_THROW(indexed->Reopen(&index_ctx, index_info), SegcoreError);
    EXPECT_FALSE(indexed->HasFieldInLoadedManifest(added));
    info.set_manifest_path(new_data.ManifestPathJson());
    milvus::OpContext ctx;
    ASSERT_NO_THROW(sealed->Reopen(&ctx, info));
    auto state = sealed->TestGetPublishedStateSnapshot();
    EXPECT_TRUE(state->load_info->HasFieldInSchema(added));
    ASSERT_TRUE(state->runtime->fields.count(added));
    int64_t offsets[] = {0, 2, 7};
    auto values = segment->bulk_subscript(nullptr, added, offsets, 3);
    ASSERT_EQ(values->scalars().long_data().data_size(), 3);
    EXPECT_EQ(values->scalars().long_data().data(1), 2);
}

TEST(LazyManifest, VortexColumnGroupLoadsEncryptedWithCipherPlugin) {
    struct FixedDecryptor : storage::plugin::IDecryptor {
        explicit FixedDecryptor(std::string key) : key_(std::move(key)) {
        }
        std::string
        Decrypt(const std::string& ciphertext) const override {
            return ciphertext;
        }
        std::string
        Decrypt(std::string_view ciphertext) const override {
            return std::string(ciphertext);
        }
        std::string
        Decrypt(const void* data, size_t len) const override {
            return std::string(static_cast<const char*>(data), len);
        }
        std::string
        GetKey() const override {
            return key_;
        }
        std::string key_;
    };

    struct FixedCipherPlugin : storage::plugin::ICipherPlugin {
        FixedCipherPlugin(int64_t ez_id,
                          int64_t collection_id,
                          std::string edek,
                          std::string dek)
            : ez_id_(ez_id),
              collection_id_(collection_id),
              edek_(std::move(edek)),
              dek_(std::move(dek)) {
        }
        std::string
        getPluginName() const override {
            return "CipherPlugin";
        }
        void
        Update(int64_t, int64_t, const std::string&) override {
        }
        std::pair<std::shared_ptr<storage::plugin::IEncryptor>, std::string>
        GetEncryptor(int64_t, int64_t) const override {
            return {nullptr, {}};
        }
        std::shared_ptr<storage::plugin::IDecryptor>
        GetDecryptor(int64_t ez_id,
                     int64_t collection_id,
                     const std::string& safe_key) const override {
            if (ez_id == ez_id_ && collection_id == collection_id_ &&
                safe_key == edek_) {
                return std::make_shared<FixedDecryptor>(dek_);
            }
            return nullptr;
        }
        std::pair<std::shared_ptr<storage::plugin::IEncryptor>, std::string>
        GetEncryptorForKeyset(int64_t, int64_t, const std::string&) override {
            return {nullptr, {}};
        }
        std::shared_ptr<storage::plugin::IDecryptor>
        GetDecryptorForKeyset(int64_t,
                              int64_t,
                              const std::string&,
                              const std::string&) const override {
            return nullptr;
        }
        int64_t ez_id_;
        int64_t collection_id_;
        std::string edek_;
        std::string dek_;
    };

    constexpr int64_t kEzId = 17;
    constexpr int64_t kCollectionId = 23;
    const std::string kEdek = "vortex-test-edek";
    const std::string kDek = "0123456789abcdef";

    auto& loader = storage::PluginLoader::GetInstance();
    auto prev_plugin = loader.getCipherPlugin();
    auto restore_plugin =
        folly::makeGuard([&loader, prev = std::move(prev_plugin)] {
            loader.unregisterPluginForTest("CipherPlugin");
            if (prev) {
                loader.registerPluginForTest(prev);
            }
        });
    loader.registerPluginForTest(
        std::make_shared<FixedCipherPlugin>(kEzId, kCollectionId, kEdek, kDek));

    const FieldId pk_id(100);
    const FieldId text_id(101);
    proto::schema::CollectionSchema schema_proto;
    auto* zone = schema_proto.add_properties();
    zone->set_key("cipher.ezID");
    zone->set_value(std::to_string(kEzId));

    auto* pk_field = schema_proto.add_fields();
    pk_field->set_fieldid(pk_id.get());
    pk_field->set_name("pk");
    pk_field->set_data_type(proto::schema::DataType::Int64);
    pk_field->set_is_primary_key(true);

    auto* text_field = schema_proto.add_fields();
    text_field->set_fieldid(text_id.get());
    text_field->set_name("text");
    text_field->set_data_type(proto::schema::DataType::VarChar);
    auto* max_len = text_field->add_type_params();
    max_len->set_key("max_length");
    max_len->set_value("256");
    auto* local_fmt = text_field->add_type_params();
    local_fmt->set_key(LOCAL_FORMAT_KEY);
    local_fmt->set_value(LOCAL_FORMAT_VORTEX);

    const auto schema = Schema::ParseFrom(schema_proto);
    ASSERT_TRUE(schema->has_encryption_zone());

    const auto path = UniqueManifestTestPath("vortex_cmek_sealed");
    const auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, path);
    ASSERT_TRUE(fs->CreateDir(path).ok());

    auto enc_props =
        *storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    enc_props[PROPERTY_WRITER_ENC_ENABLE] = true;
    enc_props[PROPERTY_WRITER_ENC_KEY] = arrow::util::base64_encode(kDek);
    enc_props[PROPERTY_WRITER_ENC_META] =
        storage::EncodeKeyMetadata(kEzId, kCollectionId, kEdek);
    enc_props[PROPERTY_WRITER_ENC_ALGORITHM] = std::string("AES_GCM_V1");
    auto enc_props_ptr =
        std::make_shared<const milvus_storage::api::Properties>(enc_props);

    constexpr int64_t kRows = 8;
    arrow::Int64Builder pk_builder;
    arrow::StringBuilder text_builder;
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(pk_builder.Append(i + 100).ok());
        ASSERT_TRUE(text_builder.Append("secret_" + std::to_string(i)).ok());
    }
    std::shared_ptr<arrow::Array> pk_arr, text_arr;
    ASSERT_TRUE(pk_builder.Finish(&pk_arr).ok());
    ASSERT_TRUE(text_builder.Finish(&text_arr).ok());

    auto write_group = [&](const std::string& filename,
                           const std::shared_ptr<arrow::RecordBatch>& batch) {
        auto writer =
            milvus_storage::vortex::VortexFileWriter::Open(
                fs, batch->schema(), path + "/" + filename, enc_props_ptr)
                .ValueOrDie();
        EXPECT_TRUE(writer->Write(batch).ok());
        auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
        group->columns = batch->schema()->field_names();
        group->format = LOON_FORMAT_VORTEX;
        group->files = {writer->Close().ValueOrDie()};
        return group;
    };

    auto pk_group = write_group(
        "pk.vortex",
        arrow::RecordBatch::Make(
            arrow::schema({arrow::field(
                std::to_string(pk_id.get()), arrow::int64(), false)}),
            kRows,
            {pk_arr}));
    auto text_group = write_group(
        "text.vortex",
        arrow::RecordBatch::Make(
            arrow::schema({arrow::field(
                std::to_string(text_id.get()), arrow::utf8(), false)}),
            kRows,
            {text_arr}));

    auto txn = milvus_storage::api::transaction::Transaction::Open(fs, path)
                   .ValueOrDie();
    txn->AppendFiles({pk_group, text_group});

    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(3201);
    info.set_collectionid(kCollectionId);
    info.set_num_of_rows(kRows);
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(nlohmann::json({{"base_path", path},
                                           {"ver", txn->Commit().ValueOrDie()}})
                               .dump());

    const LoadScope scope({pk_id.get(), text_id.get()});
    ChunkedSegmentSealedImpl segment(
        std::make_shared<const SealedFieldLayout>(schema, scope),
        nullptr,
        SegcoreConfig::default_config(),
        info.segmentid());
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    const auto state = segment.TestGetPublishedStateSnapshot();
    ASSERT_NE(dynamic_cast<const VortexColumn*>(
                  state->runtime->fields.at(text_id).get()),
              nullptr);

    int64_t offsets[] = {0, 3, 7};
    auto result = segment.bulk_subscript(nullptr, text_id, offsets, 3);
    ASSERT_EQ(result->scalars().string_data().data_size(), 3);
    EXPECT_EQ(result->scalars().string_data().data(0), "secret_0");
    EXPECT_EQ(result->scalars().string_data().data(1), "secret_3");
    EXPECT_EQ(result->scalars().string_data().data(2), "secret_7");
}

TEST(LazyManifest, EncryptedTextLobReadsAndIndexBuild) {
    struct FixedDecryptor : storage::plugin::IDecryptor {
        explicit FixedDecryptor(std::string key) : key_(std::move(key)) {
        }
        std::string
        Decrypt(const std::string& ciphertext) const override {
            return ciphertext;
        }
        std::string
        Decrypt(std::string_view ciphertext) const override {
            return std::string(ciphertext);
        }
        std::string
        Decrypt(const void* data, size_t len) const override {
            return std::string(static_cast<const char*>(data), len);
        }
        std::string
        GetKey() const override {
            return key_;
        }
        std::string key_;
    };

    struct ToggleCipherPlugin : storage::plugin::ICipherPlugin {
        ToggleCipherPlugin(int64_t ez_id,
                           int64_t collection_id,
                           std::string edek,
                           std::string dek)
            : ez_id_(ez_id),
              collection_id_(collection_id),
              edek_(std::move(edek)),
              dek_(std::move(dek)) {
        }
        std::string
        getPluginName() const override {
            return "CipherPlugin";
        }
        void
        Update(int64_t, int64_t, const std::string&) override {
        }
        std::pair<std::shared_ptr<storage::plugin::IEncryptor>, std::string>
        GetEncryptor(int64_t, int64_t) const override {
            return {nullptr, {}};
        }
        std::shared_ptr<storage::plugin::IDecryptor>
        GetDecryptor(int64_t ez_id,
                     int64_t collection_id,
                     const std::string& safe_key) const override {
            if (fail_transient) {
                ThrowInfo(ErrorCode::StorageTransientError,
                          "kms transient failure");
            }
            if (ez_id == ez_id_ && collection_id == collection_id_ &&
                safe_key == edek_) {
                return std::make_shared<FixedDecryptor>(dek_);
            }
            return nullptr;
        }
        std::pair<std::shared_ptr<storage::plugin::IEncryptor>, std::string>
        GetEncryptorForKeyset(int64_t, int64_t, const std::string&) override {
            return {nullptr, {}};
        }
        std::shared_ptr<storage::plugin::IDecryptor>
        GetDecryptorForKeyset(int64_t,
                              int64_t,
                              const std::string&,
                              const std::string&) const override {
            return nullptr;
        }
        int64_t ez_id_;
        int64_t collection_id_;
        std::string edek_;
        std::string dek_;
        mutable bool fail_transient = false;
    };

    constexpr int64_t kEzId = 19;
    constexpr int64_t kCollectionId = 29;
    const std::string kEdek = "text-lob-edek";
    const std::string kDek = "0123456789abcdef";

    auto& loader = storage::PluginLoader::GetInstance();
    auto prev_plugin = loader.getCipherPlugin();
    auto restore_plugin =
        folly::makeGuard([&loader, prev = std::move(prev_plugin)] {
            loader.unregisterPluginForTest("CipherPlugin");
            if (prev) {
                loader.registerPluginForTest(prev);
            }
            GetGlobalTextColumnCache().Clear();
        });
    auto cipher =
        std::make_shared<ToggleCipherPlugin>(kEzId, kCollectionId, kEdek, kDek);
    loader.registerPluginForTest(cipher);

    const FieldId pk_id(100);
    const FieldId text_id(101);
    proto::schema::CollectionSchema schema_proto;
    auto* zone = schema_proto.add_properties();
    zone->set_key("cipher.ezID");
    zone->set_value(std::to_string(kEzId));

    auto* pk_field = schema_proto.add_fields();
    pk_field->set_fieldid(pk_id.get());
    pk_field->set_name("pk");
    pk_field->set_data_type(proto::schema::DataType::Int64);
    pk_field->set_is_primary_key(true);

    auto* text_field = schema_proto.add_fields();
    text_field->set_fieldid(text_id.get());
    text_field->set_name("doc");
    text_field->set_data_type(proto::schema::DataType::Text);
    auto* enable_match = text_field->add_type_params();
    enable_match->set_key("enable_match");
    enable_match->set_value("true");
    auto* enable_analyzer = text_field->add_type_params();
    enable_analyzer->set_key("enable_analyzer");
    enable_analyzer->set_value("true");

    const auto schema = Schema::ParseFrom(schema_proto);
    ASSERT_TRUE(schema->has_encryption_zone());

    const auto partition_path = UniqueManifestTestPath("text_cmek_part");
    const auto seg_path = partition_path + "/3202";
    const auto lob_path =
        partition_path + "/lobs/" + std::to_string(text_id.get());
    const auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, partition_path);
    ASSERT_TRUE(fs->CreateDir(partition_path).ok());

    auto enc_props =
        *storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    enc_props[PROPERTY_WRITER_POLICY] =
        std::string(LOON_COLUMN_GROUP_POLICY_SINGLE);
    enc_props[PROPERTY_WRITER_FORMAT] = std::string(LOON_FORMAT_PARQUET);
    enc_props[PROPERTY_WRITER_ENC_ENABLE] = true;
    enc_props[PROPERTY_WRITER_ENC_KEY] = arrow::util::base64_encode(kDek);
    enc_props[PROPERTY_WRITER_ENC_META] =
        storage::EncodeKeyMetadata(kEzId, kCollectionId, kEdek);
    enc_props[PROPERTY_WRITER_ENC_ALGORITHM] = std::string("AES_GCM_V1");
    auto enc_props_ptr =
        std::make_shared<const milvus_storage::api::Properties>(enc_props);

    const std::string unique_token = "zzcmeklobtoken937";
    const std::vector<std::string> expected_texts = {
        "short inline",
        std::string(2048, 'q') + " " + unique_token,
        "tail inline",
    };
    arrow::Int64Builder pk_builder;
    arrow::StringBuilder text_builder;
    for (size_t i = 0; i < expected_texts.size(); ++i) {
        ASSERT_TRUE(pk_builder.Append(static_cast<int64_t>(i + 1)).ok());
        ASSERT_TRUE(text_builder.Append(expected_texts[i]).ok());
    }
    auto arrow_schema = arrow::schema({
        arrow::field(std::to_string(pk_id.get()),
                     arrow::int64(),
                     false,
                     arrow::key_value_metadata({"PARQUET:field_id"},
                                               {std::to_string(pk_id.get())})),
        arrow::field(
            std::to_string(text_id.get()),
            arrow::utf8(),
            false,
            arrow::key_value_metadata({"PARQUET:field_id"},
                                      {std::to_string(text_id.get())})),
    });
    auto batch = arrow::RecordBatch::Make(
        arrow_schema,
        static_cast<int64_t>(expected_texts.size()),
        {pk_builder.Finish().ValueOrDie(), text_builder.Finish().ValueOrDie()});

    milvus_storage::segment::SegmentWriterConfig writer_cfg;
    writer_cfg.segment_path = seg_path;
    writer_cfg.properties = enc_props_ptr;
    milvus_storage::lob_column::LobColumnConfig lob_cfg;
    lob_cfg.field_id = text_id.get();
    lob_cfg.lob_base_path = lob_path;
    lob_cfg.inline_threshold = 64;
    lob_cfg.max_lob_file_bytes = 1 << 20;
    lob_cfg.flush_threshold_bytes = 1 << 20;
    writer_cfg.lob_columns[text_id.get()] = lob_cfg;

    auto writer = milvus_storage::segment::SegmentWriter::Create(
                      fs, arrow_schema, writer_cfg)
                      .ValueOrDie();
    ASSERT_TRUE(writer->Write(batch).ok());
    auto write_out = writer->Close().ValueOrDie();
    ASSERT_EQ(write_out.lob_files.size(), 1u);

    auto txn = milvus_storage::api::transaction::Transaction::Open(fs, seg_path)
                   .ValueOrDie();
    txn->AppendFiles(*write_out.column_groups);
    for (const auto& lob_file : write_out.lob_files) {
        txn->AddLobFile(lob_file);
    }
    const auto manifest_path =
        nlohmann::json(
            {{"base_path", seg_path}, {"ver", txn->Commit().ValueOrDie()}})
            .dump();

    // 1. Manifest TEXT reader (index-build path in storage/Util.cpp).
    storage::FieldDataMeta field_meta{
        kCollectionId, 1, 3202, text_id.get(), *text_field};
    auto manifest_texts = storage::GetTextFieldDatasFromManifest(
        manifest_path,
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties(),
        field_meta);
    ASSERT_EQ(manifest_texts.size(), 1u);
    ASSERT_EQ(manifest_texts[0]->get_num_rows(),
              static_cast<int64_t>(expected_texts.size()));
    for (size_t i = 0; i < expected_texts.size(); ++i) {
        EXPECT_EQ(
            *static_cast<const std::string*>(manifest_texts[0]->RawValue(i)),
            expected_texts[i]);
    }

    // 2. Sealed segment sync bulk_subscript + async views + CreateTextIndex.
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(3202);
    info.set_collectionid(kCollectionId);
    info.set_num_of_rows(static_cast<int64_t>(expected_texts.size()));
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(manifest_path);

    const LoadScope scope({pk_id.get(), text_id.get()});
    ChunkedSegmentSealedImpl segment(
        std::make_shared<const SealedFieldLayout>(schema, scope),
        nullptr,
        SegcoreConfig::default_config(),
        info.segmentid());
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    int64_t offsets[] = {0, 1, 2};
    auto sync_res = segment.bulk_subscript(nullptr, text_id, offsets, 3);
    ASSERT_EQ(sync_res->scalars().string_data().data_size(), 3);
    for (size_t i = 0; i < expected_texts.size(); ++i) {
        EXPECT_EQ(sync_res->scalars().string_data().data(i), expected_texts[i]);
    }

    // Async views path (used by SegmentGrep).
    auto snapshot = segment.TestGetPublishedStateSnapshot();
    auto async_batch = cachinglayer::SemiInlineGet(
        segment.bulk_subscript_text_views_async_from_state(
            snapshot, nullptr, text_id, offsets, 3, nullptr));
    ASSERT_EQ(async_batch.payload.values.size(), 3u);
    for (size_t i = 0; i < expected_texts.size(); ++i) {
        EXPECT_EQ(async_batch.payload.values[i], expected_texts[i]);
    }

    // In-segment text index built during Load must have decoded the encrypted LOB.
    const auto capability = segment.ResolveIndexCapability(nullptr, text_id);
    std::optional<segcore::IndexKey> text_key;
    for (const auto& entry : capability.entries()) {
        if (entry.caps.text_match) {
            text_key = entry.key;
            break;
        }
    }
    ASSERT_TRUE(text_key.has_value());
    auto reader_pin = segment.CreateIndexReader(nullptr, *text_key);
    ASSERT_TRUE(static_cast<bool>(reader_pin));
    const auto* text_reader =
        dynamic_cast<const index::ITextMatchReader*>(reader_pin.get());
    ASSERT_NE(text_reader, nullptr);
    auto hits = text_reader->MatchQuery(unique_token, 1);
    ASSERT_EQ(hits.size(), expected_texts.size());
    EXPECT_FALSE(hits[0]);
    EXPECT_TRUE(hits[1]);
    EXPECT_FALSE(hits[2]);

    // 3. Transient KMS error during cold LOB read preserves StorageTransientError.
    GetGlobalTextColumnCache().Clear();
    cipher->fail_transient = true;
    int64_t external_only[] = {1};
    try {
        (void)segment.bulk_subscript(nullptr, text_id, external_only, 1);
        FAIL() << "expected StorageTransientError";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::StorageTransientError);
    }
}
