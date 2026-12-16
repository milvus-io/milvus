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
#include <arrow/c/bridge.h>
#include <arrow/array/array_base.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/filesystem/mockfs.h>
#include <arrow/record_batch.h>
#include <arrow/type_fwd.h>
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
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>
#include "milvus-storage/ffi_internal/bridge.h"
#include "futures/future_c.h"
#include "segcore/Collection.h"
#include "segcore/SourceLocationMap.h"
#include "segcore/segment_c.h"
#include "segcore/default_fs.h"
#include "segcore/external_utils_c.h"
#include "segcore/segment_c.h"
#include "futures/future_c.h"
#include "segcore/retrieve_result_export_c.h"

#include "NamedType/named_type_impl.hpp"
#include "cachinglayer/Manager.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/TieredStorageConfig.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Geometry.h"
#include "common/JsonCastType.h"
#include "common/LoadInfo.h"
#include "common/OpContext.h"
#include "common/PrometheusClient.h"
#include "common/Schema.h"
#include "common/Span.h"
#include "common/SystemProperty.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/VirtualPK.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/Task.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "index/Meta.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/index/index_factory.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/format/vortex/vortex_translater.h"
#include "milvus-storage/format/vortex/vortex_writer.h"
#include "milvus-storage/packed/writer.h"
#include "milvus-storage/reader.h"
#include "milvus-storage/transaction/transaction.h"
#include "mmap/ColumnGetter.h"
#include "mmap/ChunkedColumnGroup.h"
#include "mmap/VortexColumn.h"
#include "pb/cgo_msg.pb.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "query/PlanProto.h"
#include "segcore/SegmentResourceEstimator.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "storage/LoadConfig.h"
#include "segcore/SegmentSealed.h"
#include "segcore/search_result_export_c.h"
#include "segcore/segcore_init_c.h"
#include "segcore/Types.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "storage/FileManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/external_spec_c.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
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
        milvus::cachinglayer::CacheWarmupPolicies warmup_policies,
        std::optional<std::chrono::milliseconds> timeout = std::nullopt)
        : previous_(milvus::cachinglayer::TieredStorageConfig::GetInstance()
                        .GetSnapshot()) {
        milvus::cachinglayer::Manager::UpdateConfig(
            previous_.loading_timeout,
            timeout.value_or(previous_.warmup_loading_timeout),
            previous_.storage_usage_tracking_enabled,
            warmup_policies);
    }

    explicit CacheWarmupPolicyGuard(std::chrono::milliseconds timeout)
        : CacheWarmupPolicyGuard(
              milvus::cachinglayer::TieredStorageConfig::GetInstance()
                  .warmup_policies(),
              timeout) {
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

auto
EnableLazyIndexSlots() {
    auto& config = SegcoreConfig::default_config();
    const auto previous = config.get_lazy_index_slot_enabled();
    config.set_lazy_index_slot_enabled(true);
    return folly::makeGuard([previous] {
        SegcoreConfig::default_config().set_lazy_index_slot_enabled(previous);
    });
}

CacheWarmupPolicyGuard
DisableNodeIndexWarmup() {
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.vectorIndexCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    policies.scalarIndexCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
    return CacheWarmupPolicyGuard(policies);
}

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
    get_record_batch_reader(const std::string& predicate) const override {
        return reader_->get_record_batch_reader(predicate);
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

class SourceLocationOutputTest : public testing::Test {
 protected:
    class TestSegment : public ChunkedSegmentSealedImpl {
     public:
        using ChunkedSegmentSealedImpl::check_search;
        using ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl;
    };

    static constexpr int64_t kSegmentId = 3198;
    const FieldId pk_{100};
    const FieldId locator_{102};
    const std::string first_ = "s3://endpoint/bucket/first%20file.parquet";
    const std::string second_ = "s3://endpoint/bucket/second.parquet";

    static SchemaPtr
    MakeSchema(bool enabled) {
        proto::schema::CollectionSchema wire;
        wire.set_external_source("s3://bucket/path");
        wire.set_external_spec(R"({"format":"parquet"})");
        auto* property = wire.add_properties();
        property->set_key("external.no_raw_data_mode");
        property->set_value(enabled ? "true" : "false");
        auto* pk = wire.add_fields();
        pk->set_fieldid(100);
        pk->set_name("__virtual_pk__");
        pk->set_data_type(proto::schema::DataType::Int64);
        pk->set_is_primary_key(true);
        pk->set_autoid(true);
        auto* number = wire.add_fields();
        number->set_fieldid(101);
        number->set_name("number");
        number->set_external_field("number");
        number->set_data_type(proto::schema::DataType::Int64);
        auto* locator = wire.add_fields();
        locator->set_fieldid(102);
        locator->set_name("__source_location__");
        if (!enabled) {
            locator->set_external_field("location");
        }
        locator->set_data_type(proto::schema::DataType::VarChar);
        auto* length = locator->add_type_params();
        length->set_key("max_length");
        length->set_value("8192");
        return Schema::ParseFrom(wire);
    }

    proto::segcore::SegmentLoadInfo
    WriteManifest(const std::string& path,
                  const std::string& first,
                  const std::string& column = "number",
                  bool with_vector = false) {
        auto source = std::make_shared<milvus_storage::api::ColumnGroup>();
        source->columns = {column};
        if (with_vector) {
            source->columns.push_back("source_vector");
        }
        source->format = LOON_FORMAT_PARQUET;
        auto& left = source->files.emplace_back();
        left.path = first;
        left.start_index = 8;
        left.end_index = 11;
        auto& right = source->files.emplace_back();
        right.path = second_;
        right.start_index = 17;
        right.end_index = 18;
        auto transaction = milvus_storage::api::transaction::Transaction::Open(
                               GetDefaultArrowFileSystem(), path)
                               .ValueOrDie();
        const milvus_storage::api::ColumnGroups groups{source};
        transaction->AppendFiles(groups);
        auto version = transaction->Commit().ValueOrDie();

        proto::segcore::SegmentLoadInfo info;
        info.set_segmentid(kSegmentId);
        info.set_collectionid(1);
        info.set_partitionid(1);
        info.set_commit_timestamp(1);
        info.set_num_of_rows(4);
        info.set_storageversion(STORAGE_V3);
        info.set_manifest_path(
            nlohmann::json({{"base_path", path}, {"ver", version}}).dump());
        return info;
    }

    SchemaPtr
    VectorSchema() {
        auto schema = std::make_shared<Schema>(*schema_);
        schema->AddField(FieldMeta(FieldName("vector"),
                                   FieldId(103),
                                   DataType::VECTOR_FLOAT,
                                   8,
                                   knowhere::metric::L2,
                                   true,
                                   std::nullopt,
                                   "source_vector"));
        return schema;
    }

    proto::segcore::SegmentLoadInfo
    WriteIndexedManifest(const std::string& path,
                         bool all_null,
                         const std::string& index_warmup = "disable") {
        auto info = WriteManifest(path + "/manifest", first_, "number", true);
        const auto version =
            knowhere::Version::GetCurrentVersion().VersionNumber();
        auto adapted = index::AdaptIndexType({
            .index_type = "HNSW",
            .field_type = DataType::VECTOR_FLOAT,
            .index_engine_version = version,
            .params = Config{{index::METRIC_TYPE, "L2"},
                             {DIM_KEY, 8},
                             {INDEX_NUM_ROWS_KEY, 4},
                             {NUM_ROWS_KEY, 4},
                             {"nullable", true},
                             {"M", 4},
                             {"efConstruction", 16}},
        });
        auto builder =
            index::BuilderRegistry<index::VectorBuildInput<float>>::Instance()
                .Create(adapted.family, adapted.params);
        const bool validity[] = {!all_null, false, !all_null, !all_null};
        std::vector<float> values(all_null ? 0 : 24);
        for (size_t i = 0; i < values.size(); ++i) {
            values[i] = static_cast<float>(i / 8);
        }
        auto artifact = std::move(*builder).Build({
            .physical_values = values,
            .logical_rows = 4,
            .physical_rows = all_null ? 0 : 3,
            .dim = 8,
            .parent_validity = ValidityView::FromExpanded(validity),
        });
        auto config = std::make_shared<milvus_storage::api::Properties>();
        (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*config)[PROPERTY_FS_ROOT_PATH] = path + "/objects/";
        boost::filesystem::create_directories(path + "/objects/");
        const auto build_id =
            static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
            100000;
        storage::FileManagerContext context(
            {1, 1, kSegmentId, 103},
            {kSegmentId, 103, build_id, 1},
            storage::CreateChunkManager(config),
            storage::InitArrowFileSystem(config));
        storage::V1DiskSink sink(context);
        artifact->Serialize(sink);
        const auto stats = sink.Finish();
        auto* stored = info.add_index_infos();
        stored->set_fieldid(103);
        stored->set_indexid(build_id);
        stored->set_buildid(build_id);
        stored->set_index_version(1);
        stored->set_current_index_version(version);
        stored->set_num_rows(4);
        stored->set_enable_index(true);
        stored->set_index_size(stats.MemSize());
        for (const auto& file : stats.Files()) {
            stored->add_index_file_paths(file.file_name);
        }
        for (const auto& [key, value] : adapted.params.items()) {
            auto* param = stored->add_index_params();
            param->set_key(key);
            param->set_value(value.is_string() ? value.get<std::string>()
                                               : value.dump());
        }
        if (!index_warmup.empty()) {
            auto* warmup = stored->add_index_params();
            warmup->set_key(index::WARMUP);
            warmup->set_value(index_warmup);
        }
        auto* priority = stored->add_index_params();
        priority->set_key(milvus::LOAD_PRIORITY);
        priority->set_value("HIGH");
        sink.ReleaseLocalStaging();
        return info;
    }

    void
    SetUp() override {
        auto policies =
            cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
        policies.scalarFieldCacheWarmupPolicy =
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        warmup_ = std::make_unique<CacheWarmupPolicyGuard>(policies);
        segment_.SetLoadInfo(WriteManifest(path_ + "/original", first_));
        tracer::TraceContext trace;
        segment_.Load(trace, nullptr);
    }

    void
    TearDown() override {
        (void)GetDefaultArrowFileSystem()->DeleteDir(path_);
    }

    const std::string path_ = UniqueManifestTestPath("source_location");
    LazyColumnGroupGuard lazy_{true};
    std::unique_ptr<CacheWarmupPolicyGuard> warmup_;
    SchemaPtr schema_ = MakeSchema(true);
    TestSegment segment_{
        schema_, nullptr, SegcoreConfig::default_config(), kSegmentId};
};

TEST_F(SourceLocationOutputTest, BulkPreservesOffsetOrderAndDuplicates) {
    const int64_t offsets[] = {3, 2, 0, 3};
    auto data = segment_.bulk_subscript(nullptr, locator_, offsets, 4);
    ASSERT_NE(data, nullptr);
    ASSERT_EQ(data->field_id(), locator_.get());
    ASSERT_EQ(data->type(), proto::schema::DataType::VarChar);
    EXPECT_EQ(data->valid_data_size(), 0);
    const auto& strings = data->scalars().string_data();
    ASSERT_EQ(strings.data_size(), 4);
    EXPECT_EQ(strings.data(0), second_ + "#row=17");
    EXPECT_EQ(strings.data(1), first_ + "#row=10");
    EXPECT_EQ(strings.data(2), first_ + "#row=8");
    EXPECT_EQ(strings.data(3), second_ + "#row=17");
}

TEST_F(SourceLocationOutputTest, CancellationStopsLargeLocatorBatch) {
    constexpr int64_t count = 1 << 20;
    const std::vector<int64_t> offsets(count, 0);
    const auto saved = SegcoreConfig::get_max_output_size();
    auto restore =
        folly::makeGuard([saved] { SegcoreSetMaxOutputSize(saved); });
    SegcoreSetMaxOutputSize(count * (first_.size() + 6));

    folly::CancellationSource cancellation;
    OpContext context(cancellation.getToken());
    std::promise<void> started;
    auto running = std::async(std::launch::async, [&] {
        started.set_value();
        return segment_.bulk_subscript(
            &context, locator_, offsets.data(), count);
    });
    started.get_future().wait();
    // Leave the batch running before cancelling, rather than exercising only
    // the entry-point check for an already-cancelled request.
    EXPECT_EQ(running.wait_for(std::chrono::milliseconds(5)),
              std::future_status::timeout);
    cancellation.requestCancellation();
    try {
        running.get();
        FAIL() << "locator materialization ignored cancellation";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }

    auto retry = segment_.bulk_subscript(nullptr, locator_, offsets.data(), 1);
    ASSERT_NE(retry, nullptr);
    ASSERT_EQ(retry->scalars().string_data().data_size(), 1);
    EXPECT_EQ(retry->scalars().string_data().data(0), first_ + "#row=8");
}

TEST_F(SourceLocationOutputTest, SearchFillUsesPinnedLocationAfterReopen) {
    query::Plan plan(schema_);
    plan.target_entries_ = {locator_};
    SearchResult results;
    results.read_snapshot_ = segment_.CaptureReadSnapshot();
    results.segment_ = &segment_;
    results.seg_offsets_ = {2};
    results.distances_ = {0};
    const auto replacement = "s3://endpoint/bucket/replacement.parquet";
    OpContext context;
    segment_.Reopen(&context, WriteManifest(path_ + "/next", replacement));

    segment_.TestFillTargetEntry(&plan, results);
    auto& pinned = results.output_fields_data_.at(locator_);
    ASSERT_EQ(pinned->scalars().string_data().data_size(), 1);
    EXPECT_EQ(pinned->scalars().string_data().data(0), first_ + "#row=10");
    auto current = segment_.bulk_subscript(
        nullptr, locator_, results.seg_offsets_.data(), 1);
    ASSERT_EQ(current->scalars().string_data().data_size(), 1);
    EXPECT_EQ(current->scalars().string_data().data(0),
              std::string(replacement) + "#row=10");
}

TEST_F(SourceLocationOutputTest, RejectsMalformedReopenBeforePublication) {
    auto previous = segment_.TestGetPublishedStateSnapshot();
    OpContext context;
    auto invalid = WriteManifest(path_ + "/invalid", first_);
    invalid.set_num_of_rows(5);
    try {
        segment_.Reopen(&context, std::move(invalid));
        FAIL() << "expected a locator range mismatch";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    auto after = segment_.TestGetPublishedStateSnapshot();
    EXPECT_EQ(after, previous);
    const int64_t offset = 2;
    auto data = segment_.bulk_subscript(nullptr, locator_, &offset, 1);
    ASSERT_EQ(data->scalars().string_data().data_size(), 1);
    EXPECT_EQ(data->scalars().string_data().data(0), first_ + "#row=10");
}

TEST_F(SourceLocationOutputTest, RetrieveWithTakeReturnsPkAndLocator) {
    segment_.SetUseTakeForOutputForTesting(true);
    query::RetrievePlan plan(schema_);
    plan.field_ids_ = {pk_, locator_};
    const int64_t offsets[] = {0, 3};
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    static_cast<const SegmentInternalInterface&>(segment_).FillTargetEntry(
        nullptr, &plan, results, offsets, 2, false, true);
    ASSERT_EQ(results->fields_data_size(), 2);
    ASSERT_EQ(results->ids().int_id().data_size(), 2);
    EXPECT_EQ(results->fields_data(0).field_id(), pk_.get());
    EXPECT_EQ(results->fields_data(1).field_id(), locator_.get());
    const auto& strings = results->fields_data(1).scalars().string_data();
    ASSERT_EQ(strings.data_size(), 2);
    EXPECT_EQ(strings.data(0), first_ + "#row=8");
    EXPECT_EQ(strings.data(1), second_ + "#row=17");
}

TEST_F(SourceLocationOutputTest, EmptySearchProducesTypedLocator) {
    query::Plan plan(schema_);
    plan.target_entries_ = {locator_};
    SearchResult results;
    segment_.TestFillTargetEntry(&plan, results);
    const auto& data = results.output_fields_data_.at(locator_);
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(data->field_id(), locator_.get());
    EXPECT_EQ(data->type(), proto::schema::DataType::VarChar);
    EXPECT_TRUE(data->scalars().has_string_data());
    EXPECT_EQ(data->scalars().string_data().data_size(), 0);
}

TEST_F(SourceLocationOutputTest, OrderedExportRejectsSmallBudget) {
    query::RetrievePlan plan(schema_);
    plan.field_ids_ = {locator_};
    auto retained = segment_.PinReadState();
    CSegmentInterface c_segment = retained.get();
    const int32_t index = 0;
    const int64_t offset = 0;
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillRetrieveFieldsOrdered(&c_segment,
                                            1,
                                            &plan,
                                            &index,
                                            &offset,
                                            1,
                                            0,
                                            &out_schema,
                                            &out_array,
                                            nullptr);
    EXPECT_EQ(status.error_code, InvalidParameter);
    EXPECT_EQ(out_schema.release, nullptr);
    EXPECT_EQ(out_array.release, nullptr);
    if (status.error_code != Success) {
        EXPECT_NE(std::string(status.error_msg).find("output byte budget"),
                  std::string::npos);
        free(const_cast<char*>(status.error_msg));
    }

    auto neg_status = FillRetrieveFieldsOrdered(&c_segment,
                                                1,
                                                &plan,
                                                &index,
                                                &offset,
                                                1,
                                                -1,
                                                &out_schema,
                                                &out_array,
                                                nullptr);
    EXPECT_EQ(neg_status.error_code, UnexpectedError);
    EXPECT_EQ(out_schema.release, nullptr);
    EXPECT_EQ(out_array.release, nullptr);
    if (neg_status.error_code != Success) {
        EXPECT_NE(std::string(neg_status.error_msg)
                      .find("negative output byte budget"),
                  std::string::npos);
        free(const_cast<char*>(neg_status.error_msg));
    }
}

TEST_F(SourceLocationOutputTest, RejectsLocatorInForgedOrderByPlan) {
    proto::plan::PlanNode wire;
    wire.add_output_field_ids(pk_.get());
    wire.mutable_query()->set_limit(2);
    wire.mutable_query()->add_order_by_fields()->set_field_id(locator_.get());
    query::ProtoParser parser(schema_);
    try {
        auto plan = parser.CreateRetrievePlan(wire);
        FAIL() << "expected to reject a source locator sort key";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), InvalidParameter);
    }
}

TEST_F(SourceLocationOutputTest, OrderByDeferredOutputRetainsPipelineSnapshot) {
    proto::plan::PlanNode wire;
    wire.add_output_field_ids(pk_.get());
    wire.add_output_field_ids(locator_.get());
    wire.mutable_query()->set_limit(2);
    auto* order = wire.mutable_query()->add_order_by_fields();
    order->set_field_id(pk_.get());
    order->set_ascending(true);
    auto plan = query::ProtoParser(schema_).CreateRetrievePlan(wire);
    ASSERT_EQ(plan->plan_node_->deferred_field_ids_,
              std::vector<FieldId>{locator_});
    query::ExecPlanNodeVisitor visitor(segment_, MAX_TIMESTAMP);
    visitor.SetReadSchema(plan->schema_);
    auto pipeline = visitor.get_retrieve_result(*plan->plan_node_);
    ASSERT_EQ(pipeline.total_data_cnt_, 2);

    OpContext context;
    segment_.Reopen(&context,
                    WriteManifest(path_ + "/next",
                                  "s3://endpoint/bucket/replaced.parquet"));

    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    segment_.FillOrderByResult(plan.get(), results, pipeline, &context);
    ASSERT_EQ(results->fields_data_size(), 2);
    ASSERT_EQ(results->fields_data(1).field_id(), locator_.get());
    const auto& strings = results->fields_data(1).scalars().string_data();
    ASSERT_EQ(strings.data_size(), 2);
    EXPECT_EQ(strings.data(0), first_ + "#row=8");
    EXPECT_EQ(strings.data(1), first_ + "#row=9");
}

TEST_F(SourceLocationOutputTest, OrderedExportsReadRetainedHandleAfterReopen) {
    auto retained = segment_.PinReadState();
    OpContext context;
    segment_.Reopen(&context,
                    WriteManifest(path_ + "/next",
                                  "s3://endpoint/bucket/replaced.parquet"));
    const int32_t indices[] = {0, 0, 0};
    const int64_t offsets[] = {3, 2, 2};

    query::RetrievePlan retrieve_plan(schema_);
    retrieve_plan.field_ids_ = {locator_};
    CSegmentInterface c_segment = retained.get();
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillRetrieveFieldsOrdered(&c_segment,
                                            1,
                                            &retrieve_plan,
                                            indices,
                                            offsets,
                                            3,
                                            DEFAULT_MAX_OUTPUT_SIZE,
                                            &out_schema,
                                            &out_array,
                                            nullptr);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    auto batch = arrow::ImportRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    ASSERT_EQ((*batch)->num_rows(), 3);
    ASSERT_EQ((*batch)->num_columns(), 1);
    auto values =
        std::dynamic_pointer_cast<arrow::StringArray>((*batch)->column(0));
    ASSERT_NE(values, nullptr);
    EXPECT_EQ(values->GetString(0), second_ + "#row=17");
    EXPECT_EQ(values->GetString(1), first_ + "#row=10");
    EXPECT_EQ(values->GetString(2), first_ + "#row=10");

    query::Plan search_plan(schema_);
    search_plan.target_entries_ = {locator_};
    SearchResult search;
    search.segment_ = retained.get();
    search.read_lease_ = retained->AcquireReadLease(folly::CancellationToken{});
    search.read_snapshot_ = retained->CaptureReadSnapshot();
    CSearchResult c_search = &search;
    CProto packed{};
    status = FillOutputFieldsOrdered(
        &c_search, 1, &search_plan, indices, offsets, 3, &packed, nullptr);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    auto release =
        folly::makeGuard([&] { free(const_cast<void*>(packed.proto_blob)); });
    milvus::proto::schema::SearchResultData exported;
    ASSERT_TRUE(exported.ParseFromArray(packed.proto_blob, packed.proto_size));
    ASSERT_EQ(exported.fields_data_size(), 1);
    const auto& strings = exported.fields_data(0).scalars().string_data();
    ASSERT_EQ(strings.data_size(), 3);
    EXPECT_EQ(strings.data(0), second_ + "#row=17");
    EXPECT_EQ(strings.data(1), first_ + "#row=10");
    EXPECT_EQ(strings.data(2), first_ + "#row=10");
}

namespace {

class SourceLocationTakeReader : public milvus_storage::api::Reader {
 public:
    std::shared_ptr<milvus_storage::api::ColumnGroups>
    get_column_groups() const override {
        return nullptr;
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatchReader>>
    get_record_batch_reader(const std::string&) const override {
        return arrow::Status::NotImplemented("test reader");
    }

    arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>
    get_chunk_reader(int64_t, const std::shared_ptr<std::vector<std::string>>&)
        const override {
        return arrow::Status::NotImplemented("test reader");
    }

    arrow::Result<std::shared_ptr<arrow::Table>>
    take(const std::vector<int64_t>& offsets,
         size_t,
         const std::shared_ptr<std::vector<std::string>>& columns) override {
        if (columns && *columns == std::vector<std::string>{"location"}) {
            arrow::StringBuilder values;
            for (auto offset : offsets) {
                ARROW_RETURN_NOT_OK(values.Append(std::to_string(offset)));
            }
            ARROW_ASSIGN_OR_RAISE(auto data, values.Finish());
            return arrow::Table::Make(
                arrow::schema({arrow::field("location", arrow::utf8())}),
                {data});
        }
        if (!columns || *columns != std::vector<std::string>{"number"}) {
            return arrow::Status::Invalid("unsupported test projection");
        }
        arrow::Int64Builder values;
        for (auto offset : offsets) {
            ARROW_RETURN_NOT_OK(values.Append(100 + offset));
        }
        ARROW_ASSIGN_OR_RAISE(auto data, values.Finish());
        return arrow::Table::Make(
            arrow::schema({arrow::field("number", arrow::int64())}), {data});
    }

    void
    set_keyretriever(
        const std::function<std::string(const std::string&)>&) override {
    }
};

}  // namespace

TEST_F(SourceLocationOutputTest, RetrieveTakeIncludesLocatorForMixedFields) {
    segment_.SetReaderForTesting(std::make_unique<SourceLocationTakeReader>());
    segment_.SetUseTakeForOutputForTesting(true);
    query::RetrievePlan plan(schema_);
    plan.field_ids_ = {pk_, locator_, FieldId(101)};
    const int64_t offsets[] = {3, 0, 3};
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    try {
        (void)segment_.TryTakeForRetrieve(
            &plan, results, offsets, 3, false, true);
        FAIL() << "expected Unsupported for unindexed external scalar field";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
        EXPECT_NE(std::string(error.what()).find("no_raw_data"),
                  std::string::npos);
    }
    EXPECT_EQ(results->fields_data_size(), 0);
}

TEST_F(SourceLocationOutputTest, SearchReadinessIncludesComputedField) {
    query::Plan plan(schema_);
    plan.extra_info_opt_.emplace(schema_->get_field_id_bitset_size());
    plan.extra_info_opt_->add_involved_field(locator_);
    EXPECT_NO_THROW(segment_.check_search(&plan));
    EXPECT_FALSE(segment_.HasRawData(locator_.get()));
}

TEST_F(SourceLocationOutputTest, SearchReductionDropsPaddedOffsetsBeforeFill) {
    query::Plan plan(schema_);
    plan.plan_node_ = std::make_unique<query::VectorPlanNode>();
    plan.plan_node_->search_info_.topk_ = 3;
    plan.plan_node_->search_info_.metric_type_ = knowhere::metric::L2;
    plan.target_entries_ = {locator_};
    SearchResult search;
    search.total_nq_ = 1;
    search.unity_topK_ = 3;
    search.total_data_cnt_ = 4;
    search.segment_ = &segment_;
    search.read_lease_ = segment_.AcquireReadLease(folly::CancellationToken{});
    search.read_snapshot_ = segment_.CaptureReadSnapshot();
    search.seg_offsets_ = {2, INVALID_SEG_OFFSET, INVALID_SEG_OFFSET};
    search.distances_ = {1, 0, 0};
    CSearchResult c_search = &search;
    int64_t nq = 1;
    int64_t topk = 3;
    int64_t count = 0;
    auto status = PrepareSearchResultsForExport(CTraceContext{0, 0, 0},
                                                &plan,
                                                nullptr,
                                                &c_search,
                                                1,
                                                &nq,
                                                1,
                                                &topk,
                                                &count,
                                                nullptr);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    ASSERT_EQ(search.seg_offsets_, std::vector<int64_t>{2});
    ASSERT_EQ(search.primary_keys_.size(), 1);

    segment_.TestFillTargetEntry(&plan, search);
    const auto& actual = search.output_fields_data_.at(locator_);
    const auto& strings = actual->scalars().string_data();
    ASSERT_EQ(strings.data_size(), 1);
    EXPECT_EQ(strings.data(0), first_ + "#row=10");
}

TEST_F(SourceLocationOutputTest, RejectsBuiltinInStandaloneScorerFilter) {
    proto::plan::ScoreFunction scorer;
    auto* comparison = scorer.mutable_filter()->mutable_unary_range_expr();
    comparison->mutable_column_info()->set_field_id(locator_.get());
    comparison->mutable_column_info()->set_data_type(
        proto::schema::DataType::VarChar);
    comparison->set_op(proto::plan::OpType::Equal);
    comparison->mutable_value()->set_string_val("value");
    try {
        query::ProtoParser(schema_).ParseScorer(scorer);
        FAIL() << "expected to reject a source locator scorer filter";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), InvalidParameter);
    }
}

TEST_F(SourceLocationOutputTest, RejectsBuiltinAsNativeFunctionChainInput) {
    proto::cgo::FunctionChainInputPlan wire;
    auto* input = wire.add_inputs();
    input->set_source_field_id(locator_.get());
    input->set_target_data_type(proto::schema::DataType::VarChar);
    input->set_logical_name("__source_location__");
    auto blob = wire.SerializeAsString();
    query::Plan plan(schema_);
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillFieldsOrderedAsArrowRecordBatchWithInputPlan(nullptr,
                                                                   0,
                                                                   &plan,
                                                                   blob.data(),
                                                                   blob.size(),
                                                                   nullptr,
                                                                   nullptr,
                                                                   0,
                                                                   &out_schema,
                                                                   &out_array,
                                                                   nullptr);
    EXPECT_EQ(status.error_code, InvalidParameter);
    auto cleanup = folly::makeGuard([&] {
        if (out_array.release) {
            out_array.release(&out_array);
        }
        if (out_schema.release) {
            out_schema.release(&out_schema);
        }
        if (status.error_code != Success) {
            free(const_cast<char*>(status.error_msg));
        }
    });
}

TEST_F(SourceLocationOutputTest, SearchOutputEnforcesExactNativeByteBudget) {
    const auto saved = SegcoreConfig::get_max_output_size();
    auto restore =
        folly::makeGuard([saved] { SegcoreSetMaxOutputSize(saved); });
    query::Plan plan(schema_);
    plan.target_entries_ = {locator_};
    SearchResult search;
    search.distances_ = {0};
    search.seg_offsets_ = {0};

    const std::string expected = first_ + "#row=8";
    SegcoreSetMaxOutputSize(expected.size());
    ASSERT_NO_THROW(segment_.TestFillTargetEntry(&plan, search));
    EXPECT_EQ(
        search.output_fields_data_.at(locator_)->scalars().string_data().data(
            0),
        expected);

    // A different offset in the same file adds one decimal digit.
    search.output_fields_data_.clear();
    search.seg_offsets_ = {2};
    EXPECT_THROW(segment_.TestFillTargetEntry(&plan, search), SegcoreError);
    EXPECT_TRUE(search.output_fields_data_.empty());
    for (auto invalid_or_empty : {int64_t{0}, int64_t{-1}}) {
        SegcoreSetMaxOutputSize(invalid_or_empty);
        EXPECT_THROW(segment_.TestFillTargetEntry(&plan, search), SegcoreError);
        EXPECT_TRUE(search.output_fields_data_.empty());
    }
}

TEST_F(SourceLocationOutputTest, FalseModeReadsSameNameFromSourceColumn) {
    auto schema = MakeSchema(false);
    ChunkedSegmentSealedImpl ordinary(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    ordinary.SetLoadInfo(
        WriteManifest(path_ + "/ordinary", first_, "location"));
    tracer::TraceContext trace;
    ordinary.Load(trace, nullptr);
    ordinary.SetReaderForTesting(std::make_unique<SourceLocationTakeReader>());
    ordinary.SetUseTakeForOutputForTesting(true);

    query::RetrievePlan plan(schema);
    plan.field_ids_ = {locator_};
    const int64_t offset = 2;
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    ASSERT_TRUE(
        ordinary.TryTakeForRetrieve(&plan, results, &offset, 1, false, false));
    ASSERT_EQ(results->fields_data_size(), 1);
    const auto& strings = results->fields_data(0).scalars().string_data();
    ASSERT_EQ(strings.data_size(), 1);
    EXPECT_EQ(strings.data(0), "2");
}

TEST_F(SourceLocationOutputTest, LoadUsesSourceOwnershipOutsideQueryScope) {
    auto fields = std::make_shared<const SealedFieldLayout>(
        schema_, LoadScope(std::vector<int64_t>{pk_.get(), locator_.get()}));
    ChunkedSegmentSealedImpl scoped(
        fields, nullptr, SegcoreConfig::default_config(), kSegmentId);
    scoped.SetLoadInfo(WriteManifest(path_ + "/scoped", first_));
    tracer::TraceContext trace;
    scoped.Load(trace, nullptr);

    EXPECT_FALSE(scoped.is_field_exist(FieldId(101)));
    const int64_t offset = 2;
    auto data = scoped.bulk_subscript(nullptr, locator_, &offset, 1);
    ASSERT_EQ(data->scalars().string_data().data_size(), 1);
    EXPECT_EQ(data->scalars().string_data().data(0), first_ + "#row=10");
}

TEST_F(SourceLocationOutputTest, RejectsBuiltinAsRandomScorerSeedField) {
    proto::plan::ScoreFunction scorer;
    scorer.set_type(proto::plan::FunctionTypeRandom);
    auto* field = scorer.add_params();
    field->set_key("field_id");
    field->set_value("  +0" + std::to_string(locator_.get()));
    query::ProtoParser parser(schema_);
    try {
        parser.ParseScorer(scorer);
        FAIL() << "expected to reject a source locator seed field";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), InvalidParameter);
    }
}

TEST_F(SourceLocationOutputTest, EnabledLoadRequiresManifestGroups) {
    ChunkedSegmentSealedImpl missing(
        schema_, nullptr, SegcoreConfig::default_config(), kSegmentId);
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(kSegmentId);
    info.set_num_of_rows(4);
    info.set_storageversion(STORAGE_V3);
    missing.SetLoadInfo(std::move(info));
    try {
        (void)missing.PrepareLoadPlan(nullptr);
        FAIL() << "expected PrepareLoadPlan to reject a missing locator "
                  "manifest";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    tracer::TraceContext trace;
    try {
        missing.Load(trace, nullptr);
        FAIL() << "expected to reject a missing locator manifest";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
}

TEST_F(SourceLocationOutputTest, EnabledLoadKeepsMissingSourceColdWithWarmup) {
    LazyColumnGroupGuard lazy_disabled(false);
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard warmup(policies);

    ChunkedSegmentSealedImpl segment(
        schema_, nullptr, SegcoreConfig::default_config(), kSegmentId);
    auto load_info = WriteManifest(path_ + "/warmup", first_);
    auto* sample = load_info.add_binlog_paths();
    sample->set_fieldid(101);
    sample->add_binlogs()->set_memory_size(4096);
    segment.SetLoadInfo(std::move(load_info));

    auto plan = segment.PrepareLoadPlan(nullptr);
    EXPECT_TRUE(plan->diff.column_groups_to_load.empty());
    EXPECT_TRUE(plan->diff.column_groups_to_lazyload.empty());
    const auto estimate = EstimateLoadDiffResources(
        plan->load_info, plan->diff, plan->fields);
    EXPECT_EQ(estimate.profile.added_usage.memory_bytes, 0);
    EXPECT_EQ(estimate.profile.added_usage.disk_bytes, 0);
    EXPECT_EQ(estimate.profile.private_overhead.memory_bytes, 0);

    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto state = segment.TestGetPublishedStateSnapshot();
    EXPECT_EQ(state->runtime->fields.count(FieldId(101)), 0);
    EXPECT_FALSE(segment.HasFieldData(FieldId(101)));
    EXPECT_FALSE(segment.HasRawData(101));
}

TEST_F(SourceLocationOutputTest,
       EnabledLoadRejectsMissingANNAndQueryTimeGuardsHold) {
    auto schema = VectorSchema();
    TestSegment missing_ann(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    missing_ann.SetLoadInfo(WriteManifest(path_ + "/missing-index", first_));
    tracer::TraceContext trace;
    try {
        missing_ann.Load(trace, nullptr);
        FAIL() << "no-raw-data load without ANN index must fail closed";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }

    // Even if a vector index is absent from published state at query time,
    // defense-in-depth guards still reject access with Unsupported.
    TestSegment segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(
        WriteIndexedManifest(path_ + "/missing-index-guards", false));
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    segment.TestPublishVectorIndexFacts(FieldId(103), false, false, false);
    EXPECT_FALSE(segment.HasFieldData(FieldId(103)));
    EXPECT_FALSE(segment.HasIndex(FieldId(103)));
    EXPECT_FALSE(segment.HasRawData(103));

    SearchInfo search;
    search.field_id_ = FieldId(103);
    search.topk_ = 2;
    search.metric_type_ = "L2";
    search.search_params_ = Config{{"ef", 8}};
    const float query[8] = {};
    SearchResult result;
    result.read_snapshot_ = segment.CaptureReadSnapshot();
    try {
        static_cast<const SegmentInternalInterface&>(segment).vector_search(
            search,
            query,
            nullptr,
            1,
            MAX_TIMESTAMP,
            BitsetView{},
            nullptr,
            result);
        FAIL() << "searching unindexed vector field must throw Unsupported";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
        EXPECT_NE(std::string(error.what()).find("no_raw_data"),
                  std::string::npos);
    }

    query::Plan plan(schema);
    plan.plan_node_ = std::make_unique<query::VectorPlanNode>();
    plan.plan_node_->search_info_.field_id_ = FieldId(103);
    plan.extra_info_opt_.emplace(schema->get_field_id_bitset_size());
    plan.extra_info_opt_->add_involved_field(FieldId(103));
    try {
        segment.check_search(&plan);
        FAIL() << "check_search on unindexed vector field must throw "
                  "Unsupported";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
    }
    // Stage 1 of two-stage search (filter_only=true) does not access the
    // target vector field or outputs and must not throw Unsupported.
    EXPECT_NO_THROW(segment.check_search(&plan, true));

    const int64_t offset = 0;
    try {
        (void)segment.bulk_subscript(nullptr, FieldId(103), &offset, 1);
        FAIL() << "bulk_subscript on unindexed vector field must throw "
                  "Unsupported";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
    }
}

TEST_F(SourceLocationOutputTest, OrdinaryRetrievePreflightsLocatorBytes) {
    proto::plan::PlanNode wire;
    wire.add_output_field_ids(locator_.get());
    wire.mutable_query()->set_limit(4);
    auto plan = query::ProtoParser(schema_).CreateRetrievePlan(wire);
    try {
        segment_.Retrieve(nullptr, plan.get(), MAX_TIMESTAMP, 0, false);
        FAIL() << "expected the request budget to include locator bytes";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), RetrieveError);
        EXPECT_NE(std::string(error.what()).find("query results exceed"),
                  std::string::npos);
    }
}

TEST_F(SourceLocationOutputTest, PersistedANNSurvivesMissingSourcePredicate) {
    auto schema = VectorSchema();
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(WriteIndexedManifest(path_ + "/ann", false));
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto generation = segment.TestGetPublishedStateSnapshot();
    auto assert_ann = [&] {
        SearchInfo search;
        search.field_id_ = FieldId(103);
        search.topk_ = 2;
        search.metric_type_ = "L2";
        search.search_params_ = Config{{"ef", 8}};
        const float query[8] = {};
        SearchResult result;
        result.read_snapshot_ = segment.CaptureReadSnapshot();
        static_cast<const SegmentInternalInterface&>(segment).vector_search(
            search,
            query,
            nullptr,
            1,
            MAX_TIMESTAMP,
            BitsetView{},
            nullptr,
            result);
        ASSERT_EQ(result.seg_offsets_.size(), 2);
        EXPECT_EQ(result.seg_offsets_[0], 0);
        for (auto offset : result.seg_offsets_) {
            EXPECT_GE(offset, 0);
            EXPECT_LT(offset, 4);
            EXPECT_NE(offset, 1);
        }
        query::Plan plan(schema);
        plan.target_entries_ = {locator_};
        segment.TestFillTargetEntry(&plan, result);
        EXPECT_EQ(result.output_fields_data_.at(locator_)
                      ->scalars()
                      .string_data()
                      .data(0),
                  first_ + "#row=8");
    };
    ASSERT_NO_FATAL_FAILURE(assert_ann());
    proto::plan::GenericValue value;
    value.set_int64_val(1);
    auto expression = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(FieldId(101), DataType::INT64),
        proto::plan::OpType::Equal,
        value);
    auto filter =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expression);
    try {
        (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        FAIL() << "expected Unsupported for unindexed scalar predicate";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
        EXPECT_NE(std::string(error.what()).find("no_raw_data"),
                  std::string::npos);
    }
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), generation);
    ASSERT_NO_FATAL_FAILURE(assert_ann());
}

TEST_F(SourceLocationOutputTest, AllNullPersistedIndexCannotReplaceGeneration) {
    auto schema = VectorSchema();
    auto layout = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope({100, 101, 102, 103}, {100, 101, 102, 103}));
    ChunkedSegmentSealedImpl segment(
        layout, nullptr, SegcoreConfig::default_config(), kSegmentId);
    auto positive = WriteIndexedManifest(path_ + "/positive", false, "sync");
    segment.SetLoadInfo(positive);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto generation = segment.TestGetPublishedStateSnapshot();
    auto invalid = WriteIndexedManifest(path_ + "/all-null", true, "sync");
    OpContext context;
    try {
        segment.Reopen(&context, invalid);
        FAIL() << "expected DataFormatBroken on all-null persisted ANN index";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), generation);
    const int64_t offset = 0;
    EXPECT_EQ(segment.bulk_subscript(nullptr, locator_, &offset, 1)
                  ->scalars()
                  .string_data()
                  .data(0),
              first_ + "#row=8");
}

TEST_F(SourceLocationOutputTest, RebuiltIndexCannotReuseOldCatalogIdentity) {
    ChunkedSegmentSealedImpl segment(
        VectorSchema(), nullptr, SegcoreConfig::default_config(), kSegmentId);
    auto initial =
        WriteIndexedManifest(path_ + "/initial-build", false, "sync");
    segment.SetLoadInfo(initial);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto generation = segment.TestGetPublishedStateSnapshot();
    auto rebuilt = WriteIndexedManifest(path_ + "/rebuilt-index", true, "sync");
    rebuilt.mutable_index_infos(0)->set_indexid(
        initial.index_infos(0).indexid());
    OpContext context;
    EXPECT_THROW(segment.Reopen(&context, rebuilt), SegcoreError);
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), generation);
}

TEST_F(SourceLocationOutputTest,
       SchemaOnlyReopenRetainsValidatedIndexIdentity) {
    auto schema = VectorSchema();
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(WriteIndexedManifest(path_ + "/schema-index", false));
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    auto updated = std::make_shared<Schema>(*schema);
    updated->set_schema_version(schema->get_schema_version() + 1);
    updated->AddField(FieldMeta(FieldName("unused"),
                                FieldId(104),
                                DataType::INT64,
                                true,
                                std::nullopt,
                                "unused"));
    OpContext context;
    ASSERT_NO_THROW(segment.LazyCheckSchema(updated, &context));
    const int64_t offset = 0;
    EXPECT_EQ(segment.bulk_subscript(nullptr, locator_, &offset, 1)
                  ->scalars()
                  .string_data()
                  .data(0),
              first_ + "#row=8");
}

TEST_F(SourceLocationOutputTest, MissingSyncWarmupIndexArtifactCannotPublish) {
    auto config = SegcoreConfig::default_config();
    auto lazy = EnableLazyIndexSlots();
    auto info = WriteIndexedManifest(path_ + "/deleted-index", false, "sync");
    for (const auto& file : info.index_infos(0).index_file_paths()) {
        ASSERT_TRUE(GetDefaultArrowFileSystem()->DeleteFile(file).ok());
    }
    ChunkedSegmentSealedImpl segment(
        VectorSchema(), nullptr, config, kSegmentId);
    segment.SetLoadInfo(info);
    const auto generation = segment.TestGetPublishedStateSnapshot();
    tracer::TraceContext trace;
    EXPECT_THROW(segment.Load(trace, nullptr), SegcoreError);
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), generation);
}

TEST_F(SourceLocationOutputTest,
       CollectionVectorIndexSyncRejectsInvalidANNOnLoad) {
    auto node_warmup = DisableNodeIndexWarmup();
    auto wire = VectorSchema()->ToProto();
    AddWarmupProperty(wire, WARMUP_VECTOR_INDEX_KEY, "sync");
    ChunkedSegmentSealedImpl segment(Schema::ParseFrom(wire),
                                     nullptr,
                                     SegcoreConfig::default_config(),
                                     kSegmentId);
    segment.SetLoadInfo(
        WriteIndexedManifest(path_ + "/collection-ann", true, ""));
    const auto initial = segment.TestGetPublishedStateSnapshot();
    tracer::TraceContext trace;
    try {
        segment.Load(trace, nullptr);
        FAIL() << "collection sync must reject an all-null ANN index";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), initial);
}

TEST_F(SourceLocationOutputTest, ReopenReevaluatesCollectionIndexWarmup) {
    auto node_warmup = DisableNodeIndexWarmup();
    auto lazy = EnableLazyIndexSlots();
    auto wire = VectorSchema()->ToProto();
    auto* policy = wire.add_properties();
    policy->set_key(WARMUP_VECTOR_INDEX_KEY);
    policy->set_value("disable");
    auto schema = Schema::ParseFrom(wire);
    const std::vector<int64_t> selected{100, 101, 102, 103};
    const LoadScope preloaded(selected, selected);
    auto layout = std::make_shared<const SealedFieldLayout>(schema, preloaded);
    ChunkedSegmentSealedImpl segment(
        layout, nullptr, SegcoreConfig::default_config(), kSegmentId);
    const auto info = WriteIndexedManifest(path_ + "/reopen-warmup", true, "");
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto initial = segment.TestGetPublishedStateSnapshot();
    ASSERT_EQ(initial->load_info->GetProto().index_infos_size(), 0);
    const IndexKey key{
        FieldId(103),
        IndexIdentity::PreBuiltIndex(info.index_infos(0).indexid())};
    const auto entry = initial->runtime->indexes.FindEntry(key);
    ASSERT_NE(entry, nullptr);
    ASSERT_EQ(entry->Peek(), nullptr);

    policy->set_value("sync");
    auto sync_schema = Schema::ParseFrom(wire);
    auto sync =
        std::make_shared<const SealedFieldLayout>(sync_schema, preloaded);
    const auto expect_invalid_ann = [&](auto reopen) {
        try {
            reopen();
            FAIL() << "sync reopen must reject an all-null ANN index";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
        EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), initial);
    };
    expect_invalid_ann([&] { segment.Reopen(sync); });
    OpContext ctx;
    expect_invalid_ann([&] { segment.Reopen(&ctx, info, sync); });

    // Removing the vector hint permits publication without retrying validation.
    auto unhinted = std::make_shared<const SealedFieldLayout>(
        sync_schema, LoadScope(selected, {100, 101, 102}));
    ASSERT_NO_THROW(segment.Reopen(unhinted));
    const auto reopened = segment.TestGetPublishedStateSnapshot();
    EXPECT_NE(reopened, initial);
    EXPECT_EQ(reopened->runtime->indexes.FindEntry(key), entry);
}

TEST_F(SourceLocationOutputTest, SchemaOnlyReopenRestoresHintedIndexWarmup) {
    auto node_warmup = DisableNodeIndexWarmup();
    auto lazy = EnableLazyIndexSlots();
    auto schema = VectorSchema();
    const std::vector<int64_t> selected{100, 101, 102, 103};
    auto unhinted = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope(selected, {100, 101, 102}));
    ChunkedSegmentSealedImpl segment(
        unhinted, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(
        WriteIndexedManifest(path_ + "/reopen-index-param", true, "sync"));
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto initial = segment.TestGetPublishedStateSnapshot();
    ASSERT_EQ(initial->load_info->GetProto().index_infos_size(), 0);
    auto hinted = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope(selected, selected));
    try {
        segment.Reopen(hinted);
        FAIL() << "adding a preload hint must restore the index's sync policy";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), initial);
}

TEST_F(SourceLocationOutputTest, TakeFailureReturnsErrorBeforeFallback) {
    class UnavailableReader : public SourceLocationTakeReader {
     public:
        arrow::Result<std::shared_ptr<arrow::Table>>
        take(const std::vector<int64_t>&,
             size_t,
             const std::shared_ptr<std::vector<std::string>>&) override {
            return arrow::Status::IOError("source unavailable");
        }
    };
    segment_.SetReaderForTesting(std::make_unique<UnavailableReader>());
    segment_.SetUseTakeForOutputForTesting(true);
    query::RetrievePlan plan(schema_);
    plan.field_ids_ = {pk_, locator_, FieldId(101)};
    auto results = std::make_unique<proto::segcore::RetrieveResults>();
    const int64_t offset = 0;
    try {
        (void)segment_.TryTakeForRetrieve(
            &plan, results, &offset, 1, false, true);
        FAIL() << "expected Unsupported for unindexed external field in take";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
    }
    EXPECT_EQ(results->fields_data_size(), 0);
}

TEST_F(SourceLocationOutputTest, MissingNullableManifestColumnReturnsCStatus) {
    auto updated = std::make_shared<Schema>(*schema_);
    updated->set_schema_version(schema_->get_schema_version() + 1);
    updated->AddField(FieldMeta(FieldName("later"),
                                FieldId(104),
                                DataType::INT64,
                                true,
                                std::nullopt,
                                "later"));
    proto::plan::PlanNode node;
    node.add_output_field_ids(pk_.get());
    node.add_output_field_ids(locator_.get());
    node.mutable_query()->set_limit(4);
    auto* filter =
        node.mutable_query()->mutable_predicates()->mutable_unary_range_expr();
    filter->mutable_column_info()->set_field_id(104);
    filter->mutable_column_info()->set_data_type(proto::schema::Int64);
    filter->mutable_column_info()->set_nullable(true);
    filter->set_op(proto::plan::Equal);
    filter->mutable_value()->set_int64_val(1);
    auto plan = query::ProtoParser(updated).CreateRetrievePlan(node);
    auto* future = AsyncRetrieve({},
                                 &segment_,
                                 plan.get(),
                                 MAX_TIMESTAMP,
                                 DEFAULT_MAX_OUTPUT_SIZE,
                                 false,
                                 0,
                                 0,
                                 0);
    auto cleanup = folly::makeGuard([&] { future_destroy(future); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!future_is_ready(future) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(future_is_ready(future));
    void* result = nullptr;
    auto status = future_leak_and_get(future, &result);
    auto release_status = folly::makeGuard([&] {
        if (status.error_code != Success)
            free(const_cast<char*>(status.error_msg));
        if (result)
            DeleteRetrieveResult(static_cast<CRetrieveResult*>(result));
    });
    EXPECT_EQ(status.error_code, FieldNotLoaded);
    EXPECT_EQ(result, nullptr);
    const int64_t offset = 0;
    EXPECT_EQ(segment_.bulk_subscript(nullptr, locator_, &offset, 1)
                  ->scalars()
                  .string_data()
                  .data(0),
              first_ + "#row=8");
}

TEST_F(SourceLocationOutputTest, RequiredIndexValidationReservesCacheBudget) {
    auto config = SegcoreConfig::default_config();
    auto lazy = EnableLazyIndexSlots();
    auto info = WriteIndexedManifest(path_ + "/budgeted-index", false, "sync");
    CacheWarmupPolicyGuard no_warmup_wait(std::chrono::milliseconds(0));
    ChunkedSegmentSealedImpl segment(
        VectorSchema(), nullptr, config, kSegmentId);
    segment.SetLoadInfo(info);
    const auto generation = segment.TestGetPublishedStateSnapshot();
    auto& cache = cachinglayer::Manager::GetInstance();
    ASSERT_TRUE(cache.isEvictionEnabled());
    // With synchronous index warmup, a competing resident allocation must
    // prevent admission before publication.
    const cachinglayer::ResourceUsage occupied{2LL << 30, 2LL << 30};
    tracer::TraceContext trace;
    {
        cache.ChargeLoadedResource(occupied, "no-raw admission test");
        auto refund = folly::makeGuard([&] {
            cache.RefundLoadedResource(occupied, "no-raw admission test");
        });
        EXPECT_THROW(segment.Load(trace, nullptr), SegcoreError);
        EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), generation);
    }
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    EXPECT_NE(segment.TestGetPublishedStateSnapshot(), generation);
}

TEST_F(SourceLocationOutputTest, SpecialSourceFieldsRemainDeferred) {
    LazyColumnGroupGuard lazy_disabled(false);
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard warmup(policies);
    for (auto type : {proto::schema::DataType::VarChar,
                      proto::schema::DataType::Geometry}) {
        SCOPED_TRACE(static_cast<int>(type));
        auto wire = schema_->ToProto();
        for (auto& field : *wire.mutable_fields()) {
            if (field.fieldid() != 101) {
                continue;
            }
            field.set_data_type(type);
            field.set_nullable(true);
            field.clear_type_params();
            if (type == proto::schema::DataType::VarChar) {
                auto* param = field.add_type_params();
                param->set_key("max_length");
                param->set_value("64");
            }
        }
        auto config = SegcoreConfig::default_config();
        config.set_enable_geometry_cache(true);
        ChunkedSegmentSealedImpl segment(
            Schema::ParseFrom(wire), nullptr, config, kSegmentId);
        segment.SetLoadInfo(
            WriteManifest(path_ + "/special-" + std::to_string(type), first_));
        tracer::TraceContext trace;
        ASSERT_NO_THROW(segment.Load(trace, nullptr));
        auto state = segment.TestGetPublishedStateSnapshot();
        EXPECT_EQ(state->runtime->fields.count(FieldId(101)), 0);
        EXPECT_FALSE(segment.HasFieldData(FieldId(101)));
        EXPECT_FALSE(segment.TestHasPendingTextIndex(FieldId(101)));
    }

    // enable_match VarChar without persisted textstatslogs must fail closed on
    // Load instead of silently skipping text index creation or reading source.
    {
        auto wire = schema_->ToProto();
        for (auto& field : *wire.mutable_fields()) {
            if (field.fieldid() != 101) {
                continue;
            }
            field.set_data_type(proto::schema::DataType::VarChar);
            field.set_nullable(true);
            field.clear_type_params();
            for (const auto& [key, value] :
                 std::vector<std::pair<std::string, std::string>>{
                     {"max_length", "64"},
                     {"enable_match", "true"},
                     {"enable_analyzer", "true"}}) {
                auto* param = field.add_type_params();
                param->set_key(key);
                param->set_value(value);
            }
        }
        ChunkedSegmentSealedImpl segment(Schema::ParseFrom(wire),
                                         nullptr,
                                         SegcoreConfig::default_config(),
                                         kSegmentId);
        segment.SetLoadInfo(
            WriteManifest(path_ + "/special-enable-match-missing", first_));
        tracer::TraceContext trace;
        try {
            segment.Load(trace, nullptr);
            FAIL() << "enable_match without textstatslogs must throw "
                      "DataFormatBroken";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }
}

TEST_F(SourceLocationOutputTest,
       PreferFieldDataFlagStillUsesIndexInNoRawDataBulkSubscript) {
    auto schema = VectorSchema();
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(WriteIndexedManifest(path_ + "/prefer-idx", false));
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    auto& default_cfg = SegcoreConfig::default_config();
    const auto previous_prefer =
        default_cfg.get_prefer_field_data_when_index_has_raw_data();
    default_cfg.set_prefer_field_data_when_index_has_raw_data(true);
    auto restore = folly::makeGuard([&] {
        default_cfg.set_prefer_field_data_when_index_has_raw_data(
            previous_prefer);
    });

    const int64_t offset = 0;
    auto data = segment.bulk_subscript(nullptr, FieldId(103), &offset, 1);
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(data->vectors().float_vector().data_size(), 8);
}

TEST_F(SourceLocationOutputTest,
       SchemaOnlyReopenSkipsRevalidatingCachedANNIndex) {
    auto config = SegcoreConfig::default_config();
    auto lazy = EnableLazyIndexSlots();

    auto schema = VectorSchema();
    auto info =
        WriteIndexedManifest(path_ + "/cached-ann-reopen", false, "sync");
    CacheWarmupPolicyGuard no_warmup_wait(std::chrono::milliseconds(0));
    ChunkedSegmentSealedImpl segment(schema, nullptr, config, kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    // Delete on-disk index artifacts after initial load and occupy cache
    // budget so any attempt to re-validate/re-download would fail.
    for (const auto& file : info.index_infos(0).index_file_paths()) {
        ASSERT_TRUE(GetDefaultArrowFileSystem()->DeleteFile(file).ok());
    }
    auto& cache = cachinglayer::Manager::GetInstance();
    const cachinglayer::ResourceUsage occupied{2LL << 30, 2LL << 30};
    cache.ChargeLoadedResource(occupied, "cached-ann-reopen test");
    auto refund = folly::makeGuard([&] {
        cache.RefundLoadedResource(occupied, "cached-ann-reopen test");
    });

    auto updated = std::make_shared<Schema>(*schema);
    updated->set_schema_version(schema->get_schema_version() + 1);
    updated->AddField(FieldMeta(FieldName("extra_col"),
                                FieldId(104),
                                DataType::INT64,
                                true,
                                std::nullopt,
                                "extra_col"));
    OpContext context;
    ASSERT_NO_THROW(segment.LazyCheckSchema(updated, &context));
}

TEST_F(SourceLocationOutputTest,
       SourceLocationMapInvalidBatchThrowsUnexpectedError) {
    auto state = segment_.TestGetPublishedStateSnapshot();
    ASSERT_NE(state, nullptr);
    ASSERT_NE(state->runtime, nullptr);
    ASSERT_NE(state->runtime->source_location_map, nullptr);
    try {
        (void)state->runtime->source_location_map->Resolve(
            nullptr, 1, 1024, {});
        FAIL() << "expected UnexpectedError for null offset batch";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), UnexpectedError);
    }
    try {
        const int64_t offset = 0;
        (void)state->runtime->source_location_map->Resolve(
            &offset, -1, 1024, {});
        FAIL() << "expected UnexpectedError for negative offset count";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), UnexpectedError);
    }
}

TEST_F(SourceLocationOutputTest,
       MissingRequiredANNIndexFailsClosedOnLoadAndReopen) {
    auto schema = VectorSchema();

    // Initial load without a persisted ANN index on a no_raw_data_mode vector
    // field must fail closed with DataFormatBroken.
    {
        ChunkedSegmentSealedImpl unindexed(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        unindexed.SetLoadInfo(WriteManifest(
            path_ + "/missing-ann-initial", first_, "number", true));
        tracer::TraceContext trace;
        try {
            unindexed.Load(trace, nullptr);
            FAIL() << "loading unindexed no-raw-data vector field must throw "
                      "DataFormatBroken";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }

    // Reopening a loaded no_raw_data_mode segment with a vector field that has
    // no persisted ANN index must also fail closed with DataFormatBroken while
    // keeping the previously published generation searchable.
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(WriteIndexedManifest(path_ + "/add-vec-loaded", false));
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto published_before = segment.TestGetPublishedStateSnapshot();

    auto updated = std::make_shared<Schema>(*schema);
    updated->set_schema_version(schema->get_schema_version() + 1);
    updated->AddField(FieldMeta(FieldName("vector2"),
                                FieldId(104),
                                DataType::VECTOR_FLOAT,
                                8,
                                knowhere::metric::L2,
                                true,
                                std::nullopt,
                                "source_vector2"));
    OpContext context;
    try {
        segment.LazyCheckSchema(updated, &context);
        FAIL() << "reopening with unindexed vector field must throw "
                  "DataFormatBroken";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), published_before);

    // Existing indexed vector field (103) remains searchable.
    {
        SearchInfo search;
        search.field_id_ = FieldId(103);
        search.topk_ = 2;
        search.metric_type_ = "L2";
        search.search_params_ = Config{{"ef", 8}};
        const float query[8] = {};
        SearchResult result;
        result.read_snapshot_ = segment.CaptureReadSnapshot();
        ASSERT_NO_THROW(
            static_cast<const SegmentInternalInterface&>(segment).vector_search(
                search,
                query,
                nullptr,
                1,
                MAX_TIMESTAMP,
                BitsetView{},
                nullptr,
                result));
        ASSERT_EQ(result.seg_offsets_.size(), 2);
    }

    // Unindexed scalar field (101) fails fast with Unsupported.
    {
        proto::plan::GenericValue value;
        value.set_int64_val(100);
        auto expression = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(101), DataType::INT64),
            proto::plan::OpType::Equal,
            value);
        auto filter = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, expression);
        try {
            (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
            FAIL() << "unindexed scalar filter must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }
}

TEST_F(SourceLocationOutputTest,
       IndexedScalarFilterSurvivesDeletedSourceInNoRawDataMode) {
    auto schema = VectorSchema();
    auto info = WriteIndexedManifest(path_ + "/indexed-scalar", false);

    // Build and attach a persisted STL_SORT scalar index on FieldId(101).
    auto adapted = index::AdaptIndexType({
        .index_type = "STL_SORT",
        .field_type = DataType::INT64,
        .params = Config{},
    });
    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<int64_t>>::Instance()
            .Create(adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    const std::array<int64_t, 4> scalar_values = {10, 20, 30, 40};
    const std::array<index::ScalarBuildBatch<int64_t>, 1> batches{
        index::ScalarBuildBatch<int64_t>{scalar_values, {}}};
    auto artifact =
        std::move(*builder).Build(index::ScalarBuildInput<int64_t>{batches});

    auto config = std::make_shared<milvus_storage::api::Properties>();
    (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*config)[PROPERTY_FS_ROOT_PATH] =
        path_ + "/indexed-scalar/scalar_objects/";
    boost::filesystem::create_directories(path_ +
                                          "/indexed-scalar/scalar_objects/");
    const auto build_id =
        static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
        200000;
    storage::FileManagerContext ctx({1, 1, kSegmentId, 101},
                                    {kSegmentId, 101, build_id, 1},
                                    storage::CreateChunkManager(config),
                                    storage::InitArrowFileSystem(config));
    storage::V1DiskSink sink(ctx);
    artifact->Serialize(sink);
    const auto stats = sink.Finish();

    auto* stored = info.add_index_infos();
    stored->set_fieldid(101);
    stored->set_indexid(build_id);
    stored->set_buildid(build_id);
    stored->set_index_version(1);
    stored->set_num_rows(4);
    stored->set_enable_index(true);
    stored->set_index_size(stats.MemSize());
    for (const auto& file : stats.Files()) {
        stored->add_index_file_paths(file.file_name);
    }
    auto* type_param = stored->add_index_params();
    type_param->set_key(index::INDEX_TYPE);
    type_param->set_value("STL_SORT");
    auto* warmup = stored->add_index_params();
    warmup->set_key("warmup");
    warmup->set_value("disable");
    auto* priority = stored->add_index_params();
    priority->set_key(milvus::LOAD_PRIORITY);
    priority->set_value("HIGH");
    sink.ReleaseLocalStaging();

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    EXPECT_FALSE(segment.HasFieldData(FieldId(101)));
    EXPECT_TRUE(segment.HasIndex(FieldId(101)));

    // Source Parquet files (first_ / second_) do not exist on disk at all.
    // A filter covered by the STL_SORT scalar index must succeed purely from
    // the index without touching source files.
    proto::plan::GenericValue value;
    value.set_int64_val(20);
    auto expression = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(FieldId(101), DataType::INT64),
        proto::plan::OpType::Equal,
        value);
    auto filter =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expression);
    auto bitset = query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
    ASSERT_EQ(bitset.size(), 4);
    EXPECT_FALSE(bitset[0]);
    EXPECT_TRUE(bitset[1]);
    EXPECT_FALSE(bitset[2]);
    EXPECT_FALSE(bitset[3]);
}

TEST_F(SourceLocationOutputTest,
       RawBufferBulkSubscriptUsesScalarIndexAndRejectsUnindexed) {
    auto schema = VectorSchema();
    auto attach_scalar_index = [&](proto::segcore::SegmentLoadInfo& info,
                                   const std::string& subdir,
                                   const std::string& index_type,
                                   Config extra_params) {
        auto adapted = index::AdaptIndexType({
            .index_type = index_type,
            .field_type = DataType::INT64,
            .params = std::move(extra_params),
        });
        auto builder =
            index::BuilderRegistry<index::ScalarBuildInput<int64_t>>::Instance()
                .Create(adapted.family, adapted.params);
        ASSERT_NE(builder, nullptr);
        const std::array<int64_t, 4> scalar_values = {10, 20, 30, 40};
        const std::array<index::ScalarBuildBatch<int64_t>, 1> batches{
            index::ScalarBuildBatch<int64_t>{scalar_values, {}}};
        auto artifact = std::move(*builder).Build(
            index::ScalarBuildInput<int64_t>{batches});

        auto config = std::make_shared<milvus_storage::api::Properties>();
        (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*config)[PROPERTY_FS_ROOT_PATH] = subdir + "/scalar_objects/";
        boost::filesystem::create_directories(subdir + "/scalar_objects/");
        const auto build_id =
            static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
            300000;
        storage::FileManagerContext ctx({1, 1, kSegmentId, 101},
                                        {kSegmentId, 101, build_id, 1},
                                        storage::CreateChunkManager(config),
                                        storage::InitArrowFileSystem(config));
        storage::V1DiskSink sink(ctx);
        artifact->Serialize(sink);
        const auto stats = sink.Finish();

        auto* stored = info.add_index_infos();
        stored->set_fieldid(101);
        stored->set_indexid(build_id);
        stored->set_buildid(build_id);
        stored->set_index_version(1);
        stored->set_num_rows(4);
        stored->set_enable_index(true);
        stored->set_index_size(stats.MemSize());
        for (const auto& file : stats.Files()) {
            stored->add_index_file_paths(file.file_name);
        }
        auto* type_param = stored->add_index_params();
        type_param->set_key(index::INDEX_TYPE);
        type_param->set_value(index_type);
        auto* warmup = stored->add_index_params();
        warmup->set_key("warmup");
        warmup->set_value("disable");
        auto* priority = stored->add_index_params();
        priority->set_key(milvus::LOAD_PRIORITY);
        priority->set_value("HIGH");
        sink.ReleaseLocalStaging();
    };

    // STL_SORT exposes ValueLookup: raw-buffer bulk_subscript (OrderBy path)
    // must succeed without raw data.
    {
        const auto dir = path_ + "/raw-bulk-stl";
        auto info = WriteIndexedManifest(dir, false);
        attach_scalar_index(info, dir, "STL_SORT", Config{});
        ChunkedSegmentSealedImpl segment(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        segment.SetLoadInfo(info);
        tracer::TraceContext trace;
        ASSERT_NO_THROW(segment.Load(trace, nullptr));

        const std::array<int64_t, 3> offsets = {2, 0, 3};
        std::array<int64_t, 3> out = {0, 0, 0};
        TargetBitmap valid_map(3, false);
        const SegmentInternalInterface& seg_iface = segment;
        ASSERT_NO_THROW(seg_iface.bulk_subscript(nullptr,
                                                 FieldId(101),
                                                 DataType::INT64,
                                                 offsets.data(),
                                                 3,
                                                 out.data(),
                                                 valid_map,
                                                 true));
        EXPECT_EQ(out[0], 30);
        EXPECT_EQ(out[1], 10);
        EXPECT_EQ(out[2], 40);
        EXPECT_TRUE(valid_map[0]);
        EXPECT_TRUE(valid_map[1]);
        EXPECT_TRUE(valid_map[2]);

        // STL_SORT supports offset input cleanly.
        proto::plan::GenericValue value;
        value.set_int64_val(20);
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(101), DataType::INT64),
            proto::plan::OpType::Equal,
            value);
        auto qctx = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, &segment, 4, MAX_TIMESTAMP);
        exec::ExecContext ectx(qctx.get());
        exec::ExprSet expr_set(std::vector<expr::TypedExprPtr>{expr}, &ectx);
        ASSERT_EQ(expr_set.exprs().size(), 1u);
        EXPECT_TRUE(expr_set.exprs()[0]->SupportOffsetInput());
    }

    // INVERTED lacks ValueLookup: raw-buffer bulk_subscript must throw
    // Unsupported, and SupportOffsetInput() must return false while whole-
    // segment filter evaluation succeeds.
    {
        const auto dir = path_ + "/raw-bulk-inv";
        boost::filesystem::create_directories(dir + "/inv_tmp");
        auto info = WriteIndexedManifest(dir, false);
        attach_scalar_index(
            info,
            dir,
            "INVERTED",
            Config{{index::FIELD_ID, 101}, {"local_dir", dir + "/inv_tmp"}});
        ChunkedSegmentSealedImpl segment(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        segment.SetLoadInfo(info);
        tracer::TraceContext trace;
        ASSERT_NO_THROW(segment.Load(trace, nullptr));

        const std::array<int64_t, 2> offsets = {0, 1};
        std::array<int64_t, 2> out = {0, 0};
        TargetBitmap valid_map(2, false);
        const SegmentInternalInterface& seg_iface = segment;
        try {
            seg_iface.bulk_subscript(nullptr,
                                     FieldId(101),
                                     DataType::INT64,
                                     offsets.data(),
                                     2,
                                     out.data(),
                                     valid_map,
                                     true);
            FAIL()
                << "INVERTED raw-buffer bulk_subscript must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }

        proto::plan::GenericValue value;
        value.set_int64_val(20);
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(101), DataType::INT64),
            proto::plan::OpType::Equal,
            value);
        auto qctx = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, &segment, 4, MAX_TIMESTAMP);
        exec::ExecContext ectx(qctx.get());
        exec::ExprSet expr_set(std::vector<expr::TypedExprPtr>{expr}, &ectx);
        ASSERT_EQ(expr_set.exprs().size(), 1u);
        EXPECT_FALSE(expr_set.exprs()[0]->SupportOffsetInput());

        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_FALSE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        EXPECT_FALSE(bitset[2]);
        EXPECT_FALSE(bitset[3]);
    }

    // Unindexed external field: raw-buffer bulk_subscript must throw Unsupported.
    {
        const auto dir = path_ + "/raw-bulk-unindexed";
        ChunkedSegmentSealedImpl segment(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        segment.SetLoadInfo(WriteIndexedManifest(dir, false));
        tracer::TraceContext trace;
        ASSERT_NO_THROW(segment.Load(trace, nullptr));

        const std::array<int64_t, 2> offsets = {0, 1};
        std::array<int64_t, 2> out = {0, 0};
        TargetBitmap valid_map(2, false);
        const SegmentInternalInterface& seg_iface = segment;
        try {
            seg_iface.bulk_subscript(nullptr,
                                     FieldId(101),
                                     DataType::INT64,
                                     offsets.data(),
                                     2,
                                     out.data(),
                                     valid_map,
                                     true);
            FAIL()
                << "unindexed raw-buffer bulk_subscript must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }
}

TEST_F(SourceLocationOutputTest,
       VectorNullExprCompareOffsetAndRawAccessorsRespectNoRawDataContract) {
    auto schema = VectorSchema();
    schema->AddField(FieldMeta(FieldName("ts"),
                               FieldId(104),
                               DataType::TIMESTAMPTZ,
                               true,
                               std::nullopt,
                               "source_ts"));
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(
        WriteIndexedManifest(path_ + "/null-compare-raw", false));
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    // Indexed nullable vector field (FieldId 103 has row 1 NULL): IS NULL and
    // IS NOT NULL must succeed via vector index validity without raw data.
    {
        auto is_null = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(FieldId(103), DataType::VECTOR_FLOAT, {}, true),
            proto::plan::NullExpr_NullOp_IsNull);
        auto filter = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, is_null);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_FALSE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        EXPECT_FALSE(bitset[2]);
        EXPECT_FALSE(bitset[3]);

        auto is_not_null = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(FieldId(103), DataType::VECTOR_FLOAT, {}, true),
            proto::plan::NullExpr_NullOp_IsNotNull);
        auto filter_not_null = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, is_not_null);
        auto not_null_bits = query::ExecuteQueryExpr(
            filter_not_null, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(not_null_bits.size(), 4);
        EXPECT_TRUE(not_null_bits[0]);
        EXPECT_FALSE(not_null_bits[1]);
        EXPECT_TRUE(not_null_bits[2]);
        EXPECT_TRUE(not_null_bits[3]);
    }

    // Raw column accessors on unindexed external field must throw Unsupported
    // rather than UnexpectedError assertions.
    {
        try {
            (void)segment.get_chunk_by_offset(FieldId(101), 0);
            FAIL() << "get_chunk_by_offset must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
        try {
            (void)segment.num_rows_until_chunk(FieldId(101), 0);
            FAIL() << "num_rows_until_chunk must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
        try {
            TargetBitmap valid(2, true);
            segment.ApplyFieldValidData(
                nullptr, FieldId(101), 0, 0, 2, TargetBitmapView(valid));
            FAIL() << "ApplyFieldValidData must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
        try {
            (void)segment.chunk_data<int64_t>(nullptr, FieldId(101), 0);
            FAIL() << "chunk_data must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }

    // CompareExpr with offset input on unindexed external field must throw
    // Unsupported before ProcessBothDataByOffsets asserts.
    {
        auto cmp =
            std::make_shared<expr::CompareExpr>(FieldId(101),
                                                FieldId(101),
                                                DataType::INT64,
                                                DataType::INT64,
                                                proto::plan::OpType::Equal);
        auto qctx = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, &segment, 4, MAX_TIMESTAMP);
        exec::ExecContext ectx(qctx.get());
        exec::ExprSet expr_set(std::vector<expr::TypedExprPtr>{cmp}, &ectx);
        exec::OffsetVector offsets = {0, 1};
        exec::EvalCtx eval_ctx(&ectx, &offsets);
        std::vector<VectorPtr> results;
        try {
            expr_set.Eval(0, 1, true, eval_ctx, results);
            FAIL() << "CompareExpr with offset input must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }

    // TimestamptzArithCompareExpr on unindexed external field must throw
    // Unsupported rather than UnexpectedError.
    {
        proto::plan::Interval interval;
        interval.set_days(1);
        proto::plan::GenericValue compare_value;
        compare_value.set_int64_val(1000);
        auto ts_expr = std::make_shared<expr::TimestamptzArithCompareExpr>(
            expr::ColumnInfo(FieldId(104), DataType::TIMESTAMPTZ, {}, true),
            proto::plan::ArithOpType::Add,
            interval,
            proto::plan::OpType::GreaterThan,
            compare_value);
        auto filter = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, ts_expr);
        try {
            (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
            FAIL() << "TimestamptzArithCompareExpr must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }
}

TEST_F(SourceLocationOutputTest,
       NoRawDataExternalFieldHelperAndEmptyBulkSubscript) {
    auto schema = VectorSchema();
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(WriteIndexedManifest(path_ + "/helper-empty", false));
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    EXPECT_TRUE(segcore::IsNoRawDataExternalField(segment, FieldId(101)));
    EXPECT_FALSE(segcore::IsNoRawDataExternalField(segment, FieldId(100)));
    EXPECT_FALSE(segcore::IsNoRawDataExternalField(segment, locator_));
    try {
        segcore::ThrowIfNoRawDataExternalField(segment, FieldId(101));
        FAIL() << "ThrowIfNoRawDataExternalField must throw Unsupported";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
    }

    auto snapshot = segment.CaptureReadSnapshot();
    ASSERT_NE(snapshot, nullptr);
    for (const SegmentReadSnapshot* snap :
         {static_cast<const SegmentReadSnapshot*>(nullptr), snapshot.get()}) {
        try {
            (void)segcore::RequireDataColumn(
                segment, snap, FieldId(101), "missing deferred column");
            FAIL() << "RequireDataColumn must throw Unsupported for deferred "
                      "no-raw-data external field";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }

        try {
            (void)segcore::RequireDataScanResources(
                segment, snap, FieldId(101), "missing deferred scan resources");
            FAIL() << "RequireDataScanResources must throw Unsupported for "
                      "deferred no-raw-data external field";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }

        try {
            (void)segcore::RequireDataColumn(
                segment, snap, locator_, "missing non-external column");
            FAIL() << "RequireDataColumn must throw UnexpectedError for "
                      "missing non-external field";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), UnexpectedError);
        }

        try {
            (void)segcore::RequireDataScanResources(
                segment, snap, locator_, "missing non-external scan resources");
            FAIL() << "RequireDataScanResources must throw UnexpectedError for "
                      "missing non-external field";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), UnexpectedError);
        }
    }

    // Ordinary (non-no-raw-data) external column returns non-null with or
    // without a pinned snapshot.
    auto ordinary_schema = MakeSchema(false);
    ChunkedSegmentSealedImpl ordinary(
        ordinary_schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    ordinary.SetLoadInfo(
        WriteManifest(path_ + "/helper-ordinary", first_, "location"));
    ASSERT_NO_THROW(ordinary.Load(trace, nullptr));
    auto ordinary_snapshot = ordinary.CaptureReadSnapshot();
    ASSERT_NE(ordinary_snapshot, nullptr);
    EXPECT_NE(segcore::RequireDataColumn(
                  ordinary, nullptr, locator_, "ordinary column"),
              nullptr);
    EXPECT_NE(segcore::RequireDataColumn(ordinary,
                                         ordinary_snapshot.get(),
                                         locator_,
                                         "ordinary snapshot column"),
              nullptr);
    EXPECT_NE(segcore::RequireDataScanResources(
                  ordinary, nullptr, locator_, "ordinary scan resources")
                  .first,
              nullptr);
    EXPECT_NE(segcore::RequireDataScanResources(ordinary,
                                                ordinary_snapshot.get(),
                                                locator_,
                                                "ordinary snapshot resources")
                  .first,
              nullptr);

    // Zero-length bulk_subscript must return cleanly before index reader lookup.
    auto empty = segment.bulk_subscript(nullptr, FieldId(101), nullptr, 0);
    ASSERT_NE(empty, nullptr);
    EXPECT_EQ(empty->scalars().long_data().data_size(), 0);
}

TEST_F(SourceLocationOutputTest,
       ReopenRejectsInvalidOrDuplicateANNMetadataBeforeLoadingIndexes) {
    auto schema = VectorSchema();
    auto initial = WriteIndexedManifest(path_ + "/reopen-meta-base", false);
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(initial);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto generation = segment.TestGetPublishedStateSnapshot();
    OpContext context;

    // 1. Unsupported ANN index type (FLAT) with nonexistent files must fail
    // with DataFormatBroken before LoadBatchIndexes.
    {
        auto bad_flat = initial;
        auto* idx = bad_flat.mutable_index_infos(0);
        idx->set_buildid(idx->buildid() + 100);
        idx->clear_index_file_paths();
        idx->add_index_file_paths(path_ + "/nonexistent-flat.index");
        for (auto& kv : *idx->mutable_index_params()) {
            if (kv.key() == index::INDEX_TYPE) {
                kv.set_value("FLAT");
            }
        }
        try {
            segment.Reopen(&context, bad_flat);
            FAIL() << "Reopen must reject FLAT with DataFormatBroken";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
        EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), generation);
    }

    // 2. Duplicate ANN indexes on the same vector field with nonexistent files
    // must also fail with DataFormatBroken before LoadBatchIndexes.
    {
        auto dup_ann = initial;
        auto* extra = dup_ann.add_index_infos();
        *extra = initial.index_infos(0);
        extra->set_indexid(initial.index_infos(0).indexid() + 200);
        extra->set_buildid(initial.index_infos(0).buildid() + 200);
        extra->clear_index_file_paths();
        extra->add_index_file_paths(path_ + "/nonexistent-dup.index");
        try {
            segment.Reopen(&context, dup_ann);
            FAIL() << "Reopen must reject duplicate ANN indexes with "
                      "DataFormatBroken";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
        EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), generation);
    }
}

TEST_F(SourceLocationOutputTest,
       NgramNonExactFallbackOnNoRawDataThrowsUnsupported) {
    auto schema = VectorSchema();
    schema->AddField(FieldMeta(FieldName("tag"),
                               FieldId(105),
                               DataType::VARCHAR,
                               64,
                               true,
                               std::nullopt,
                               "source_tag"));

    const auto dir = path_ + "/ngram-no-raw";
    auto info = WriteIndexedManifest(dir, false);
    boost::filesystem::create_directories(dir + "/ngram_tmp");
    boost::filesystem::create_directories(dir + "/ngram_objects/");

    auto adapted = index::AdaptIndexType({
        .index_type = index::NGRAM_INDEX_TYPE,
        .field_type = DataType::VARCHAR,
        .params = Config{{index::FIELD_ID, 105},
                         {"local_dir", dir + "/ngram_tmp"},
                         {index::MIN_GRAM, "2"},
                         {index::MAX_GRAM, "3"}},
    });
    auto builder = index::BuilderRegistry<
                       index::ScalarBuildInput<std::string_view>>::Instance()
                       .Create(adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    const std::array<std::string_view, 4> values = {
        "abcd", "abce", "wxyz", "mnop"};
    const std::array<index::ScalarBuildBatch<std::string_view>, 1> batches{
        index::ScalarBuildBatch<std::string_view>{values, {}}};
    auto artifact = std::move(*builder).Build(
        index::ScalarBuildInput<std::string_view>{batches});

    auto fs_cfg = std::make_shared<milvus_storage::api::Properties>();
    (*fs_cfg)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*fs_cfg)[PROPERTY_FS_ROOT_PATH] = dir + "/ngram_objects/";
    const auto build_id =
        static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
        400000;
    storage::FileManagerContext ctx({1, 1, kSegmentId, 105},
                                    {kSegmentId, 105, build_id, 1},
                                    storage::CreateChunkManager(fs_cfg),
                                    storage::InitArrowFileSystem(fs_cfg));
    storage::V1DiskSink sink(ctx);
    artifact->Serialize(sink);
    const auto stats = sink.Finish();

    auto* stored = info.add_index_infos();
    stored->set_fieldid(105);
    stored->set_indexid(build_id);
    stored->set_buildid(build_id);
    stored->set_index_version(1);
    stored->set_num_rows(4);
    stored->set_enable_index(true);
    stored->set_index_size(stats.MemSize());
    for (const auto& file : stats.Files()) {
        stored->add_index_file_paths(file.file_name);
    }
    auto add_kv = [&](const char* k, const char* v) {
        auto* kv = stored->add_index_params();
        kv->set_key(k);
        kv->set_value(v);
    };
    add_kv(index::INDEX_TYPE, index::NGRAM_INDEX_TYPE);
    add_kv(index::MIN_GRAM, "2");
    add_kv(index::MAX_GRAM, "3");
    add_kv("warmup", "disable");
    add_kv(milvus::LOAD_PRIORITY, "HIGH");
    sink.ReleaseLocalStaging();

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    EXPECT_FALSE(segment.HasFieldData(FieldId(105)));
    EXPECT_TRUE(segment.HasIndex(FieldId(105)));

    // Exact NGRAM query (gram length 3 within [2, 3]) succeeds without raw data.
    {
        proto::plan::GenericValue val;
        val.set_string_val("abc");
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(105), DataType::VARCHAR, {}, true),
            proto::plan::OpType::InnerMatch,
            val);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_TRUE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        EXPECT_FALSE(bitset[2]);
        EXPECT_FALSE(bitset[3]);
    }

    // Non-exact NGRAM query (length 4 > max_gram 3) requires raw verification
    // via ProcessDataRange and must throw Unsupported rather than UnexpectedError.
    {
        proto::plan::GenericValue val;
        val.set_string_val("abcd");
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(105), DataType::VARCHAR, {}, true),
            proto::plan::OpType::InnerMatch,
            val);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        try {
            (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
            FAIL() << "non-exact NGRAM match must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }

    // Short pattern (< min_gram) falls back to ScanTypedWindow and must throw
    // Unsupported rather than UnexpectedError.
    {
        proto::plan::GenericValue val;
        val.set_string_val("a");
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(105), DataType::VARCHAR, {}, true),
            proto::plan::OpType::InnerMatch,
            val);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        try {
            (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
            FAIL() << "short NGRAM fallback scan must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }
}

TEST_F(SourceLocationOutputTest,
       HnswSqAnnSearchSurvivesDeletedSourceInNoRawDataMode) {
    auto schema = VectorSchema();
    const auto dir = path_ + "/hnsw-sq-no-raw";
    auto info = WriteManifest(dir + "/manifest", first_, "number", true);
    const auto version = knowhere::Version::GetCurrentVersion().VersionNumber();
    auto adapted = index::AdaptIndexType({
        .index_type = knowhere::IndexEnum::INDEX_HNSW_SQ,
        .field_type = DataType::VECTOR_FLOAT,
        .index_engine_version = version,
        .params = Config{{index::METRIC_TYPE, "L2"},
                         {DIM_KEY, 8},
                         {INDEX_NUM_ROWS_KEY, 4},
                         {NUM_ROWS_KEY, 4},
                         {"nullable", true},
                         {"M", 8},
                         {"efConstruction", 32},
                         {"sq_type", "SQ4U"},
                         {"refine", true},
                         {"refine_type", "FP16"}},
    });
    auto builder =
        index::BuilderRegistry<index::VectorBuildInput<float>>::Instance()
            .Create(adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    const bool validity[] = {true, false, true, true};
    std::vector<float> values(24);
    for (size_t i = 0; i < values.size(); ++i) {
        values[i] = static_cast<float>(i / 8);
    }
    auto artifact = std::move(*builder).Build({
        .physical_values = values,
        .logical_rows = 4,
        .physical_rows = 3,
        .dim = 8,
        .parent_validity = ValidityView::FromExpanded(validity),
    });
    auto config = std::make_shared<milvus_storage::api::Properties>();
    (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*config)[PROPERTY_FS_ROOT_PATH] = dir + "/objects/";
    boost::filesystem::create_directories(dir + "/objects/");
    const auto build_id =
        static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
        500000;
    storage::FileManagerContext ctx({1, 1, kSegmentId, 103},
                                    {kSegmentId, 103, build_id, 1},
                                    storage::CreateChunkManager(config),
                                    storage::InitArrowFileSystem(config));
    storage::V1DiskSink sink(ctx);
    artifact->Serialize(sink);
    const auto stats = sink.Finish();

    auto* stored = info.add_index_infos();
    stored->set_fieldid(103);
    stored->set_indexid(build_id);
    stored->set_buildid(build_id);
    stored->set_index_version(1);
    stored->set_current_index_version(version);
    stored->set_num_rows(4);
    stored->set_enable_index(true);
    stored->set_index_size(stats.MemSize());
    for (const auto& file : stats.Files()) {
        stored->add_index_file_paths(file.file_name);
    }
    for (const auto& [key, value] : adapted.params.items()) {
        auto* param = stored->add_index_params();
        param->set_key(key);
        param->set_value(value.is_string() ? value.get<std::string>()
                                           : value.dump());
    }
    auto* warmup = stored->add_index_params();
    warmup->set_key("warmup");
    warmup->set_value("disable");
    auto* priority = stored->add_index_params();
    priority->set_key(milvus::LOAD_PRIORITY);
    priority->set_value("HIGH");
    sink.ReleaseLocalStaging();

    TestSegment segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    EXPECT_FALSE(segment.HasFieldData(FieldId(103)));
    EXPECT_TRUE(segment.HasIndex(FieldId(103)));

    proto::plan::PlanNode node;
    auto* anns = node.mutable_vector_anns();
    anns->set_vector_type(proto::plan::VectorType::FloatVector);
    anns->set_field_id(103);
    anns->set_placeholder_tag("$0");
    auto* qinfo = anns->mutable_query_info();
    qinfo->set_topk(2);
    qinfo->set_metric_type("L2");
    qinfo->set_search_params(R"({"ef":32})");
    node.add_output_field_ids(locator_.get());
    auto plan = query::ProtoParser(schema).CreatePlan(node);
    ASSERT_NE(plan, nullptr);

    proto::common::PlaceholderGroup phg_proto;
    auto* pv = phg_proto.add_placeholders();
    pv->set_tag("$0");
    pv->set_type(proto::common::PlaceholderType::FloatVector);
    const float raw_query[8] = {};
    pv->add_values(raw_query, sizeof(raw_query));
    auto phg_bytes = phg_proto.SerializeAsString();
    auto phg = query::ParsePlaceholderGroup(
        plan.get(),
        reinterpret_cast<const uint8_t*>(phg_bytes.data()),
        phg_bytes.size());

    auto search_result = segment.Search(plan.get(), phg.get(), MAX_TIMESTAMP);
    ASSERT_NE(search_result, nullptr);
    ASSERT_EQ(search_result->seg_offsets_.size(), 2u);
    EXPECT_EQ(search_result->seg_offsets_[0], 0);
    segment.TestFillTargetEntry(plan.get(), *search_result);
    const auto& locs = search_result->output_fields_data_.at(locator_);
    ASSERT_EQ(locs->scalars().string_data().data_size(), 2);
    EXPECT_EQ(locs->scalars().string_data().data(0), first_ + "#row=8");
}

TEST_F(SourceLocationOutputTest,
       LoadAndReopenSkipExternalCredentialBrokerInNoRawDataMode) {
    proto::schema::CollectionSchema wire;
    wire.set_external_source("s3://bucket/path");
    // A disallowed credential broker endpoint would fail InjectExternalSpecProperties
    // via CheckCredentialBrokerEndpoint if LoadColumnGroups ran external spec injection.
    wire.set_external_spec(
        R"({"format":"parquet","extfs":{"credential_broker":{"endpoint":"https://retired-broker.invalid/token"}}})");
    auto* property = wire.add_properties();
    property->set_key("external.no_raw_data_mode");
    property->set_value("true");
    auto* pk = wire.add_fields();
    pk->set_fieldid(100);
    pk->set_name("__virtual_pk__");
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    pk->set_autoid(true);
    auto* number = wire.add_fields();
    number->set_fieldid(101);
    number->set_name("number");
    number->set_external_field("number");
    number->set_data_type(proto::schema::DataType::Int64);
    auto* locator = wire.add_fields();
    locator->set_fieldid(102);
    locator->set_name("__source_location__");
    locator->set_data_type(proto::schema::DataType::VarChar);
    auto* length = locator->add_type_params();
    length->set_key("max_length");
    length->set_value("8192");
    auto* vec = wire.add_fields();
    vec->set_fieldid(103);
    vec->set_name("vector");
    vec->set_external_field("source_vector");
    vec->set_data_type(proto::schema::DataType::FloatVector);
    vec->set_nullable(true);
    auto* dim = vec->add_type_params();
    dim->set_key("dim");
    dim->set_value("8");
    auto schema = Schema::ParseFrom(wire);

    const auto info1 = WriteIndexedManifest(path_ + "/retired-broker-1", false);
    const auto info2 = WriteIndexedManifest(path_ + "/retired-broker-2", false);
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info1);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    OpContext ctx;
    ASSERT_NO_THROW(segment.Reopen(&ctx, info2));
    const int64_t offset = 0;
    auto data = segment.bulk_subscript(nullptr, locator_, &offset, 1);
    ASSERT_EQ(data->scalars().string_data().data_size(), 1);
    EXPECT_EQ(data->scalars().string_data().data(0), first_ + "#row=8");
}

TEST_F(SourceLocationOutputTest,
       ArrayEqualityOnIndexedFieldThrowsUnsupportedInNoRawDataMode) {
    auto schema = VectorSchema();
    schema->AddField(FieldMeta(FieldName("tags"),
                               FieldId(106),
                               DataType::ARRAY,
                               DataType::INT64,
                               true,
                               false,
                               std::nullopt,
                               "source_tags"));

    const auto dir = path_ + "/array-eq-no-raw";
    auto info = WriteIndexedManifest(dir, false);
    boost::filesystem::create_directories(dir + "/array_tmp");
    boost::filesystem::create_directories(dir + "/array_objects/");

    auto adapted = index::AdaptIndexType({
        .index_type = index::INVERTED_INDEX_TYPE,
        .field_type = DataType::ARRAY,
        .element_type = DataType::INT64,
        .params = Config{{index::FIELD_ID, 106},
                         {"local_dir", dir + "/array_tmp"},
                         {"nullable", true}},
    });
    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<ArrayView>>::Instance()
            .Create(adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    std::array<int64_t, 2> row0 = {10, 20};
    std::array<int64_t, 2> row1 = {30, 40};
    std::array<int64_t, 2> row2 = {10, 20};
    std::array<int64_t, 1> row3 = {50};
    const std::array<ArrayView, 4> rows{
        ArrayView(reinterpret_cast<char*>(row0.data()),
                  static_cast<int>(row0.size()),
                  sizeof(row0),
                  DataType::INT64,
                  nullptr),
        ArrayView(reinterpret_cast<char*>(row1.data()),
                  static_cast<int>(row1.size()),
                  sizeof(row1),
                  DataType::INT64,
                  nullptr),
        ArrayView(reinterpret_cast<char*>(row2.data()),
                  static_cast<int>(row2.size()),
                  sizeof(row2),
                  DataType::INT64,
                  nullptr),
        ArrayView(reinterpret_cast<char*>(row3.data()),
                  static_cast<int>(row3.size()),
                  sizeof(row3),
                  DataType::INT64,
                  nullptr),
    };
    const std::array<index::ScalarBuildBatch<ArrayView>, 1> batches{
        index::ScalarBuildBatch<ArrayView>{rows, {}}};
    auto artifact =
        std::move(*builder).Build(index::ScalarBuildInput<ArrayView>{batches});

    auto fs_cfg = std::make_shared<milvus_storage::api::Properties>();
    (*fs_cfg)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*fs_cfg)[PROPERTY_FS_ROOT_PATH] = dir + "/array_objects/";
    const auto build_id =
        static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
        600000;
    storage::FileManagerContext ctx({1, 1, kSegmentId, 106},
                                    {kSegmentId, 106, build_id, 1},
                                    storage::CreateChunkManager(fs_cfg),
                                    storage::InitArrowFileSystem(fs_cfg));
    storage::V1DiskSink sink(ctx);
    artifact->Serialize(sink);
    const auto stats = sink.Finish();

    auto* stored = info.add_index_infos();
    stored->set_fieldid(106);
    stored->set_indexid(build_id);
    stored->set_buildid(build_id);
    stored->set_index_version(1);
    stored->set_num_rows(4);
    stored->set_enable_index(true);
    stored->set_index_size(stats.MemSize());
    for (const auto& file : stats.Files()) {
        stored->add_index_file_paths(file.file_name);
    }
    auto add_kv = [&](const char* k, const char* v) {
        auto* kv = stored->add_index_params();
        kv->set_key(k);
        kv->set_value(v);
    };
    add_kv(index::INDEX_TYPE, index::INVERTED_INDEX_TYPE);
    add_kv("warmup", "disable");
    add_kv(milvus::LOAD_PRIORITY, "HIGH");
    sink.ReleaseLocalStaging();

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    EXPECT_FALSE(segment.HasFieldData(FieldId(106)));
    EXPECT_TRUE(segment.HasIndex(FieldId(106)));

    proto::plan::GenericValue val;
    auto* arr = val.mutable_array_val();
    arr->set_element_type(proto::schema::DataType::Int64);
    arr->add_array()->set_int64_val(10);
    arr->add_array()->set_int64_val(20);
    auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(
            FieldId(106), DataType::ARRAY, DataType::INT64, {}, true),
        proto::plan::OpType::Equal,
        val);
    auto filter =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    try {
        (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        FAIL() << "ARRAY == [...] requiring raw verification must throw "
                  "Unsupported";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), Unsupported);
    }
}

TEST(TryAddOutputSizeTest, NegativeStatsThrowUnexpectedErrorNotInvalidParam) {
    int64_t total = 0;
    try {
        (void)TryAddOutputSize(-1, 1, total);
        FAIL() << "negative average_size must throw UnexpectedError";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), UnexpectedError);
    }
    int64_t max_total = std::numeric_limits<int64_t>::max();
    EXPECT_FALSE(TryAddOutputSize(1, 1, max_total));
}

TEST_F(SourceLocationOutputTest,
       GISCoarseConjunctPrunesWithRTreeAndDefersRefineInNoRawDataMode) {
    const bool prev_split =
        SegcoreConfig::default_config().get_enable_gis_split_fusion();
    SegcoreConfig::default_config().set_enable_gis_split_fusion(true);
    auto restore_split = folly::makeGuard([&] {
        SegcoreConfig::default_config().set_enable_gis_split_fusion(prev_split);
    });

    auto schema = VectorSchema();
    schema->AddField(FieldMeta(FieldName("geo"),
                               FieldId(107),
                               DataType::GEOMETRY,
                               true,
                               std::nullopt,
                               "source_geo"));

    const auto dir = path_ + "/gis-conjunct-no-raw";
    auto info = WriteIndexedManifest(dir, false);
    boost::filesystem::create_directories(dir + "/gis_tmp");
    boost::filesystem::create_directories(dir + "/gis_objects/");

    auto adapted = index::AdaptIndexType({
        .index_type = index::RTREE_INDEX_TYPE,
        .field_type = DataType::GEOMETRY,
        .params = Config{{index::FIELD_ID, 107},
                         {"local_dir", dir + "/gis_tmp"},
                         {"nullable", true}},
    });
    auto builder = index::BuilderRegistry<
                       index::ScalarBuildInput<std::string_view>>::Instance()
                       .Create(adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    auto* geos = GetThreadLocalGEOSContext();
    const std::array<std::string, 4> wkbs = {
        Geometry(geos, "POINT (0 0)").to_wkb_string(),
        Geometry(geos, "POINT (1 1)").to_wkb_string(),
        Geometry(geos, "POINT (2 2)").to_wkb_string(),
        Geometry(geos, "POINT (3 3)").to_wkb_string(),
    };
    const std::array<std::string_view, 4> views = {
        wkbs[0], wkbs[1], wkbs[2], wkbs[3]};
    const std::array<index::ScalarBuildBatch<std::string_view>, 1> batches{
        index::ScalarBuildBatch<std::string_view>{views, {}}};
    auto artifact = std::move(*builder).Build(
        index::ScalarBuildInput<std::string_view>{batches});

    auto fs_cfg = std::make_shared<milvus_storage::api::Properties>();
    (*fs_cfg)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*fs_cfg)[PROPERTY_FS_ROOT_PATH] = dir + "/gis_objects/";
    const auto build_id =
        static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
        700000;
    storage::FileManagerContext ctx({1, 1, kSegmentId, 107},
                                    {kSegmentId, 107, build_id, 1},
                                    storage::CreateChunkManager(fs_cfg),
                                    storage::InitArrowFileSystem(fs_cfg));
    storage::V1DiskSink sink(ctx);
    artifact->Serialize(sink);
    const auto stats = sink.Finish();

    auto* stored = info.add_index_infos();
    stored->set_fieldid(107);
    stored->set_indexid(build_id);
    stored->set_buildid(build_id);
    stored->set_index_version(1);
    stored->set_num_rows(4);
    stored->set_enable_index(true);
    stored->set_index_size(stats.MemSize());
    for (const auto& file : stats.Files()) {
        stored->add_index_file_paths(file.file_name);
    }
    auto add_kv = [&](const char* k, const char* v) {
        auto* kv = stored->add_index_params();
        kv->set_key(k);
        kv->set_value(v);
    };
    add_kv(index::INDEX_TYPE, index::RTREE_INDEX_TYPE);
    add_kv("warmup", "disable");
    add_kv(milvus::LOAD_PRIORITY, "HIGH");
    sink.ReleaseLocalStaging();

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    EXPECT_FALSE(segment.HasFieldData(FieldId(107)));
    EXPECT_TRUE(segment.HasIndex(FieldId(107)));

    // 1. Disjoint compound GIS predicate: R-Tree coarse node prunes all rows
    // to empty so Refine short-circuits without touching raw WKB.
    {
        auto p1 = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(FieldId(107), DataType::GEOMETRY, {}, true),
            proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
            "POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10))");
        auto p2 = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(FieldId(107), DataType::GEOMETRY, {}, true),
            proto::plan::GISFunctionFilterExpr_GISOp_Within,
            "POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10))");
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, p1, p2);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, conj);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_TRUE(bitset.none());
    }

    // 2. Overlapping compound GIS predicate: R-Tree produces survivors, and
    // Refine fails cleanly with Unsupported when WKB raw refinement is needed.
    {
        auto p1 = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(FieldId(107), DataType::GEOMETRY, {}, true),
            proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
            "POLYGON ((-1 -1, 1 -1, 1 1, -1 1, -1 -1))");
        auto p2 = std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(FieldId(107), DataType::GEOMETRY, {}, true),
            proto::plan::GISFunctionFilterExpr_GISOp_Within,
            "POLYGON ((-1 -1, 1 -1, 1 1, -1 1, -1 -1))");
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, p1, p2);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, conj);
        try {
            (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
            FAIL() << "nonempty GIS refine survivors must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }
}

TEST_F(SourceLocationOutputTest,
       IndexedJsonSortDisablesOffsetInputAndServesWithoutRawData) {
    auto schema = VectorSchema();
    schema->AddField(FieldMeta(FieldName("meta"),
                               FieldId(108),
                               DataType::JSON,
                               true,
                               std::nullopt,
                               "source_meta"));

    const auto dir = path_ + "/json-sort-no-raw";
    auto info = WriteIndexedManifest(dir, false);
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    std::vector<Json> docs;
    for (const char* raw : {R"({"price": 5.0})",
                            R"({"price": 15.0})",
                            R"({"price": 25.0})",
                            R"({"other": 1})"}) {
        docs.emplace_back(simdjson::padded_string(std::string(raw)));
    }
    auto field_data = std::make_shared<FieldData<Json>>(DataType::JSON, false);
    field_data->add_json_data(docs);
    auto opened = milvus::test::expr_index::BuildIndex(
        FieldId(108),
        DataType::JSON,
        index::ASCENDING_SORT,
        {field_data},
        {{JSON_PATH, "/price"}, {JSON_CAST_TYPE, "DOUBLE"}});
    milvus::test::expr_index::InstallIndex(
        segment, FieldId(108), DataType::JSON, std::move(opened));
    EXPECT_FALSE(segment.HasFieldData(FieldId(108)));
    EXPECT_TRUE(segment.HasJsonIndex(FieldId(108)));

    proto::plan::GenericValue val;
    val.set_float_val(10.0);
    auto unary = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(FieldId(108), DataType::JSON, {"price"}, true),
        proto::plan::OpType::GreaterThan,
        val);
    auto exists = std::make_shared<expr::ExistsExpr>(
        expr::ColumnInfo(FieldId(108), DataType::JSON, {"price"}, true));
    auto qctx = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, &segment, 4, MAX_TIMESTAMP);
    exec::ExecContext ectx(qctx.get());
    exec::ExprSet expr_set(std::vector<expr::TypedExprPtr>{unary, exists},
                           &ectx);
    ASSERT_EQ(expr_set.exprs().size(), 2u);
    EXPECT_FALSE(expr_set.exprs()[0]->SupportOffsetInput());
    EXPECT_FALSE(expr_set.exprs()[1]->SupportOffsetInput());

    auto filter =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, unary);
    auto bitset = query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
    ASSERT_EQ(bitset.size(), 4);
    EXPECT_FALSE(bitset[0]);
    EXPECT_TRUE(bitset[1]);
    EXPECT_TRUE(bitset[2]);
    EXPECT_FALSE(bitset[3]);
}

TEST_F(SourceLocationOutputTest,
       ZeroMaxOutputSizeThrowsConfigInvalidAndEmptyExploreManifestFailsBroken) {
    const auto saved = SegcoreConfig::get_max_output_size();
    SegcoreConfig::set_max_output_size(0);
    auto restore =
        folly::makeGuard([&] { SegcoreConfig::set_max_output_size(saved); });
    const int64_t offset = 0;
    try {
        (void)segment_.bulk_subscript(nullptr, locator_, &offset, 1);
        FAIL() << "zero max_output_size must throw ConfigInvalid";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ConfigInvalid);
    }

    const uint8_t dummy = 0;
    LoonManifest* manifest = nullptr;
    CStatus status = DeserializeExternalExploreManifest(&dummy, 0, &manifest);
    auto free_msg = folly::makeGuard([&] {
        if (status.error_msg != nullptr) {
            free(const_cast<char*>(status.error_msg));
        }
    });
    EXPECT_EQ(status.error_code, DataFormatBroken);
    EXPECT_EQ(manifest, nullptr);
}

namespace {
void
AddTTLField(proto::schema::CollectionSchema& wire, FieldId field) {
    auto* ttl = wire.add_properties();
    ttl->set_key("ttl_field");
    ttl->set_value("expire_at");

    auto* expire_at = wire.add_fields();
    expire_at->set_fieldid(field.get());
    expire_at->set_name("expire_at");
    expire_at->set_external_field("expire_at");
    expire_at->set_data_type(proto::schema::DataType::Timestamptz);
    expire_at->set_nullable(true);
}

void
WriteTTLIndex(proto::segcore::SegmentLoadInfo& info,
              const std::string& directory,
              FieldId field,
              const std::array<int64_t, 4>& ts_values,
              const std::array<bool, 4>& valid_flags,
              const std::string& index_warmup = "disable") {
    auto adapted = index::AdaptIndexType({
        .index_type = index::ASCENDING_SORT,
        .field_type = DataType::TIMESTAMPTZ,
        .params = Config{},
    });
    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<int64_t>>::Instance()
            .Create(adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    const std::array<index::ScalarBuildBatch<int64_t>, 1> batches{
        index::ScalarBuildBatch<int64_t>{
            ts_values, ValidityView::FromExpanded(valid_flags.data())}};
    auto artifact =
        std::move(*builder).Build(index::ScalarBuildInput<int64_t>{batches});

    auto config = std::make_shared<milvus_storage::api::Properties>();
    (*config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*config)[PROPERTY_FS_ROOT_PATH] = directory + "/ttl_idx/";
    boost::filesystem::create_directories(directory + "/ttl_idx/");
    const auto build_id =
        static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
        400000;
    storage::FileManagerContext ctx(
        {1, 1, info.segmentid(), field.get()},
        {info.segmentid(), field.get(), build_id, 1},
        storage::CreateChunkManager(config),
        storage::InitArrowFileSystem(config));
    storage::V1DiskSink sink(ctx);
    artifact->Serialize(sink);
    const auto stats = sink.Finish();

    auto* stored = info.add_index_infos();
    stored->set_fieldid(field.get());
    stored->set_indexid(build_id);
    stored->set_buildid(build_id);
    stored->set_index_version(1);
    stored->set_num_rows(4);
    stored->set_enable_index(true);
    stored->set_index_size(stats.MemSize());
    for (const auto& file : stats.Files()) {
        stored->add_index_file_paths(file.file_name);
    }
    auto* type_param = stored->add_index_params();
    type_param->set_key(index::INDEX_TYPE);
    type_param->set_value(index::ASCENDING_SORT);
    if (!index_warmup.empty()) {
        auto* warmup = stored->add_index_params();
        warmup->set_key(index::WARMUP);
        warmup->set_value(index_warmup);
    }
    auto* priority = stored->add_index_params();
    priority->set_key(milvus::LOAD_PRIORITY);
    priority->set_value("HIGH");
    sink.ReleaseLocalStaging();
}

}  // namespace

TEST_F(SourceLocationOutputTest,
       CollectionScalarIndexSyncRejectsMissingTTLOnLoad) {
    auto node_warmup = DisableNodeIndexWarmup();
    auto lazy = EnableLazyIndexSlots();
    const FieldId ttl(104);
    auto wire = schema_->ToProto();
    AddTTLField(wire, ttl);
    AddWarmupProperty(wire, WARMUP_SCALAR_INDEX_KEY, "sync");
    ChunkedSegmentSealedImpl segment(Schema::ParseFrom(wire),
                                     nullptr,
                                     SegcoreConfig::default_config(),
                                     kSegmentId);
    const auto dir = path_ + "/collection-ttl";
    auto info = WriteManifest(dir + "/manifest", first_);
    ASSERT_NO_FATAL_FAILURE(WriteTTLIndex(
        info, dir, ttl, {1, 2, 3, 4}, {true, true, true, true}, ""));
    const auto& files = info.index_infos(0).index_file_paths();
    ASSERT_FALSE(files.empty());
    const auto fs = GetDefaultArrowFileSystem();
    for (const auto& file : files) {
        ASSERT_TRUE(fs->Move(file, file + ".unavailable").ok());
    }
    segment.SetLoadInfo(info);
    const auto initial = segment.TestGetPublishedStateSnapshot();
    tracer::TraceContext trace;
    EXPECT_THROW(segment.Load(trace, nullptr), SegcoreError);
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), initial);
    for (const auto& file : files) {
        ASSERT_TRUE(fs->Move(file + ".unavailable", file).ok());
    }
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
}

TEST_F(SourceLocationOutputTest,
       EntityTTLWithSTLSortSurvivesDeletedSourceInNoRawDataMode) {
    auto wire = VectorSchema()->ToProto();
    AddTTLField(wire, FieldId(104));
    auto schema = Schema::ParseFrom(wire);
    ASSERT_TRUE(schema->get_ttl_field_id().has_value());
    EXPECT_EQ(*schema->get_ttl_field_id(), FieldId(104));

    // Missing STL_SORT index on ttl_field must fail Load with DataFormatBroken.
    {
        auto info = WriteIndexedManifest(path_ + "/ttl-missing", false);
        ChunkedSegmentSealedImpl segment(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        segment.SetLoadInfo(info);
        tracer::TraceContext trace;
        try {
            segment.Load(trace, nullptr);
            FAIL() << "missing ttl_field STL_SORT must throw DataFormatBroken";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }

    auto run_ttl_case = [&](const std::string& subdir,
                            const std::array<int64_t, 4>& ts_values,
                            const std::array<bool, 4>& valid_flags,
                            int64_t now_us,
                            const std::array<bool, 4>& expected_alive) {
        auto info = WriteIndexedManifest(path_ + "/" + subdir, false);
        ASSERT_NO_FATAL_FAILURE(WriteTTLIndex(
            info, path_ + "/" + subdir, FieldId(104), ts_values, valid_flags));

        ChunkedSegmentSealedImpl segment(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        segment.SetLoadInfo(info);
        tracer::TraceContext trace;
        ASSERT_NO_THROW(segment.Load(trace, nullptr));
        EXPECT_FALSE(segment.HasFieldData(FieldId(104)));
        EXPECT_TRUE(segment.HasIndex(FieldId(104)));

        // Evaluate AlwaysTrueExpr through FilterBitsNode with Entity TTL active:
        // pass read_schema explicitly (mirroring sealed production plans, since
        // SealedFieldLayout::MakePhysicalSchema intentionally omits logical TTL
        // metadata) so ExprSet injects `expire_at IS NULL OR expire_at > now_us`,
        // which must execute purely via STL_SORT with zero source Parquet reads.
        auto always_true = std::make_shared<expr::AlwaysTrueExpr>();
        auto filter = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, always_true);
        auto plan_fragment = plan::PlanFragment(filter);
        auto query_context = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID,
            &segment,
            4,
            MAX_TIMESTAMP,
            0,
            0,
            query::PlanOptions(),
            std::make_shared<exec::QueryConfig>(),
            nullptr,
            std::unordered_map<std::string,
                               std::shared_ptr<exec::BaseConfig>>(),
            now_us);
        query_context->set_read_schema(schema);
        query_context->set_read_snapshot(segment.CaptureReadSnapshot());
        auto row = query::ExecPlanNodeVisitor::ExecuteTask(plan_fragment,
                                                           query_context);
        ASSERT_NE(row, nullptr);
        ASSERT_EQ(row->childrens().size(), 1);
        auto col_vec = query::GetColumnVectorForTest(row->childrens()[0]);
        ASSERT_NE(col_vec, nullptr);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        BitsetType bitset(view);
        bitset.flip();
        ASSERT_EQ(bitset.size(), 4);
        for (size_t i = 0; i < 4; ++i) {
            EXPECT_EQ(bitset[i], expected_alive[i]) << "row " << i;
        }
    };

    constexpr int64_t kNowUs = 1770026400000000LL;
    run_ttl_case("ttl-mixed",
                 {kNowUs - 100, 0, kNowUs + 100, kNowUs - 50},
                 {true, false, true, true},
                 kNowUs,
                 {false, true, true, false});
    run_ttl_case("ttl-all-null",
                 {0, 0, 0, 0},
                 {false, false, false, false},
                 kNowUs,
                 {true, true, true, true});
}

namespace {
void
AddMatchField(proto::schema::CollectionSchema& wire,
              const std::string& warmup_policy = "disable") {
    auto* caption = wire.add_fields();
    caption->set_fieldid(104);
    caption->set_name("caption");
    caption->set_external_field("caption");
    caption->set_data_type(proto::schema::DataType::VarChar);
    caption->set_nullable(true);
    auto* max_len = caption->add_type_params();
    max_len->set_key("max_length");
    max_len->set_value("128");
    auto* match = caption->add_type_params();
    match->set_key("enable_match");
    match->set_value("true");
    auto* analyzer = caption->add_type_params();
    analyzer->set_key("enable_analyzer");
    analyzer->set_value("true");
    auto* warmup = caption->add_type_params();
    warmup->set_key(WARMUP_KEY);
    warmup->set_value(warmup_policy);
}

void
WriteTextIndex(proto::segcore::SegmentLoadInfo& info,
               const std::string& subdir) {
    const auto build_id =
        static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
        500000;
    const std::string staging_dir = subdir + "/text_staging";
    boost::filesystem::create_directories(staging_dir);
    index::TextIndexBuildParams build_params;
    build_params.field_name = "104";
    build_params.value_type = DataType::VARCHAR;
    build_params.analyzer_name = "milvus_tokenizer";
    build_params.analyzer_params = "{}";
    build_params.tantivy_index_version = index::TANTIVY_INDEX_LATEST_VERSION;
    build_params.unique_id = std::to_string(build_id);
    build_params.local_dir = staging_dir;

    index::TextIndexBuilder builder(std::move(build_params));
    const std::array<std::string_view, 4> texts = {
        "quick brown fox", "", "lazy brown dog", "fox jumps high"};
    const std::array<bool, 4> validity = {true, false, true, true};
    builder.AddBatch(index::ScalarBuildBatch<std::string_view>{
        texts, ValidityView::FromExpanded(validity.data())});
    auto artifact = std::move(builder).Finish(4);

    auto remote_cm = storage::RemoteChunkManagerSingleton::GetInstance()
                         .GetRemoteChunkManager();
    const std::string stats_base =
        remote_cm->GetRootPath() + "/text_no_raw_" + std::to_string(build_id);
    storage::FileManagerContext ctx({1, 1, info.segmentid(), 104},
                                    {info.segmentid(), 104, build_id, 1},
                                    remote_cm,
                                    GetDefaultArrowFileSystem());
    ctx.set_stats_base_path(stats_base);
    storage::V1DiskSink sink(ctx, storage::ArtifactStorageNamespace::TextLog);
    artifact->Serialize(sink);
    const auto stats = sink.Finish();
    sink.ReleaseLocalStaging();

    auto& text_stats = (*info.mutable_textstatslogs())[104];
    text_stats.set_fieldid(104);
    text_stats.set_buildid(build_id);
    text_stats.set_version(1);
    text_stats.set_base_path(stats_base);
    text_stats.set_memory_size(stats.MemSize());
    for (const auto& file : stats.Files()) {
        text_stats.add_files(file.file_name);
    }
}
}  // namespace

TEST_F(SourceLocationOutputTest,
       EnableMatchTextIndexSurvivesDeletedSourceInNoRawDataMode) {
    auto wire = VectorSchema()->ToProto();
    AddMatchField(wire);
    auto schema = Schema::ParseFrom(wire);
    // Missing textstatslogs on enable_match field must fail Load with
    // DataFormatBroken.
    {
        auto info = WriteIndexedManifest(path_ + "/text-missing", false);
        ChunkedSegmentSealedImpl segment(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        segment.SetLoadInfo(info);
        tracer::TraceContext trace;
        try {
            segment.Load(trace, nullptr);
            FAIL() << "missing enable_match text index must throw "
                      "DataFormatBroken";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }

    // Build and publish a real Tantivy text index artifact for field 104.
    const std::string subdir = path_ + "/text-indexed";
    auto info = WriteIndexedManifest(subdir, false);
    WriteTextIndex(info, subdir);

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    EXPECT_FALSE(segment.HasFieldData(FieldId(104)));

    // TEXT_MATCH("fox") -> rows 0 and 3 (zero source Parquet reads).
    {
        proto::plan::GenericValue val;
        val.set_string_val("fox");
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(104), DataType::VARCHAR),
            proto::plan::OpType::TextMatch,
            val);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_TRUE(bitset[0]);
        EXPECT_FALSE(bitset[1]);
        EXPECT_FALSE(bitset[2]);
        EXPECT_TRUE(bitset[3]);
    }

    // PHRASE_MATCH("quick brown") -> row 0 only.
    {
        proto::plan::GenericValue val;
        val.set_string_val("quick brown");
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(104), DataType::VARCHAR),
            proto::plan::OpType::PhraseMatch,
            val);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_TRUE(bitset[0]);
        EXPECT_FALSE(bitset[1]);
        EXPECT_FALSE(bitset[2]);
        EXPECT_FALSE(bitset[3]);
    }

    // NOT TEXT_MATCH("fox") preserves 3-valued NULL semantics via the text
    // index's null bitmap: row 1 (NULL) stays excluded -> row 2 only.
    {
        proto::plan::GenericValue val;
        val.set_string_val("fox");
        auto inner = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(104), DataType::VARCHAR, {}, true),
            proto::plan::OpType::TextMatch,
            val);
        auto expr = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, inner);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_FALSE(bitset[0]);
        EXPECT_FALSE(bitset[1]);
        EXPECT_TRUE(bitset[2]);
        EXPECT_FALSE(bitset[3]);
    }

    // TEXT_MATCH_FUZZY("fok", max_edit_distance=1) -> rows 0 and 3.
    {
        proto::plan::GenericValue val;
        val.set_string_val("fok");
        proto::plan::GenericValue dist;
        dist.set_int64_val(1);
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(104), DataType::VARCHAR, {}, true),
            proto::plan::OpType::TextMatchFuzzy,
            val,
            std::vector<proto::plan::GenericValue>{dist});
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto bitset =
            query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
        ASSERT_EQ(bitset.size(), 4);
        EXPECT_TRUE(bitset[0]);
        EXPECT_FALSE(bitset[1]);
        EXPECT_FALSE(bitset[2]);
        EXPECT_TRUE(bitset[3]);
    }

    // Nullable IS NULL without a scalar index fails closed with Unsupported
    // (RequiredReader::Null selects scalar indexes, never Tantivy, and never
    // falls back to deleted source Parquet).
    {
        auto expr = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(FieldId(104), DataType::VARCHAR, {}, true),
            proto::plan::NullExpr_NullOp_IsNull);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        try {
            (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
            FAIL() << "IS NULL on enable_match-only field without scalar index "
                      "must throw Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }

    // Unindexed equality predicate on caption must still fail closed with
    // Unsupported rather than falling back to deleted source Parquet.
    {
        proto::plan::GenericValue val;
        val.set_string_val("quick brown fox");
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(104), DataType::VARCHAR),
            proto::plan::OpType::Equal,
            val);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        try {
            (void)query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
            FAIL() << "unindexed equality on enable_match field must throw "
                      "Unsupported";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), Unsupported);
        }
    }
}

TEST_F(SourceLocationOutputTest, MissingTextArtifactCannotPublish) {
    auto& config = SegcoreConfig::default_config();
    auto lazy = EnableLazyIndexSlots();
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarIndexCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard sync_scalar_warmup(policies);

    auto wire = VectorSchema()->ToProto();
    AddMatchField(wire, "sync");
    auto schema = Schema::ParseFrom(wire);
    auto good = WriteIndexedManifest(path_ + "/valid", false);
    WriteTextIndex(good, path_ + "/valid");
    auto broken = good;
    auto& stats = (*broken.mutable_textstatslogs())[104];
    // Every listed file exists, so resolving the slot succeeds. With Sync
    // warmup, opening the Tantivy reader detects missing engine metadata
    // before publication.
    stats.clear_files();
    const auto& original = good.textstatslogs().at(104);
    for (const auto& file : original.files()) {
        if (!file.starts_with("meta.json")) {
            stats.add_files(file);
        }
    }
    ASSERT_GT(stats.files_size(), 0);
    ASSERT_LT(stats.files_size(), original.files_size());

    tracer::TraceContext trace;
    OpContext ctx;
    ChunkedSegmentSealedImpl segment(schema, nullptr, config, kSegmentId);
    segment.SetLoadInfo(broken);
    const auto empty = segment.TestGetPublishedStateSnapshot();
    EXPECT_THROW(segment.Load(trace, &ctx), SegcoreError);
    ASSERT_EQ(segment.TestGetPublishedStateSnapshot(), empty);

    segment.SetLoadInfo(good);
    ASSERT_NO_THROW(segment.Load(trace, &ctx));
    const auto healthy = segment.TestGetPublishedStateSnapshot();
    EXPECT_THROW(segment.Reopen(&ctx, broken), SegcoreError);
    ASSERT_EQ(segment.TestGetPublishedStateSnapshot(), healthy);

    proto::plan::GenericValue term;
    term.set_string_val("fox");
    auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(FieldId(104), DataType::VARCHAR),
        proto::plan::OpType::TextMatch,
        term);
    auto filter =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    const auto matches =
        query::ExecuteQueryExpr(filter, &segment, 4, MAX_TIMESTAMP);
    ASSERT_EQ(matches.size(), 4);
    EXPECT_EQ(matches.count(), 2);
    EXPECT_TRUE(matches[0]);
    EXPECT_TRUE(matches[3]);

    auto replacement = good;
    replacement.clear_textstatslogs();
    WriteTextIndex(replacement, path_ + "/replacement");
    ASSERT_NO_THROW(segment.Reopen(&ctx, replacement));
    const auto registrations = segment.IndexRegistrations(FieldId(104));
    ASSERT_EQ(registrations.size(), 1);
    EXPECT_EQ(registrations.front().key.identity,
              IndexIdentity::PreBuiltIndex(
                  replacement.textstatslogs().at(104).buildid()));
}

TEST_F(SourceLocationOutputTest, SchemaOnlyReopenReusesTTLAndTextReaders) {
    StorageUsageTrackingGuard track_reads;
    auto policies =
        cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
    policies.scalarIndexCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard sync_scalar_warmup(policies);

    const FieldId ttl(105);
    auto wire = VectorSchema()->ToProto();
    AddMatchField(wire, "sync");
    AddTTLField(wire, ttl);
    auto schema = Schema::ParseFrom(wire);
    auto info = WriteIndexedManifest(path_ + "/cached", false, "sync");
    WriteTextIndex(info, path_ + "/cached");
    ASSERT_NO_FATAL_FAILURE(WriteTTLIndex(info,
                                          path_ + "/cached",
                                          ttl,
                                          {0, 0, 0, 0},
                                          {false, false, false, false},
                                          "sync"));

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));
    const auto initial = segment.TestGetPublishedStateSnapshot();
    auto updated = std::make_shared<Schema>(*schema);
    updated->set_schema_version(schema->get_schema_version() + 1);
    OpContext ctx;
    ASSERT_NO_THROW(segment.LazyCheckSchema(updated, &ctx));
    const auto reopened = segment.TestGetPublishedStateSnapshot();
    ASSERT_NE(reopened, initial);
    for (auto field : {ttl, FieldId(104)}) {
        const auto entries = segment.IndexRegistrations(field);
        ASSERT_EQ(entries.size(), 1);
        const auto old_entry =
            initial->runtime->indexes.FindEntry(entries.front().key);
        ASSERT_NE(old_entry, nullptr);
        EXPECT_EQ(reopened->runtime->indexes.FindEntry(entries.front().key),
                  old_entry);
        // Under Sync warmup, Load warmed the slot and schema-only Reopen reused
        // it without re-pinning.
        OpContext request;
        auto reader = segment.CreateIndexReader(&request, entries.front().key);
        ASSERT_NE(reader, nullptr);
        reader->Prefetch();
        EXPECT_GT(request.storage_usage.scanned_total_bytes.load(), 0);
        EXPECT_EQ(request.storage_usage.scanned_cold_bytes.load(), 0);
    }
    EXPECT_EQ(ctx.storage_usage.scanned_total_bytes.load(), 0);

    // Reusing the catalog ID for a rebuilt TTL index requires a fresh open.
    auto broken = info;
    auto* rebuilt = broken.mutable_index_infos(1);
    ASSERT_EQ(rebuilt->fieldid(), ttl.get());
    rebuilt->set_buildid(rebuilt->buildid() + 1);
    rebuilt->clear_index_file_paths();
    rebuilt->add_index_file_paths(path_ + "/missing-ttl");
    EXPECT_THROW(segment.Reopen(&ctx, broken), SegcoreError);
    EXPECT_EQ(segment.TestGetPublishedStateSnapshot(), reopened);
}

TEST_F(SourceLocationOutputTest, WarmupPolicyRespectedOnLoadAndLazyValidation) {
    StorageUsageTrackingGuard track_reads;
    auto& config = SegcoreConfig::default_config();
    auto lazy = EnableLazyIndexSlots();

    auto disable_warmup = DisableNodeIndexWarmup();

    const FieldId ttl(105);
    auto wire = VectorSchema()->ToProto();
    AddMatchField(wire);
    AddTTLField(wire, ttl);
    auto schema = Schema::ParseFrom(wire);
    auto info = WriteIndexedManifest(path_ + "/lazy-cold", false);
    WriteTextIndex(info, path_ + "/lazy-cold");
    ASSERT_NO_FATAL_FAILURE(WriteTTLIndex(info,
                                          path_ + "/lazy-cold",
                                          ttl,
                                          {0, 0, 0, 0},
                                          {false, false, false, false}));

    ChunkedSegmentSealedImpl segment(schema, nullptr, config, kSegmentId);
    segment.SetLoadInfo(info);
    tracer::TraceContext trace;
    OpContext load_ctx;
    ASSERT_NO_THROW(segment.Load(trace, &load_ctx));
    // With warmup disabled, Load must not synchronously read or materialize any
    // required serving index (ANN, TTL, or Text).
    EXPECT_EQ(load_ctx.storage_usage.scanned_total_bytes.load(), 0);
    const auto snapshot = segment.TestGetPublishedStateSnapshot();
    for (auto field : {FieldId(103), ttl, FieldId(104)}) {
        const auto regs = segment.IndexRegistrations(field);
        ASSERT_EQ(regs.size(), 1);
        const auto entry =
            snapshot->runtime->indexes.FindEntry(regs.front().key);
        ASSERT_NE(entry, nullptr);
        EXPECT_EQ(entry->Peek(), nullptr)
            << "disabled warmup must keep lazy entry unresolved for field "
            << field.get();
    }

    // First query lazily opens and serves valid ANN + Text indexes.
    {
        SearchInfo search;
        search.field_id_ = FieldId(103);
        search.topk_ = 2;
        search.metric_type_ = "L2";
        search.search_params_ = Config{{"ef", 8}};
        const float query[8] = {};
        SearchResult result;
        result.read_snapshot_ = segment.CaptureReadSnapshot();
        OpContext search_ctx;
        ASSERT_NO_THROW(
            static_cast<const SegmentInternalInterface&>(segment).vector_search(
                search,
                query,
                nullptr,
                1,
                MAX_TIMESTAMP,
                BitsetView{},
                &search_ctx,
                result));
        ASSERT_EQ(result.seg_offsets_.size(), 2);
        EXPECT_GT(search_ctx.storage_usage.scanned_cold_bytes.load(), 0);
    }

    // With warmup disabled, an all-null ANN index is deferred at Load and still
    // rejected with DataFormatBroken on first search.
    {
        ChunkedSegmentSealedImpl all_null_seg(
            VectorSchema(), nullptr, config, kSegmentId);
        all_null_seg.SetLoadInfo(
            WriteIndexedManifest(path_ + "/lazy-all-null", true));
        ASSERT_NO_THROW(all_null_seg.Load(trace, nullptr));
        SearchInfo search;
        search.field_id_ = FieldId(103);
        search.topk_ = 2;
        search.metric_type_ = "L2";
        search.search_params_ = Config{{"ef", 8}};
        const float query[8] = {};
        SearchResult result;
        result.read_snapshot_ = all_null_seg.CaptureReadSnapshot();
        try {
            static_cast<const SegmentInternalInterface&>(all_null_seg)
                .vector_search(search,
                               query,
                               nullptr,
                               1,
                               MAX_TIMESTAMP,
                               BitsetView{},
                               nullptr,
                               result);
            FAIL() << "expected DataFormatBroken on lazy all-null ANN search";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken);
        }
    }

    // With warmup disabled, missing text metadata defers Load and surfaces on
    // first TEXT_MATCH query.
    {
        auto match_wire = VectorSchema()->ToProto();
        AddMatchField(match_wire);
        auto match_schema = Schema::ParseFrom(match_wire);
        auto broken = WriteIndexedManifest(path_ + "/lazy-broken-text", false);
        WriteTextIndex(broken, path_ + "/lazy-broken-text");
        auto& stats = (*broken.mutable_textstatslogs())[104];
        const auto original_files = stats.files();
        stats.clear_files();
        for (const auto& file : original_files) {
            if (!file.starts_with("meta.json")) {
                stats.add_files(file);
            }
        }
        ChunkedSegmentSealedImpl broken_seg(
            match_schema, nullptr, config, kSegmentId);
        broken_seg.SetLoadInfo(broken);
        ASSERT_NO_THROW(broken_seg.Load(trace, nullptr));
        proto::plan::GenericValue term;
        term.set_string_val("fox");
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(FieldId(104), DataType::VARCHAR),
            proto::plan::OpType::TextMatch,
            term);
        auto filter =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        EXPECT_THROW((void)query::ExecuteQueryExpr(
                         filter, &broken_seg, 4, MAX_TIMESTAMP),
                     SegcoreError);
    }
}

TEST_F(SourceLocationOutputTest, CapabilityBasedANNAdmissionAtLoad) {
    auto schema = VectorSchema();
    auto base = WriteIndexedManifest(path_ + "/cap-base", false);
    tracer::TraceContext trace;

    // NO_TRAIN, interim (*_CC / SCANN_DVR), and unregistered index types must
    // be rejected at Load with DataFormatBroken regardless of warmup policy.
    for (const std::string& rejected :
         {"FLAT", "BIN_FLAT", "SCANN_DVR", "IVF_FLAT_CC", "UNREGISTERED_ANN"}) {
        auto invalid = base;
        for (auto& kv :
             *invalid.mutable_index_infos(0)->mutable_index_params()) {
            if (kv.key() == index::INDEX_TYPE) {
                kv.set_value(rejected);
            }
        }
        ChunkedSegmentSealedImpl seg(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        seg.SetLoadInfo(invalid);
        try {
            seg.Load(trace, nullptr);
            FAIL() << "expected DataFormatBroken for index type " << rejected;
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), DataFormatBroken)
                << "index type " << rejected;
        }
    }

    // Trained persisted Knowhere index types outside the legacy 6-type list
    // (such as IVF_RABITQ) are admitted without hardcoded allowlists.
    const auto& features =
        knowhere::IndexFactory::Instance().GetIndexFeatures();
    if (features.find(knowhere::IndexEnum::INDEX_FAISS_IVFRABITQ) !=
        features.end()) {
        auto info =
            WriteManifest(path_ + "/cap-rabitq", first_, "number", true);
        const auto version =
            knowhere::Version::GetCurrentVersion().VersionNumber();
        auto adapted = index::AdaptIndexType({
            .index_type = knowhere::IndexEnum::INDEX_FAISS_IVFRABITQ,
            .field_type = DataType::VECTOR_FLOAT,
            .index_engine_version = version,
            .params = Config{{index::METRIC_TYPE, "L2"},
                             {DIM_KEY, 8},
                             {INDEX_NUM_ROWS_KEY, 4},
                             {NUM_ROWS_KEY, 4},
                             {"nullable", true},
                             {"nlist", 1}},
        });
        auto builder =
            index::BuilderRegistry<index::VectorBuildInput<float>>::Instance()
                .Create(adapted.family, adapted.params);
        const bool validity[] = {true, false, true, true};
        std::vector<float> values(24);
        for (size_t i = 0; i < values.size(); ++i) {
            values[i] = static_cast<float>(i / 8);
        }
        auto artifact = std::move(*builder).Build({
            .physical_values = values,
            .logical_rows = 4,
            .physical_rows = 3,
            .dim = 8,
            .parent_validity = ValidityView::FromExpanded(validity),
        });
        auto cfg = std::make_shared<milvus_storage::api::Properties>();
        (*cfg)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*cfg)[PROPERTY_FS_ROOT_PATH] = path_ + "/cap-rabitq/objects/";
        boost::filesystem::create_directories(path_ + "/cap-rabitq/objects/");
        const auto build_id =
            static_cast<int64_t>(milvus::test::expr_index::NextFixtureId()) +
            200000;
        storage::FileManagerContext context({1, 1, kSegmentId, 103},
                                            {kSegmentId, 103, build_id, 1},
                                            storage::CreateChunkManager(cfg),
                                            storage::InitArrowFileSystem(cfg));
        storage::V1DiskSink sink(context);
        artifact->Serialize(sink);
        const auto stats = sink.Finish();
        auto* stored = info.add_index_infos();
        stored->set_fieldid(103);
        stored->set_indexid(build_id);
        stored->set_buildid(build_id);
        stored->set_index_version(1);
        stored->set_current_index_version(version);
        stored->set_num_rows(4);
        stored->set_enable_index(true);
        stored->set_index_size(stats.MemSize());
        for (const auto& file : stats.Files()) {
            stored->add_index_file_paths(file.file_name);
        }
        for (const auto& [key, value] : adapted.params.items()) {
            auto* param = stored->add_index_params();
            param->set_key(key);
            param->set_value(value.is_string() ? value.get<std::string>()
                                               : value.dump());
        }
        auto* warmup = stored->add_index_params();
        warmup->set_key("warmup");
        warmup->set_value("sync");
        auto* priority = stored->add_index_params();
        priority->set_key(milvus::LOAD_PRIORITY);
        priority->set_value("HIGH");
        sink.ReleaseLocalStaging();

        ChunkedSegmentSealedImpl seg(
            schema, nullptr, SegcoreConfig::default_config(), kSegmentId);
        seg.SetLoadInfo(info);
        ASSERT_NO_THROW(seg.Load(trace, nullptr));
    }
}
