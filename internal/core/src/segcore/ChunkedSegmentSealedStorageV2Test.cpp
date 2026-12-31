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
#include <arrow/array/array_base.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/record_batch.h>
#include <arrow/type_fwd.h>
#include <arrow/util/base64.h>
#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <fmt/core.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include "storage/EntryStreamUtils.h"
#include "storage/Util.h"
#include "milvus-storage/common/extend_status.h"
#include "common/Utils.h"
#include <parquet/arrow/writer.h>
#include <arrow/filesystem/mockfs.h>
#include <boost/filesystem/operations.hpp>

#include "test_utils/Constants.h"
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
#include <map>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>
#include "segcore/default_fs.h"
#include "segcore/external_utils_c.h"

#include "NamedType/named_type_impl.hpp"
#include "cachinglayer/Manager.h"
#include "cachinglayer/CacheSlot.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/JsonCastType.h"
#include "common/LoadInfo.h"
#include "common/LoadSchedulingPriority.h"
#include "common/Schema.h"
#include "common/Span.h"
#include "common/SystemProperty.h"
#include "common/Types.h"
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
#include "index/Index.h"
#include "index/IndexFactory.h"
#include "index/IndexInfo.h"
#include "index/Meta.h"
#include "index/ScalarIndex.h"
#include "index/TextMatchIndex.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/packed/writer.h"
#include "milvus-storage/segment/segment_writer.h"
#include "milvus-storage/transaction/transaction.h"
#include "mmap/ChunkedColumnGroup.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentChunkReader.h"
#include "segcore/SegmentSealed.h"
#include "segcore/TextColumnCache.h"
#include "segcore/search_result_export_c.h"
#include "segcore/Types.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "storage/FileManager.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "storage/ThreadPool.h"
#include "storage/Types.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/PlannerCipherPlugin.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/prefetch_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::segcore::storagev1translator;

namespace {
std::string
UniqueManifestTestPath(const std::string& prefix) {
    return (boost::filesystem::path(TestLocalPath) /
            boost::filesystem::unique_path(prefix + "_%%%%-%%%%-%%%%-%%%%"))
        .string();
}

bool
IsLazyColumnForTest(const std::shared_ptr<ChunkedColumnInterface>& column) {
    auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
    EXPECT_NE(proxy, nullptr);
    return proxy != nullptr && proxy->IsLazy();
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

class RawLookupOnlyIndex : public index::ScalarIndex<int64_t> {
 public:
    RawLookupOnlyIndex() : index::ScalarIndex<int64_t>("raw_lookup_only") {
    }

    index::ScalarIndexType
    GetIndexType() const override {
        return index::ScalarIndexType::STLSORT;
    }

    void
    Build(size_t, const int64_t*, const bool* = nullptr) override {
    }

    const TargetBitmap
    In(size_t, const int64_t*) override {
        return {};
    }

    const TargetBitmap
    NotIn(size_t, const int64_t*) override {
        return {};
    }

    const TargetBitmap
    IsNull() override {
        return {};
    }

    TargetBitmap
    IsNotNull() override {
        return {};
    }

    const TargetBitmap
    Range(const int64_t&, OpType) override {
        return {};
    }

    const TargetBitmap
    Range(const int64_t&, bool, const int64_t&, bool) override {
        return {};
    }

    std::optional<int64_t>
    Reverse_Lookup(size_t offset) const override {
        last_lookup_offset = offset;
        return static_cast<int64_t>(offset);
    }

    void
    Build(const Config& = {}) override {
    }

    BinarySet
    Serialize(const Config& = {}) override {
        return {};
    }

    void
    Load(const BinarySet&, const Config& = {}) override {
    }

    void
    Load(milvus::tracer::TraceContext, const Config& = {}) override {
    }

    int64_t
    Count() override {
        return 0;
    }

    int64_t
    Size() override {
        return 0;
    }

    index::IndexStatsPtr
    Upload(const Config& = {}) override {
        return nullptr;
    }

    const bool
    HasRawData() const override {
        return true;
    }

    mutable size_t last_lookup_offset = 0;
};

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
    void
    CheckAddedTextOnLegacyV2(bool enable_match);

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
        auto file_manager_ctx = storage::FileManagerContext();
        file_manager_ctx.fieldDataMeta.field_schema.set_data_type(
            milvus::proto::schema::Int64);
        file_manager_ctx.fieldDataMeta.field_schema.set_fieldid(fid.get());
        file_manager_ctx.fieldDataMeta.field_id = fid.get();
        milvus::storage::IndexMeta index_meta;
        index_meta.field_id = fid.get();
        index_meta.build_id = 1000 + fid.get();
        index_meta.index_version = 2000 + fid.get();
        file_manager_ctx.indexMeta = index_meta;

        index::CreateIndexInfo create_index_info;
        create_index_info.field_type = milvus::DataType::INT64;
        create_index_info.index_type = index_type;
        auto index = index::IndexFactory::GetInstance().CreateScalarIndex(
            create_index_info, file_manager_ctx);

        std::vector<int64_t> data(RowCount());
        std::iota(data.begin(), data.end(), 0);
        index->BuildWithRawDataForUT(data.size(), data.data());

        segcore::LoadIndexInfo load_index_info;
        load_index_info.index_params = GenIndexParams(index.get());
        load_index_info.cache_index =
            CreateTestCacheIndex("int64_scalar_index", std::move(index));
        load_index_info.field_id = fid.get();
        segment->LoadIndex(load_index_info);
    }

    void
    LoadString1ScalarIndex(const std::string& index_type) {
        auto fid = fields.at("string1");
        auto file_manager_ctx = storage::FileManagerContext();
        file_manager_ctx.fieldDataMeta.field_schema.set_data_type(
            milvus::proto::schema::VarChar);
        file_manager_ctx.fieldDataMeta.field_schema.set_fieldid(fid.get());
        file_manager_ctx.fieldDataMeta.field_id = fid.get();
        milvus::storage::IndexMeta index_meta;
        index_meta.field_id = fid.get();
        index_meta.build_id = 1000 + fid.get();
        index_meta.index_version = 2000 + fid.get();
        file_manager_ctx.indexMeta = index_meta;

        index::CreateIndexInfo create_index_info;
        create_index_info.field_type = milvus::DataType::VARCHAR;
        create_index_info.index_type = index_type;
        auto index = index::IndexFactory::GetInstance().CreateScalarIndex(
            create_index_info, file_manager_ctx);

        std::vector<std::string> data;
        data.reserve(RowCount());
        for (int64_t i = 0; i < RowCount(); ++i) {
            data.push_back("test" + std::to_string(i));
        }
        if (index_type == index::MARISA_TRIE) {
            // MARISA inherits the protobuf-based string UT builder; the
            // inverted index overload accepts std::string objects directly.
            proto::schema::StringArray values;
            for (const auto& value : data) {
                values.add_data(value);
            }
            const auto serialized = values.SerializeAsString();
            index->BuildWithRawDataForUT(serialized.size(), serialized.data());
        } else {
            index->BuildWithRawDataForUT(data.size(), data.data());
        }

        segcore::LoadIndexInfo load_index_info;
        load_index_info.index_params = GenIndexParams(index.get());
        load_index_info.cache_index =
            CreateTestCacheIndex("string1_scalar_index", std::move(index));
        load_index_info.field_id = fid.get();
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
                EXPECT_EQ(snapshot->runtime->vector_indexings.count(vec), 0);
                EXPECT_FALSE(snapshot->binlog_index_bitset[vec.get() -
                                                           START_USER_FIELDID]);
                continue;
            }

            ASSERT_TRUE(snapshot->runtime->vector_indexings.count(vec));
            EXPECT_TRUE(
                snapshot->binlog_index_bitset[vec.get() - START_USER_FIELDID]);
            auto slot =
                snapshot->runtime->vector_indexings.at(vec)->indexing_.Peek();
            ASSERT_NE(slot, nullptr);
            if (warmup == CacheWarmupPolicy::CacheWarmupPolicy_Disable) {
                EXPECT_FALSE(column->IsMaterialized());
                EXPECT_FALSE(slot->IsCached(0));
            } else if (warmup == CacheWarmupPolicy::CacheWarmupPolicy_Sync) {
                EXPECT_TRUE(column->IsMaterialized());
                EXPECT_TRUE(slot->IsCached(0));
            }

            auto first =
                cachinglayer::SemiInlineGet(slot->PinCells(&op_ctx, {0}));
            EXPECT_TRUE(column->IsMaterialized());
            EXPECT_EQ(first->get_cell_of(0)->Count(), num_rows);
            auto second =
                cachinglayer::SemiInlineGet(slot->PinCells(&op_ctx, {0}));
            EXPECT_EQ(first->get_cell_of(0), second->get_cell_of(0));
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
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("int64"));
    auto string_column =
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            fields.at("string1"));
    ASSERT_NE(int64_column, nullptr);
    ASSERT_NE(string_column, nullptr);
    auto snapshot = segment_impl->TestGetPublishedStateSnapshot();

    const std::vector<
        std::pair<FieldId, std::shared_ptr<ChunkedColumnInterface>>>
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
    auto reopened_column = reopened_snapshot->runtime->fields.at(text_field);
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
    auto column = snapshot->runtime->fields.at(fields.at("int64"));
    ASSERT_NE(column, nullptr);
    EXPECT_TRUE(IsLazyColumnForTest(column));
    int64_t first_offset = 0;
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

    folly::CancellationSource source;
    source.requestCancellation();
    milvus::OpContext cancelled_ctx(source.getToken());
    try {
        (void)manifest_segment->num_chunk_data(fields.at("int64"),
                                               &cancelled_ctx);
        FAIL() << "expected cancelled field metadata materialization";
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
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
            field_id);
    ASSERT_NE(column, nullptr);
    int64_t first_offset = 0;
    EXPECT_FALSE(column->CellsLoaded(&first_offset, 1));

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
        segment_impl->TestGetPublishedStateSnapshot()->runtime->fields.at(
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

    int64_t value = 0;
    column->BulkPrimitiveValueAt(nullptr, &value, &first_offset, 1);
    EXPECT_TRUE(column->CellsLoaded(&first_offset, 1));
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
                                 std::shared_ptr<ChunkedColumnInterface> column,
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
                                  milvus::LoadSchedulingPriority::Urgent);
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
        for (const auto& [field_id, column] : std::vector<
                 std::pair<FieldId, std::shared_ptr<ChunkedColumnInterface>>>{
                 {RowFieldID, row_id_column},
                 {pk, pk_column},
                 {TimestampFieldID, timestamp_column}}) {
            ASSERT_NE(column, nullptr);
            EXPECT_EQ(column->IsInMultiFieldColumnGroup(),
                      !separate_timestamp || field_id != TimestampFieldID);
            EXPECT_FALSE(IsLazyColumnForTest(column));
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
    milvus::OpContext op_ctx;
    segment_impl->Reopen(
        &op_ctx,
        MakeV3ManifestLoadInfo(test_data_b, 3164 + (GetParam() ? 100 : 0)),
        mmap_schema);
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

    auto read_value = [](const std::shared_ptr<ChunkedColumnInterface>& column,
                         int64_t offset) {
        int64_t value = -1;
        column->BulkPrimitiveValueAt(nullptr, &value, &offset, 1);
        return value;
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
    auto old_dropped = old_snapshot->runtime->fields.at(dropped_field);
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
    EXPECT_TRUE(old_snapshot->schema->has_field(dropped_field));
    EXPECT_FALSE(new_snapshot->schema->has_field(dropped_field));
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
    auto read_int64 = [](const std::shared_ptr<ChunkedColumnInterface>& column,
                         int64_t offset) {
        int64_t value = -1;
        column->BulkPrimitiveValueAt(nullptr, &value, &offset, 1);
        return value;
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

TEST_P(TestLazyManifest, EagerManifestSyncWarmupHonorsInFlightCancellation) {
    LazyColumnGroupGuard lazy_group_guard(false);
    auto warmup_policies =
        milvus::cachinglayer::TieredStorageConfig::GetInstance()
            .warmup_policies();
    warmup_policies.scalarFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    warmup_policies.vectorFieldCacheWarmupPolicy =
        CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    CacheWarmupPolicyGuard warmup_guard(warmup_policies);

    const auto base_path = UniqueManifestTestPath(
        std::string("eager_manifest_sync_warmup_cancel_") +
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

    auto load_info =
        MakeV3ManifestLoadInfo(test_data, 3175 + (GetParam() ? 100 : 0));
    auto seg = segcore::CreateSealedSegment(schema_,
                                            nullptr,
                                            load_info.segmentid(),
                                            SegcoreConfig::default_config(),
                                            false);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(seg.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(std::move(load_info));

    auto& budget =
        milvus::storage::TransientMemoryBudget::GetLoadTransientBudget();
    auto old_capacity = budget.CapacityBytes();
    budget.SetCapacityBytes(1);
    budget.Acquire(1);
    bool budget_released = false;
    auto release_budget = [&]() {
        if (!budget_released) {
            budget_released = true;
            budget.Release(1);
            budget.SetCapacityBytes(old_capacity);
        }
    };
    auto budget_cleanup = folly::makeGuard([&]() { release_budget(); });

    folly::CancellationSource source;
    milvus::OpContext op_ctx(source.getToken());
    auto load_future = std::async(std::launch::async, [&]() {
        milvus::tracer::TraceContext trace_ctx;
        sealed->Load(trace_ctx, &op_ctx);
    });

    // Wait until Load is blocked inside sync warmup's LoadCellBatchAsync.
    ASSERT_EQ(load_future.wait_for(std::chrono::milliseconds(150)),
              std::future_status::timeout);

    source.requestCancellation();
    auto status = load_future.wait_for(std::chrono::seconds(3));
    if (status != std::future_status::ready) {
        release_budget();
        load_future.wait();
        FAIL() << "Load remained blocked in sync warmup after cancellation";
    }

    try {
        load_future.get();
        FAIL() << "expected FollyCancel from Load";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::FollyCancel);
    }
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
    EXPECT_FALSE(state->load_info->HasFieldInLoadedManifest(extra_));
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
    ASSERT_FALSE(before->load_info->HasFieldInLoadedManifest(extra_));

    milvus::OpContext op_ctx;
    segment.Reopen(&op_ctx, WriteManifest(path + "/new", true));

    auto after = segment.TestGetPublishedStateSnapshot();
    EXPECT_TRUE(after->load_info->HasFieldInLoadedManifest(extra_));
    EXPECT_FALSE(before->load_info->HasFieldInLoadedManifest(extra_));
    ASSERT_TRUE(after->load_info->HasFieldInSchema(extra_));
    int64_t offset = 0;
    auto values = segment.bulk_subscript(nullptr, extra_, &offset, 1);
    ASSERT_EQ(values->scalars().string_data().data_size(), 1);
    EXPECT_EQ(values->scalars().string_data().data(0), "refreshed");
}

TEST(ExternalParquetManifestLoad, SchemaOnlyReopenReusesLoadedColumns) {
    const FieldId number(100), extra(101), pk(102);
    auto source_schema = std::make_shared<Schema>();
    source_schema->AddField(FieldMeta(FieldName("number"),
                                      number,
                                      DataType::INT64,
                                      false,
                                      std::nullopt,
                                      "number"));
    source_schema->set_external_source("s3://test-bucket/data");
    source_schema->set_external_spec(R"({"format":"parquet"})");
    const auto path = UniqueManifestTestPath("external_parquet_schema_reopen");
    StorageV2TempDirGuard dir_guard(GetDefaultArrowFileSystem(), path);
    milvus::test::V3SegmentTestData data(
        source_schema, 1, 8, 1, TestLocalPath, path, "number");

    auto schema = std::make_shared<Schema>(*source_schema);
    schema->AddField(
        FieldName("virtual_pk"), pk, DataType::INT64, false, std::nullopt);
    schema->set_primary_field_id(pk);
    schema->set_schema_version(1);
    constexpr int64_t segment_id = 3194;
    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), segment_id);
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(segment_id);
    info.set_collectionid(1);
    info.set_partitionid(1);
    info.set_num_of_rows(8);
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(data.ManifestPathJson());
    segment.SetLoadInfo(info);
    milvus::tracer::TraceContext trace_ctx;
    segment.Load(trace_ctx, nullptr);
    auto before = segment.TestGetPublishedStateSnapshot();
    auto loaded_column = before->runtime->fields.at(number);

    auto new_schema = std::make_shared<Schema>(*schema);
    new_schema->AddField(FieldMeta(FieldName("extra"),
                                   extra,
                                   DataType::INT64,
                                   true,
                                   std::nullopt,
                                   "extra"));
    new_schema->set_schema_version(2);

    ASSERT_NO_THROW(segment.Reopen(new_schema));
    auto after = segment.TestGetPublishedStateSnapshot();
    EXPECT_TRUE(after->schema->has_field(extra));
    EXPECT_FALSE(after->load_info->HasFieldInLoadedManifest(extra));
    EXPECT_EQ(after->runtime->fields.at(number), loaded_column);
}

TEST(LazyManifest, ExternalMappedColumnsStayColdUntilRead) {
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
    schema->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk);

    // A cold external load must not need even the Parquet footer.
    const auto parquet_path = data.GetColumnGroups()->at(0)->files.front().path;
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
    segment->SetLoadInfo(info);
    milvus::tracer::TraceContext trace_ctx;
    {
        // The group's single preopen fails on the missing footer. No field
        // tasks should run before the retry with lazy loading enabled.
        LazyColumnGroupGuard regular(false);
        int submitted = 0;
        milvus::ThreadPool::SubmitHook hook =
            [&](milvus::ThreadPool::SubmitPhase phase) {
                if (phase == milvus::ThreadPool::SubmitPhase::kBeforeEnqueue) {
                    ++submitted;
                }
            };
        milvus::ThreadPool::SetSubmitHookForTest(&hook);
        auto reset_hook = folly::makeGuard(
            [] { milvus::ThreadPool::SetSubmitHookForTest(nullptr); });
        EXPECT_THROW(segment->Load(trace_ctx, nullptr), SegcoreError);
        EXPECT_EQ(submitted, 1);
    }
    ASSERT_NO_THROW(segment->Load(trace_ctx, nullptr));
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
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
    int64_t values[4];
    number_column->BulkPrimitiveValueAt(
        nullptr, values, offsets, 4, /*small_int_raw_type=*/false);
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(values[i], offsets[i]);
    }
    EXPECT_TRUE(number_column->IsMaterialized());
    // Separate Tasks from the same physical CG materialize independently.
    EXPECT_FALSE(text_column->IsMaterialized());
    auto expected = DataGen(source_schema, rows, 42).get_col<std::string>(text);
    size_t seen = 0;
    text_column->BulkRawStringAt(
        nullptr,
        [&](std::string_view value, size_t i, bool valid) {
            ASSERT_LT(i, 4);
            EXPECT_TRUE(valid);
            EXPECT_EQ(value, expected[offsets[i]]);
            ++seen;
        },
        offsets,
        4);
    EXPECT_EQ(seen, 4);
    EXPECT_TRUE(text_column->IsMaterialized());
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
    auto file_manager_ctx = storage::FileManagerContext();
    file_manager_ctx.fieldDataMeta.field_schema.set_data_type(
        milvus::proto::schema::Int64);
    file_manager_ctx.fieldDataMeta.field_schema.set_fieldid(fid.get());
    file_manager_ctx.fieldDataMeta.field_id = fid.get();
    milvus::storage::IndexMeta index_meta;
    index_meta.field_id = fid.get();
    index_meta.build_id = rand();
    index_meta.index_version = rand();
    file_manager_ctx.indexMeta = index_meta;
    index::CreateIndexInfo create_index_info;
    create_index_info.field_type = milvus::DataType::INT64;
    create_index_info.index_type = index::INVERTED_INDEX_TYPE;
    auto index = index::IndexFactory::GetInstance().CreateScalarIndex(
        create_index_info, file_manager_ctx);
    std::vector<int64_t> data(test_data_count * chunk_num);
    auto pw = segment->chunk_data<int64_t>(nullptr, fid, 0);
    auto d = pw.get();
    std::copy(
        d.data(), d.data() + test_data_count, data.begin() + test_data_count);

    index->BuildWithRawDataForUT(data.size(), data.data());
    segcore::LoadIndexInfo load_index_info;
    load_index_info.index_params = GenIndexParams(index.get());
    load_index_info.cache_index =
        CreateTestCacheIndex("test_index", std::move(index));
    load_index_info.field_id = fid.get();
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

TEST_P(TestChunkSegmentStorageV2, TestColumnExprWithScalarIndexRawData) {
    LoadInt64ScalarIndex(index::ASCENDING_SORT);
    ASSERT_TRUE(segment->HasRawData(fields.at("int64").get()));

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

TEST_P(TestChunkSegmentStorageV2,
       TestChunkDataAccessorFallsBackWhenPinnedIndexViewIsEmpty) {
    SegmentChunkReader reader(nullptr, segment.get(), RowCount());

    auto accessor = reader.GetChunkDataAccessor(
        milvus::DataType::INT64, fields.at("int64"), 0, {});

    auto value = accessor(7);
    ASSERT_TRUE(value.has_value());
    ASSERT_EQ(7, segcore::get_from_variant<int64_t>(value));
}

TEST_P(TestChunkSegmentStorageV2,
       TestChunkDataAccessorUsesGlobalOffsetForFieldLevelScalarIndex) {
    auto raw_lookup_index = std::make_unique<RawLookupOnlyIndex>();
    std::vector<PinWrapper<const index::IndexBase*>> pinned_indexes;
    pinned_indexes.emplace_back(raw_lookup_index.get());

    SegmentChunkReader reader(nullptr, segment.get(), RowCount());
    auto accessor = reader.GetChunkDataAccessor(
        milvus::DataType::INT64,
        fields.at("int64"),
        1,
        {pinned_indexes.data(), pinned_indexes.size()});

    auto expected_offset =
        segment->num_rows_until_chunk(fields.at("int64"), 1) + 7;
    auto value = accessor(7);
    ASSERT_TRUE(value.has_value());
    ASSERT_EQ(expected_offset, segcore::get_from_variant<int64_t>(value));
    ASSERT_EQ(expected_offset, raw_lookup_index->last_lookup_offset);
}

TEST_P(TestChunkSegmentStorageV2,
       TestChunkDataAccessorThrowsWhenPinnedIndexAndRawDataAreUnavailable) {
    LoadString1ScalarIndex(index::INVERTED_INDEX_TYPE);
    segment->DropFieldData(fields.at("string1"));
    ASSERT_FALSE(segment->HasRawData(fields.at("string1").get()));
    ASSERT_EQ(0, segment->num_chunk_data(fields.at("string1")));

    SegmentChunkReader reader(nullptr, segment.get(), RowCount());
    EXPECT_THROW(reader.GetChunkDataAccessor(
                     milvus::DataType::VARCHAR, fields.at("string1"), 0, {}),
                 SegcoreError);
}

TEST_P(TestChunkSegmentStorageV2,
       TestColumnExprOffsetInputFallsBackWhenScalarIndexHasNoRawData) {
    LoadInt64ScalarIndex(index::INVERTED_INDEX_TYPE);
    ASSERT_FALSE(segment->HasRawData(fields.at("int64").get()));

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
    ASSERT_FALSE(segment->HasRawData(fields.at("int64").get()));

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
    auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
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

void
TestChunkSegmentStorageV2::CheckAddedTextOnLegacyV2(bool enable_match) {
    auto old_schema = std::make_shared<Schema>(*schema_);
    old_schema->set_schema_version(1);
    auto new_schema = std::make_shared<Schema>(*old_schema);
    new_schema->set_schema_version(2);
    std::map<std::string, std::string> analyzer_params;
    const auto text_id =
        new_schema->AddDebugVarcharField(FieldName("added_text"),
                                         DataType::TEXT,
                                         65535,
                                         true,
                                         enable_match,
                                         enable_match,
                                         analyzer_params,
                                         std::nullopt);

    // The fixture wrote real V2 files before TEXT was added. Cover both
    // current grouped binlogs and legacy metadata without child_fields.
    for (bool include_child_fields : {false, true}) {
        SCOPED_TRACE(include_child_fields);
        proto::segcore::SegmentLoadInfo info;
        info.set_segmentid(73800 + (GetParam() ? 1 : 0));
        info.set_num_of_rows(RowCount());
        info.set_storageversion(2);
        info.set_is_sorted(true);
        for (const auto& [group_id, binlog] : load_info_.field_infos) {
            auto* group = info.add_binlog_paths();
            group->set_fieldid(group_id);
            if (include_child_fields) {
                if (group_id == 0) {
                    group->add_child_fields(fields.at("int64").get());
                    group->add_child_fields(fields.at("pk").get());
                    group->add_child_fields(TimestampFieldID.get());
                } else {
                    group->add_child_fields(group_id);
                }
            }
            auto* log = group->add_binlogs();
            log->set_log_path(binlog.insert_files.front());
            log->set_entries_num(RowCount());
            log->set_memory_size(RowCount() * 32);
        }

        // Exercise ADD FIELD on a loaded segment and loading the historical
        // segment directly with the new schema (release/reload).
        for (bool reopen : {false, true}) {
            SCOPED_TRACE(reopen);
            auto loaded = CreateSegmentByLoadInfo(
                info, reopen ? old_schema : new_schema, true);
            if (reopen) {
                loaded->Reopen(new_schema);
            }
            auto* sealed =
                dynamic_cast<ChunkedSegmentSealedImpl*>(loaded.get());
            ASSERT_NE(sealed, nullptr);
            const auto snapshot = sealed->TestGetPublishedStateSnapshot();
            ASSERT_FALSE(snapshot->load_info->HasManifestPath());
            ASSERT_EQ(snapshot->runtime->text_lob_paths.count(text_id), 0);
            if (enable_match) {
                auto index = sealed->GetTextIndex(nullptr, text_id);
                ASSERT_NE(index.get(), nullptr);
                const auto hits = index.get()->MatchQuery("missing", 1);
                EXPECT_EQ(hits.size(), RowCount());
                EXPECT_EQ(hits.count(), 0);
            }

            const auto check_nulls = [](const DataArray& data,
                                        int64_t expected_rows) {
                ASSERT_EQ(data.type(), proto::schema::DataType::Text);
                ASSERT_EQ(data.scalars().string_data().data_size(),
                          expected_rows);
                const auto& valid = GetFieldDataRowValidData(data);
                ASSERT_EQ(valid.size(), expected_rows);
                for (int64_t i = 0; i < expected_rows; ++i) {
                    EXPECT_FALSE(valid[i]) << "row " << i;
                    EXPECT_TRUE(data.scalars().string_data().data(i).empty());
                }
            };
            const std::vector<int64_t> offsets = {
                RowCount() - 1, 0, test_data_count, 0};
            auto values = loaded->bulk_subscript(
                nullptr, text_id, offsets.data(), offsets.size());
            check_nulls(*values, offsets.size());

            auto plan = std::make_unique<query::RetrievePlan>(new_schema);
            plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
            plan->plan_node_->plannodes_ =
                milvus::test::CreateRetrievePlanByExpr(
                    std::make_shared<expr::AlwaysTrueExpr>());
            plan->field_ids_ = {text_id, fields.at("int64")};
            for (bool use_take : {false, true}) {
                SCOPED_TRACE(use_take);
                sealed->SetUseTakeForOutputForTesting(use_take);
                auto result = loaded->Retrieve(nullptr,
                                               plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);
                ASSERT_EQ(result->offset_size(), RowCount());
                ASSERT_EQ(result->fields_data_size(), 2);
                check_nulls(result->fields_data(0), RowCount());
                const auto& original =
                    result->fields_data(1).scalars().long_data();
                ASSERT_EQ(original.data_size(), RowCount());
                for (int64_t i = 0; i < RowCount(); ++i) {
                    EXPECT_EQ(original.data(i), result->offset(i));
                }
            }

            // Inject a non-NULL column without a LOB path: skipping the
            // check for nullable TEXT altogether must still be rejected.
            auto runtime = sealed->TestCloneMutableRuntimeResourceState();
            runtime->fields[text_id] = runtime->fields.at(fields.at("string1"));
            sealed->TestPublishRuntimeResourceState(std::move(runtime));
            try {
                (void)loaded->bulk_subscript(
                    nullptr, text_id, offsets.data(), offsets.size());
                FAIL() << "expected missing TEXT LOB path to be rejected";
            } catch (const SegcoreError& err) {
                EXPECT_NE(std::string(err.what()).find("has no LOB path"),
                          std::string::npos);
            }
            if (enable_match) {
                runtime = sealed->TestCloneMutableRuntimeResourceState();
                runtime->text_indexes.erase(text_id);
                sealed->TestPublishRuntimeResourceState(std::move(runtime));
                try {
                    sealed->CreateTextIndex(text_id, nullptr);
                    FAIL() << "expected missing TEXT LOB path to be rejected";
                } catch (const SegcoreError& err) {
                    EXPECT_NE(std::string(err.what()).find("has no LOB path"),
                              std::string::npos);
                }
            }
        }
    }
}

TEST_P(TestChunkSegmentStorageV2, AddedTextOnLegacyV2RetrievesNull) {
    CheckAddedTextOnLegacyV2(false);
}

TEST_P(TestChunkSegmentStorageV2, AddedTextMatchOnLegacyV2RetrievesNull) {
    CheckAddedTextOnLegacyV2(true);
}

TEST_P(TestChunkSegmentStorageV2, LoadGroupedBinlogPreservesChildFieldIds) {
    auto segment_load_info = proto::segcore::SegmentLoadInfo();
    segment_load_info.set_segmentid(100);
    segment_load_info.set_num_of_rows(chunk_num * test_data_count);
    segment_load_info.set_storageversion(2);
    segment_load_info.set_is_sorted(true);

    auto* grouped_binlog = segment_load_info.add_binlog_paths();
    grouped_binlog->set_fieldid(0);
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
        CreateSegmentByLoadInfo(std::move(segment_load_info), true);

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
        runtime->fields.at(TimestampFieldID));
    auto vectors = std::make_shared<PrefetchWorkerRecordingColumn>(
        runtime->fields.at(vec));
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
        milvus::test::DriverPrefetchGuard prefetch_guard(driver_prefetch);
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
    auto all_chunks = [](const ChunkedColumnInterface& column) {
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
    original_schema->set_schema_version(1);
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
    new_schema->set_schema_version(2);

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
        storage::IterateFieldDataFromManifest(info.manifest_path(),
                                              props,
                                              meta,
                                              DataType::ARRAY,
                                              1,
                                              DataType::INT64,
                                              std::nullopt,
                                              [](FieldDataPtr) {});
        FAIL() << "indexed an unbound Struct child";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), FieldNotLoaded);
    }
    try {
        storage::IterateFieldDataFromManifest(info.manifest_path(),
                                              props,
                                              vec_meta,
                                              DataType::VECTOR_ARRAY,
                                              2,
                                              DataType::VECTOR_FLOAT,
                                              std::nullopt,
                                              [](FieldDataPtr) {});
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

    try {
        storage::IterateFieldDataFromManifest(info.manifest_path(),
                                              props,
                                              meta,
                                              DataType::ARRAY,
                                              1,
                                              DataType::INT64,
                                              std::nullopt,
                                              [](FieldDataPtr) {});
        FAIL() << "expected native-list ARRAY index guard";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), NotImplemented);
    }

    storage::FieldDataMeta orig_meta{1, 1, 3198, 201, *first};
    int64_t visited_orig = 0;
    storage::IterateFieldDataFromManifest(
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
        });
    EXPECT_EQ(visited_orig, 11);

    std::vector<float> visited_vec;
    storage::IterateFieldDataFromManifest(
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
        });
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
        empty_struct_var, vec_meta, "physical"));

    auto bad_fsl_vec = std::make_shared<arrow::FixedSizeListArray>(
        arrow::fixed_size_list(arrow::float32(), 3), 0, null_buf_floats);
    auto bad_struct_fsl =
        arrow::StructArray::Make({bad_fsl_vec}, std::vector<std::string>{"vec"})
            .ValueOrDie();
    EXPECT_THROW(
        storage::NormalizeExternalArrow(bad_struct_fsl, vec_meta, "physical"),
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

TEST(LazyManifest, MilvusTableMappedRefreshUsesManifestLocalBindings) {
    LazyColumnGroupGuard lazy_group_guard(true);
    auto fs = GetDefaultArrowFileSystem();
    auto root = UniqueManifestTestPath("mapped_refresh");
    StorageV2TempDirGuard cleanup(fs, root);
    auto source = std::make_shared<Schema>();
    source->AddField(
        FieldName("first"), FieldId(101), DataType::INT64, false, std::nullopt);
    source->AddField(FieldName("second"),
                     FieldId(103),
                     DataType::INT64,
                     false,
                     std::nullopt);
    arrow::Int64Builder first_builder, second_builder;
    ASSERT_TRUE(first_builder.AppendValues({11, 12}).ok());
    ASSERT_TRUE(second_builder.AppendValues({31, 32}).ok());
    auto batch =
        arrow::RecordBatch::Make(source->ConvertToLoonArrowSchema(),
                                 2,
                                 {first_builder.Finish().ValueOrDie(),
                                  second_builder.Finish().ValueOrDie()});
    auto source_path = root + "/source";
    auto version = milvus::test::WriteRecordBatchesToV3(
        source, source_path, {batch}, "101,103");
    auto properties =
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    auto make_manifest = [&](bool expanded) {
        auto manifest = GetLoonManifest(
            nlohmann::json({{"base_path", source_path}, {"ver", version}})
                .dump(),
            properties);
        milvus_storage::api::ColumnGroups groups;
        for (const auto& group : manifest->columnGroups()) {
            if (!expanded && group->columns.front() != "103") {
                continue;
            }
            EXPECT_EQ(group->columns.size(), 1);
            for (auto& file : group->files) {
                file.properties["milvus_table.field_id_mapping"] =
                    group->columns.front() == "103" ? R"({"101":"103"})"
                                                    : R"({"103":"101"})";
            }
            groups.push_back(group);
        }
        EXPECT_EQ(groups.size(), expanded ? 2 : 1);
        auto path = root + (expanded ? "/new" : "/old");
        auto transaction =
            milvus_storage::api::transaction::Transaction::Open(fs, path)
                .ValueOrDie();
        transaction->AppendFiles(groups);
        return nlohmann::json({{"base_path", path},
                               {"ver", transaction->Commit().ValueOrDie()}})
            .dump();
    };
    auto old_manifest = make_manifest(false),
         new_manifest = make_manifest(true);
    auto target = std::make_shared<Schema>(*source);
    target->set_external_source("s3://bucket/snapshot");
    target->set_external_spec(R"({"format":"milvus-table"})");
    target->AddField(FieldName("__virtual_pk__"),
                     FieldId(102),
                     DataType::INT64,
                     false,
                     std::nullopt);
    target->set_primary_field_id(FieldId(102));
    target->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    target->AddField(FieldName("Timestamp"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    for (bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        auto policies =
            cachinglayer::TieredStorageConfig::GetInstance().warmup_policies();
        policies.scalarFieldCacheWarmupPolicy =
            lazy ? CacheWarmupPolicy::CacheWarmupPolicy_Disable
                 : CacheWarmupPolicy::CacheWarmupPolicy_Sync;
        CacheWarmupPolicyGuard warmup_guard(policies);
        auto segment_id = lazy ? 9102 : 9101;
        auto segment = CreateSealedSegment(target, nullptr, segment_id);
        proto::segcore::SegmentLoadInfo info;
        info.set_segmentid(segment_id);
        info.set_collectionid(1);
        info.set_partitionid(1);
        info.set_num_of_rows(2);
        info.set_storageversion(STORAGE_V3);
        info.set_manifest_path(old_manifest);
        segment->SetLoadInfo(info);
        milvus::tracer::TraceContext trace;
        ASSERT_NO_THROW(segment->Load(trace, nullptr));
        auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
        ASSERT_NE(sealed, nullptr);
        EXPECT_TRUE(sealed->HasFieldInLoadedManifest(FieldId(101)));
        // Physical column 103 belongs to target 101; target 103 is still unbound.
        EXPECT_FALSE(sealed->HasFieldInLoadedManifest(FieldId(103)));
        int64_t offsets[] = {0, 1};
        auto old_values =
            segment->bulk_subscript(nullptr, FieldId(101), offsets, 2);
        ASSERT_EQ(old_values->scalars().long_data().data_size(), 2);
        EXPECT_EQ(old_values->scalars().long_data().data(0), 31);
        info.set_manifest_path(new_manifest);
        milvus::OpContext ctx;
        ASSERT_NO_THROW(sealed->Reopen(&ctx, info));
        EXPECT_TRUE(sealed->HasFieldInLoadedManifest(FieldId(103)));
        auto values =
            segment->bulk_subscript(nullptr, FieldId(103), offsets, 2);
        ASSERT_EQ(values->scalars().long_data().data_size(), 2);
        EXPECT_EQ(values->scalars().long_data().data(0), 11);
        EXPECT_EQ(values->scalars().long_data().data(1), 12);
        auto retained =
            segment->bulk_subscript(nullptr, FieldId(101), offsets, 2);
        EXPECT_EQ(retained->scalars().long_data().data(0), 31);
        EXPECT_EQ(retained->scalars().long_data().data(1), 32);
    }
}

namespace {
void
CheckEncryptedTextLobReadsAndIndexBuild(const std::string& format,
                                        int64_t segment_id) {
    struct FixedDecryptor : milvus::test::PlannerIdentityDecryptor {
        explicit FixedDecryptor(std::string key) : key_(std::move(key)) {
        }
        std::string
        GetKey() const override {
            return key_;
        }
        std::string key_;
    };

    struct ToggleCipherPlugin : milvus::test::PlannerCipherPlugin {
        ToggleCipherPlugin(int64_t ez_id,
                           int64_t collection_id,
                           std::string edek,
                           std::string dek)
            : ez_id_(ez_id),
              collection_id_(collection_id),
              edek_(std::move(edek)),
              dek_(std::move(dek)) {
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
        int64_t ez_id_;
        int64_t collection_id_;
        std::string edek_;
        std::string dek_;
        std::atomic<bool> fail_transient{false};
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
    const auto seg_path = partition_path + "/" + std::to_string(segment_id);
    const auto lob_path =
        partition_path + "/lobs/" + std::to_string(text_id.get());
    const auto fs = GetDefaultArrowFileSystem();
    StorageV2TempDirGuard dir_guard(fs, partition_path);
    ASSERT_TRUE(fs->CreateDir(partition_path).ok());

    auto enc_props =
        *storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    enc_props[PROPERTY_WRITER_POLICY] =
        std::string(LOON_COLUMN_GROUP_POLICY_SINGLE);
    enc_props[PROPERTY_WRITER_FORMAT] = format;
    enc_props[PROPERTY_WRITER_ENC_ENABLE] = true;
    enc_props[PROPERTY_WRITER_ENC_KEY] = arrow::util::base64_encode(kDek);
    enc_props[PROPERTY_WRITER_ENC_META] =
        storage::EncodeKeyMetadata(kEzId, kCollectionId, kEdek);
    enc_props[PROPERTY_WRITER_ENC_ALGORITHM] = std::string("AES_GCM_V1");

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
        arrow::field(
            std::to_string(pk_id.get()),
            arrow::int64(),
            false,
            arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                      {std::to_string(pk_id.get())})),
        arrow::field(
            std::to_string(text_id.get()),
            arrow::utf8(),
            false,
            arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                      {std::to_string(text_id.get())})),
    });
    auto batch = arrow::RecordBatch::Make(
        arrow_schema,
        static_cast<int64_t>(expected_texts.size()),
        {pk_builder.Finish().ValueOrDie(), text_builder.Finish().ValueOrDie()});

    milvus_storage::segment::SegmentWriterConfig writer_cfg;
    writer_cfg.segment_path = seg_path;
    writer_cfg.properties = std::move(enc_props);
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
    ASSERT_EQ(write_out.column_groups->size(), 1u);
    EXPECT_EQ(write_out.column_groups->front()->format, format);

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
        kCollectionId, 1, segment_id, text_id.get(), *text_field};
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

    // 2. Sealed segment bulk_subscript and CreateTextIndex.
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(segment_id);
    info.set_collectionid(kCollectionId);
    info.set_num_of_rows(static_cast<int64_t>(expected_texts.size()));
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(manifest_path);

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), info.segmentid());
    segment.SetLoadInfo(info);
    milvus::tracer::TraceContext trace;
    ASSERT_NO_THROW(segment.Load(trace, nullptr));

    int64_t offsets[] = {0, 1, 2};
    auto sync_res = segment.bulk_subscript(nullptr, text_id, offsets, 3);
    ASSERT_EQ(sync_res->scalars().string_data().data_size(), 3);
    for (size_t i = 0; i < expected_texts.size(); ++i) {
        EXPECT_EQ(sync_res->scalars().string_data().data(i), expected_texts[i]);
    }

    // The text index built during Load must have decoded the encrypted LOB.
    auto text_index = segment.GetTextIndex(nullptr, text_id);
    ASSERT_NE(text_index.get(), nullptr);
    auto hits = text_index.get()->MatchQuery(unique_token, 1);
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

}  // namespace

TEST(LazyManifest, EncryptedTextLobReadsAndIndexBuild) {
    CheckEncryptedTextLobReadsAndIndexBuild(LOON_FORMAT_PARQUET, 3202);
}

TEST(LazyManifest, EncryptedVortexReadsAndIndexBuild) {
    CheckEncryptedTextLobReadsAndIndexBuild(LOON_FORMAT_VORTEX, 3201);
}
