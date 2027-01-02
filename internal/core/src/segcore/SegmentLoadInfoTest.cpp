// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <stdint.h>
#include <algorithm>
#include <initializer_list>
#include <iostream>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "NamedType/underlying_functionalities.hpp"
#include "common/Common.h"
#include "cachinglayer/TieredStorageConfig.h"
#include "storage/MmapManager.h"
#include "common/Consts.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/version.h"
#include "pb/common.pb.h"
#include "pb/index_cgo_msg.pb.h"
#include "pb/index_coord.pb.h"
#include "pb/segcore.pb.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/Types.h"
#include "storage/loon_ffi/util.h"

using namespace milvus;
using namespace milvus::segcore;

TEST(LoonManifestPathTest, IsSameLoonManifestPathComparesRevision) {
    const std::string manifest = R"({"ver":3,"base_path":"files/b"})";
    EXPECT_TRUE(IsSameLoonManifestPath(manifest, manifest));
    EXPECT_TRUE(IsSameLoonManifestPath(
        manifest, R"({"base_path":"files/b","size":1024,"ver":3})"));
    EXPECT_FALSE(
        IsSameLoonManifestPath(manifest, R"({"ver":4,"base_path":"files/b"})"));
    EXPECT_FALSE(
        IsSameLoonManifestPath(manifest, R"({"ver":3,"base_path":"files/c"})"));
    EXPECT_FALSE(IsSameLoonManifestPath(
        manifest, R"({"ver":"3","base_path":"files/b"})"));
    // Values that are not manifest path JSON compare as plain strings.
    EXPECT_TRUE(IsSameLoonManifestPath("/path/a", "/path/a"));
    EXPECT_FALSE(IsSameLoonManifestPath("/path/a", "/path/b"));
}

TEST(LoonManifestPathTest, ParseLoonManifestPathRequiresBasePathAndVersion) {
    auto revision = ParseLoonManifestPath(R"({"base_path":"files/b","ver":3})");
    ASSERT_TRUE(revision.has_value());
    EXPECT_EQ(revision->base_path, "files/b");
    EXPECT_EQ(revision->version, 3);
    EXPECT_EQ(revision->size, -1);
    EXPECT_FALSE(
        ParseLoonManifestPath(R"({"base_path":"files/b"})").has_value());
    EXPECT_FALSE(ParseLoonManifestPath(R"({"ver":3})").has_value());
    EXPECT_FALSE(ParseLoonManifestPath("/path/a").has_value());
}

TEST(LoonManifestPathTest, ParseLoonManifestPathReadsOptionalSize) {
    auto sized =
        ParseLoonManifestPath(R"({"ver":3,"base_path":"files/b","size":1024})");
    ASSERT_TRUE(sized.has_value());
    EXPECT_EQ(sized->size, 1024);
    // A size that is not an integer is treated as unknown.
    auto malformed = ParseLoonManifestPath(
        R"({"ver":3,"base_path":"files/b","size":"1024"})");
    ASSERT_TRUE(malformed.has_value());
    EXPECT_EQ(malformed->size, -1);
}

namespace {
SealedFieldLayoutPtr
LoadFieldsFor(const SchemaPtr& schema) {
    return std::make_shared<const SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
}
// These tests plan real interim builds, so provide collection index definitions
// independently of the per-segment persisted index artifacts.
SealedFieldLayoutPtr
WithInterimIndexDefinitions(const SealedFieldLayoutPtr& fields) {
    std::map<FieldId, FieldIndexMeta> definitions;
    for (const auto id : fields->get_field_ids()) {
        if (IsVectorDataType((*fields)[id].get_data_type())) {
            definitions.emplace(
                id,
                FieldIndexMeta(
                    id, {{"index_type", "HNSW"}, {"metric_type", "L2"}}, {}));
        }
    }
    return fields->WithIndexMeta(
        std::make_shared<CollectionIndexMeta>(1024, std::move(definitions)));
}

std::shared_ptr<const PublishedSegmentState>
ExistingSnapshot(const SealedFieldLayoutPtr& fields,
                 std::initializer_list<FieldId> raw_fields = {},
                 std::initializer_list<FieldId> interim_fields = {}) {
    auto snapshot = std::make_shared<PublishedSegmentState>();
    snapshot->fields = fields;
    auto runtime = std::make_shared<RuntimeResourceState>();
    for (const auto field : raw_fields) {
        const auto pos = field.get() - START_USER_FIELDID;
        if (snapshot->field_data_ready_bitset.size() <= pos) {
            snapshot->field_data_ready_bitset.resize(pos + 1);
        }
        snapshot->field_data_ready_bitset[pos] = true;
    }
    for (const auto field : interim_fields) {
        runtime->vec_binlog_config.emplace(field, nullptr);
    }
    snapshot->runtime = std::move(runtime);
    return snapshot;
}
}  // namespace

TEST(SealedFieldLayoutTest, SharedOwnerOutlivesCreatingBinding) {
    auto schema = std::make_shared<Schema>();
    const auto id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(id);
    const auto* field = &(*schema)[id];
    std::weak_ptr<const Schema> owner = schema;
    auto a = LoadFieldsFor(schema);
    auto b = a;
    schema.reset();
    a.reset();
    ASSERT_FALSE(owner.expired());
    EXPECT_EQ(&(*b)[id], field);  // FieldMeta is referenced, not deep-copied.
    b.reset();
    EXPECT_TRUE(owner.expired());
}

class SegmentLoadInfoTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        // Setup schema with test fields (sequential field IDs starting from 100)
        schema_ = std::make_shared<Schema>();
        // Field IDs: 100=pk, 101=vec, 102=json, 103=varchar, 104-110=additional fields
        schema_->AddDebugField("pk", DataType::INT64);
        schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        schema_->AddDebugField("json_field", DataType::JSON);
        schema_->AddDebugField("bm25_field", DataType::JSON);
        schema_->AddDebugField("group_field", DataType::INT64);
        schema_->AddDebugField("child_field1", DataType::FLOAT);
        schema_->AddDebugField("child_field2", DataType::FLOAT);
        schema_->AddDebugField("child_field3", DataType::FLOAT);
        schema_->AddDebugField("extra_field1", DataType::INT64);
        schema_->AddDebugField("extra_field2", DataType::FLOAT);
        schema_->AddDebugField("extra_field3", DataType::FLOAT);
        schema_->set_primary_field_id(FieldId(100));

        // Setup a basic SegmentLoadInfo proto
        proto_.set_segmentid(12345);
        proto_.set_partitionid(100);
        proto_.set_collectionid(200);
        proto_.set_dbid(1);
        proto_.set_num_of_rows(10000);
        proto_.set_flush_time(1234567890);
        proto_.set_readableversion(5);
        proto_.set_storageversion(1);
        proto_.set_is_sorted(true);
        proto_.set_insert_channel("test_channel");
        proto_.set_manifest_path("/path/to/manifest");
        proto_.set_priority(proto::common::LoadPriority::LOW);

        // Add compaction from
        proto_.add_compactionfrom(111);
        proto_.add_compactionfrom(222);

        // Add index info (field 101=vec, field 102=json_field)
        auto* index_info = proto_.add_index_infos();
        index_info->set_fieldid(101);
        index_info->set_indexid(1001);
        index_info->set_buildid(2001);
        index_info->set_index_version(1);
        index_info->add_index_file_paths("/path/to/index1");
        index_info->add_index_file_paths("/path/to/index2");
        // Add required index_type parameter for vector field
        auto* index_param1 = index_info->add_index_params();
        index_param1->set_key("index_type");
        index_param1->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

        auto* index_info2 = proto_.add_index_infos();
        index_info2->set_fieldid(102);
        index_info2->set_indexid(1002);
        index_info2->add_index_file_paths("/path/to/index3");
        // Add required index_type parameter for scalar field
        auto* index_param2 = index_info2->add_index_params();
        index_param2->set_key("index_type");
        index_param2->set_value(milvus::index::INVERTED_INDEX_TYPE);

        // Add binlog paths (field 101)
        auto* binlog = proto_.add_binlog_paths();
        binlog->set_fieldid(101);
        auto* log1 = binlog->add_binlogs();
        log1->set_log_path("/path/to/binlog1");
        log1->set_entries_num(500);
        auto* log2 = binlog->add_binlogs();
        log2->set_log_path("/path/to/binlog2");
        log2->set_entries_num(500);

        // Add column group binlog (field 104 with child fields 105, 106)
        auto* group_binlog = proto_.add_binlog_paths();
        group_binlog->set_fieldid(104);
        group_binlog->add_child_fields(105);
        group_binlog->add_child_fields(106);
        auto* group_log = group_binlog->add_binlogs();
        group_log->set_log_path("/path/to/group_binlog");
        group_log->set_entries_num(1000);

        // Add statslogs
        auto* statslog = proto_.add_statslogs();
        statslog->set_fieldid(101);
        auto* stat_log = statslog->add_binlogs();
        stat_log->set_log_path("/path/to/statslog");

        // Add deltalogs
        auto* deltalog = proto_.add_deltalogs();
        deltalog->set_fieldid(0);
        auto* delta_log = deltalog->add_binlogs();
        delta_log->set_log_path("/path/to/deltalog");

        // Add text stats
        auto& text_stats = (*proto_.mutable_textstatslogs())[101];
        text_stats.set_fieldid(101);
        text_stats.set_version(1);
        text_stats.add_files("/path/to/text_stats");

        // Add json key stats
        auto& json_stats = (*proto_.mutable_jsonkeystatslogs())[102];
        json_stats.set_fieldid(102);
        json_stats.set_version(1);

        // Add bm25 logs
        auto* bm25log = proto_.add_bm25logs();
        bm25log->set_fieldid(103);
        auto* bm25_binlog = bm25log->add_binlogs();
        bm25_binlog->set_log_path("/path/to/bm25log");
    }

    SchemaPtr schema_;
    proto::segcore::SegmentLoadInfo proto_;
};

TEST_F(SegmentLoadInfoTest, EmptyProtoConstructor) {
    proto::segcore::SegmentLoadInfo empty_proto;
    SegmentLoadInfo info(empty_proto, schema_);
    EXPECT_TRUE(info.IsEmpty());
    EXPECT_EQ(info.GetSegmentID(), 0);
    EXPECT_EQ(info.GetNumOfRows(), 0);
}

TEST_F(SegmentLoadInfoTest, ConstructFromProto) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_FALSE(info.IsEmpty());
    EXPECT_EQ(info.GetSegmentID(), 12345);
    EXPECT_EQ(info.GetPartitionID(), 100);
    EXPECT_EQ(info.GetCollectionID(), 200);
    EXPECT_EQ(info.GetDbID(), 1);
    EXPECT_EQ(info.GetNumOfRows(), 10000);
    EXPECT_EQ(info.GetFlushTime(), 1234567890);
    EXPECT_EQ(info.GetReadableVersion(), 5);
    EXPECT_EQ(info.GetStorageVersion(), 1);
    EXPECT_TRUE(info.IsSorted());
    EXPECT_EQ(info.GetInsertChannel(), "test_channel");
    EXPECT_EQ(info.GetManifestPath(), "/path/to/manifest");
    EXPECT_TRUE(info.HasManifestPath());
    EXPECT_EQ(info.GetPriority(), proto::common::LoadPriority::LOW);
}

TEST_F(SegmentLoadInfoTest, MoveConstructor) {
    SegmentLoadInfo info1(proto_, schema_);
    SegmentLoadInfo info2(std::move(info1));

    EXPECT_EQ(info2.GetSegmentID(), 12345);
    EXPECT_EQ(info2.GetNumOfRows(), 10000);
}

TEST_F(SegmentLoadInfoTest, IndexMmapAcceptsGoBooleanAliases) {
    for (const auto field_id : {100, 101}) {
        auto* index = proto_.add_index_infos();
        index->set_fieldid(field_id);
        auto* type = index->add_index_params();
        type->set_key("index_type");
        type->set_value(field_id == 100 ? "STL_SORT" : "IVF_SQ8");
        auto* setting = index->add_index_params();
        setting->set_key("mmap.enabled");
        for (const auto value : {"1",
                                 "t",
                                 "T",
                                 "true",
                                 "TRUE",
                                 "True",
                                 "0",
                                 "f",
                                 "F",
                                 "false",
                                 "FALSE",
                                 "False"}) {
            SCOPED_TRACE(value);
            setting->set_value(value);
            SegmentLoadInfo info(proto_, schema_);
            const auto load = info.ConvertFieldIndexInfoToLoadIndexInfo(
                index, proto_.segmentid(), LoadFieldsFor(schema_));
            EXPECT_EQ(load.enable_mmap,
                      value[0] == '1' || value[0] == 't' || value[0] == 'T');
        }
    }
}

TEST_F(SegmentLoadInfoTest, CopyAssignment) {
    SegmentLoadInfo info1(proto_, schema_);
    proto::segcore::SegmentLoadInfo empty_proto;
    SegmentLoadInfo info2(empty_proto, schema_);
    info2 = info1;

    EXPECT_EQ(info2.GetSegmentID(), 12345);
    EXPECT_EQ(info2.GetNumOfRows(), 10000);
}

TEST_F(SegmentLoadInfoTest, SetMethod) {
    proto::segcore::SegmentLoadInfo empty_proto;
    SegmentLoadInfo info(empty_proto, schema_);
    info.Set(proto_, schema_);

    EXPECT_EQ(info.GetSegmentID(), 12345);
    EXPECT_EQ(info.GetNumOfRows(), 10000);
}

TEST_F(SegmentLoadInfoTest, CompactionInfo) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_TRUE(info.IsCompacted());
    EXPECT_EQ(info.GetCompactionFromCount(), 2);
    EXPECT_EQ(info.GetCompactionFrom()[0], 111);
    EXPECT_EQ(info.GetCompactionFrom()[1], 222);
}

TEST_F(SegmentLoadInfoTest, IndexInfo) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_EQ(info.GetIndexInfoCount(), 2);
    EXPECT_TRUE(info.HasIndexInfo(FieldId(101)));
    EXPECT_TRUE(info.HasIndexInfo(FieldId(102)));
    EXPECT_FALSE(info.HasIndexInfo(FieldId(999)));

    auto index_infos = info.GetFieldIndexInfos(FieldId(101));
    EXPECT_EQ(index_infos.size(), 1);
    EXPECT_EQ(index_infos[0].index_id, 1001);

    auto indexed_fields = info.GetIndexedFieldIds();
    EXPECT_EQ(indexed_fields.size(), 2);
    EXPECT_TRUE(indexed_fields.count(FieldId(101)) > 0);
    EXPECT_TRUE(indexed_fields.count(FieldId(102)) > 0);

    // Test non-existent field
    auto empty_infos = info.GetFieldIndexInfos(FieldId(999));
    EXPECT_TRUE(empty_infos.empty());
}

TEST_F(SegmentLoadInfoTest, LoadIndexInfoCopyPreservesIndexStorePathVersion) {
    LoadIndexInfo original;
    original.index_store_path_version = proto::index::IndexStorePathVersion::
        INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED;

    LoadIndexInfo copied(original);
    EXPECT_EQ(copied.index_store_path_version,
              proto::index::IndexStorePathVersion::
                  INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED);

    LoadIndexInfo assigned;
    assigned = original;
    EXPECT_EQ(assigned.index_store_path_version,
              proto::index::IndexStorePathVersion::
                  INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED);
}

TEST_F(SegmentLoadInfoTest,
       ConvertFieldIndexInfoToLoadIndexInfoPreservesIndexStorePathVersion) {
    auto* index_info = proto_.add_index_infos();
    index_info->set_fieldid(101);
    index_info->set_indexid(201);
    index_info->set_buildid(301);
    index_info->set_index_version(1);
    index_info->set_current_index_version(1);
    index_info->set_index_size(1024);
    index_info->set_num_rows(1000);
    index_info->add_index_file_paths("index_v1/1/2/3/301/1/index_data");
    auto* index_param = index_info->add_index_params();
    index_param->set_key("index_type");
    index_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);
    index_info->set_index_store_path_version(
        proto::index::IndexStorePathVersion::
            INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED);

    SegmentLoadInfo info(proto_, schema_);
    auto load_index_info = info.ConvertFieldIndexInfoToLoadIndexInfo(
        index_info, proto_.segmentid(), LoadFieldsFor(schema_));

    EXPECT_EQ(load_index_info.index_store_path_version,
              proto::index::IndexStorePathVersion::
                  INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED);
}

TEST_F(SegmentLoadInfoTest, IndexEncryptionSurvivesConversionAndCopies) {
    SegmentLoadInfo info(proto_, schema_);
    auto metadata = proto_.index_infos(0);
    for (const auto state : {proto::index::INDEX_ENCRYPTION_UNKNOWN,
                             proto::index::INDEX_ENCRYPTION_PLAIN,
                             proto::index::INDEX_ENCRYPTION_ENCRYPTED}) {
        metadata.set_encryption_state(state);
        const auto converted = info.ConvertFieldIndexInfoToLoadIndexInfo(
            &metadata, proto_.segmentid(), LoadFieldsFor(schema_));
        const std::optional<bool> expected =
            state == proto::index::INDEX_ENCRYPTION_UNKNOWN
                ? std::nullopt
                : std::optional<bool>(state ==
                                      proto::index::INDEX_ENCRYPTION_ENCRYPTED);
        EXPECT_EQ(converted.encrypted, expected);
        LoadIndexInfo copied(converted);
        EXPECT_EQ(copied.encrypted, expected);
        LoadIndexInfo assigned{};
        assigned.encrypted = true;
        assigned = converted;
        EXPECT_EQ(assigned.encrypted, expected);
    }
}

TEST_F(SegmentLoadInfoTest, BuildCacheDefersFileAwareResourceEstimate) {
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    auto* hybrid_index = proto.add_index_infos();
    hybrid_index->set_fieldid(108);
    hybrid_index->set_indexid(5001);
    hybrid_index->add_index_file_paths("/path/to/hybrid_index");
    auto* hybrid_param = hybrid_index->add_index_params();
    hybrid_param->set_key(milvus::index::INDEX_TYPE);
    hybrid_param->set_value(milvus::index::HYBRID_INDEX_TYPE);

    auto* inverted_index = proto.add_index_infos();
    inverted_index->set_fieldid(109);
    inverted_index->set_indexid(5002);
    inverted_index->set_current_scalar_index_version(3);
    inverted_index->add_index_file_paths("/path/to/inverted_index");
    auto* inverted_param = inverted_index->add_index_params();
    inverted_param->set_key(milvus::index::INDEX_TYPE);
    inverted_param->set_value(milvus::index::INVERTED_INDEX_TYPE);

    auto* legacy_inverted_index = proto.add_index_infos();
    legacy_inverted_index->set_fieldid(110);
    legacy_inverted_index->set_indexid(5003);
    legacy_inverted_index->add_index_file_paths(
        "/path/to/legacy_inverted_index");
    auto* legacy_inverted_param = legacy_inverted_index->add_index_params();
    legacy_inverted_param->set_key(milvus::index::INDEX_TYPE);
    legacy_inverted_param->set_value(milvus::index::INVERTED_INDEX_TYPE);

    SegmentLoadInfo segment_info(proto, schema_);

    auto hybrid_infos = segment_info.GetFieldIndexInfos(FieldId(108));
    ASSERT_EQ(hybrid_infos.size(), 1);
    EXPECT_FALSE(hybrid_infos[0].load_resource_request.has_value());

    auto inverted_infos = segment_info.GetFieldIndexInfos(FieldId(109));
    ASSERT_EQ(inverted_infos.size(), 1);
    EXPECT_FALSE(inverted_infos[0].load_resource_request.has_value());

    auto legacy_inverted_infos = segment_info.GetFieldIndexInfos(FieldId(110));
    ASSERT_EQ(legacy_inverted_infos.size(), 1);
    EXPECT_FALSE(legacy_inverted_infos[0].load_resource_request.has_value());
}

TEST_F(SegmentLoadInfoTest, CompactRuntimeInfoForManifest) {
    auto proto = proto_;
    for (int i = 0; i < 16; ++i) {
        proto.add_index_infos()->CopyFrom(proto.index_infos(0));
        proto.add_binlog_paths()->CopyFrom(proto.binlog_paths(0));
        proto.add_statslogs()->CopyFrom(proto.statslogs(0));
        proto.add_deltalogs()->CopyFrom(proto.deltalogs(0));
        proto.add_bm25logs()->CopyFrom(proto.bm25logs(0));
    }
    SegmentLoadInfo info(proto, schema_);
    auto index_capacity = info.GetProto().index_infos().Capacity();
    auto binlog_capacity = info.GetProto().binlog_paths().Capacity();
    auto stats_capacity = info.GetProto().statslogs().Capacity();
    auto delta_capacity = info.GetProto().deltalogs().Capacity();
    auto bm25_capacity = info.GetProto().bm25logs().Capacity();

    info.CompactRuntimeInfoForManifest();

    EXPECT_EQ(info.GetIndexInfoCount(), 0);
    EXPECT_FALSE(info.HasIndexInfo(FieldId(101)));
    EXPECT_FALSE(info.HasIndexInfo(FieldId(102)));
    auto index_infos = info.GetFieldIndexInfos(FieldId(101));
    EXPECT_TRUE(index_infos.empty());
    EXPECT_EQ(info.GetBinlogPathCount(), 0);
    EXPECT_FALSE(info.HasBinlogPath(FieldId(101)));
    EXPECT_EQ(info.GetStatslogCount(), 0);
    EXPECT_EQ(info.GetDeltalogCount(), 0);
    EXPECT_EQ(info.GetBm25logCount(), 0);
    EXPECT_LT(info.GetProto().index_infos().Capacity(), index_capacity);
    EXPECT_LT(info.GetProto().binlog_paths().Capacity(), binlog_capacity);
    EXPECT_LT(info.GetProto().statslogs().Capacity(), stats_capacity);
    EXPECT_LT(info.GetProto().deltalogs().Capacity(), delta_capacity);
    EXPECT_LT(info.GetProto().bm25logs().Capacity(), bm25_capacity);
    EXPECT_LE(info.GetProto().index_infos().Capacity(), 1);
    EXPECT_LE(info.GetProto().binlog_paths().Capacity(), 1);
    EXPECT_LE(info.GetProto().statslogs().Capacity(), 1);
    EXPECT_LE(info.GetProto().deltalogs().Capacity(), 1);
    EXPECT_LE(info.GetProto().bm25logs().Capacity(), 1);
    EXPECT_TRUE(info.HasTextStatsLog(101));
    EXPECT_TRUE(info.HasJsonKeyStatsLog(102));
    EXPECT_EQ(info.GetManifestPath(), "/path/to/manifest");
}

TEST_F(SegmentLoadInfoTest,
       CompactRuntimeInfoForManifestKeepsIndexDiffIdentity) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    current_proto.set_manifest_path("/path/to/current_manifest");
    auto* cur_index = current_proto.add_index_infos();
    cur_index->set_fieldid(101);
    cur_index->set_indexid(1001);
    cur_index->add_index_file_paths("/path/to/old_index");
    auto* cur_param = cur_index->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    new_proto.set_manifest_path("/path/to/current_manifest");
    auto* new_index = new_proto.add_index_infos();
    new_index->set_fieldid(101);
    new_index->set_indexid(2001);
    new_index->add_index_file_paths("/path/to/new_index");
    auto* new_param = new_index->add_index_params();
    new_param->set_key("index_type");
    new_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    current_info.SetColumnGroupsForTesting(
        std::make_shared<milvus_storage::api::ColumnGroups>());
    new_info.SetColumnGroupsForTesting(
        std::make_shared<milvus_storage::api::ColumnGroups>());

    current_info.CompactRuntimeInfoForManifest();
    EXPECT_EQ(current_info.GetIndexInfoCount(), 0);
    EXPECT_FALSE(current_info.HasIndexInfo(FieldId(101)));
    EXPECT_TRUE(current_info.GetFieldIndexInfos(FieldId(101)).empty());

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    EXPECT_EQ(diff.indexes_to_replace.size(), 1);
    ASSERT_TRUE(diff.indexes_to_replace.count(FieldId(101)) > 0);
    ASSERT_EQ(diff.indexes_to_replace[FieldId(101)].size(), 1);
    EXPECT_EQ(diff.indexes_to_replace[FieldId(101)][0].index_id, 2001);
    EXPECT_TRUE(diff.indexes_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest,
       CompactRuntimeInfoForManifestSchemaCopyKeepsIndexIdentity) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    current_proto.set_manifest_path("/path/to/current_manifest");
    auto* cur_index = current_proto.add_index_infos();
    cur_index->set_fieldid(101);
    cur_index->set_indexid(1001);
    cur_index->add_index_file_paths("/path/to/index");
    auto* cur_param = cur_index->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    SegmentLoadInfo current_info(current_proto, schema_);
    current_info.SetColumnGroupsForTesting(
        std::make_shared<milvus_storage::api::ColumnGroups>());
    current_info.CompactRuntimeInfoForManifest();

    auto new_schema = std::make_shared<Schema>();
    new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    new_schema->AddDebugField("new_field", DataType::INT64);
    new_schema->set_primary_field_id(FieldId(100));
    new_schema->set_schema_version(schema_->get_schema_version() + 1);

    SegmentLoadInfo new_info(current_info);
    new_info.ReplaceSchemaForReopen(new_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(new_schema));

    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_replace.empty());
    EXPECT_TRUE(diff.indexes_to_drop.empty());
    EXPECT_NE(std::find(diff.fields_to_fill_default.begin(),
                        diff.fields_to_fill_default.end(),
                        FieldId(102)),
              diff.fields_to_fill_default.end());
}

// A manifest path names a revision by base_path and ver. Another producer's
// spelling of the same revision (sorted keys, optional fields) must not be
// treated as a manifest change.
TEST_F(SegmentLoadInfoTest, ComputeDiffComparesManifestRevision) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    current_proto.set_manifest_path(
        R"({"ver":3,"base_path":"files/insert_log/1/2/100"})");
    auto same_proto = current_proto;
    same_proto.set_manifest_path(
        R"({"base_path":"files/insert_log/1/2/100","size":1024,"ver":3})");
    auto next_proto = current_proto;
    next_proto.set_manifest_path(
        R"({"ver":4,"base_path":"files/insert_log/1/2/100"})");

    auto column_groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    SegmentLoadInfo current_info(current_proto, schema_);
    current_info.SetColumnGroupsForTesting(column_groups);
    SegmentLoadInfo same_info(same_proto, schema_);
    same_info.SetColumnGroupsForTesting(column_groups);
    SegmentLoadInfo next_info(next_proto, schema_);
    next_info.SetColumnGroupsForTesting(column_groups);

    EXPECT_FALSE(current_info.ComputeDiff(same_info, LoadFieldsFor(schema_))
                     .manifest_updated);
    auto diff = current_info.ComputeDiff(next_info, LoadFieldsFor(schema_));
    EXPECT_TRUE(diff.manifest_updated);
    EXPECT_EQ(diff.new_manifest_path, next_proto.manifest_path());
}

TEST_F(SegmentLoadInfoTest, InheritCachedColumnGroupsBySameManifestRevision) {
    proto::segcore::SegmentLoadInfo source_proto;
    source_proto.set_manifest_path(
        R"({"ver":3,"base_path":"files/insert_log/1/2/100"})");
    SegmentLoadInfo source(source_proto, schema_);
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    group->columns = {"101"};
    source.SetColumnGroupsForTesting(
        std::make_shared<milvus_storage::api::ColumnGroups>(
            milvus_storage::api::ColumnGroups{group}));

    auto same_proto = source_proto;
    same_proto.set_manifest_path(
        R"({"base_path":"files/insert_log/1/2/100","ver":3})");
    SegmentLoadInfo same(same_proto, schema_);
    same.InheritCachedColumnGroupsFrom(source);
    EXPECT_TRUE(same.HasManifestColumn("101"));

    auto next_proto = source_proto;
    next_proto.set_manifest_path(
        R"({"ver":4,"base_path":"files/insert_log/1/2/100"})");
    SegmentLoadInfo next(next_proto, schema_);
    next.InheritCachedColumnGroupsFrom(source);
    EXPECT_FALSE(next.HasManifestColumn("101"));
}

TEST_F(SegmentLoadInfoTest,
       ReplaceSchemaForReopenPrunesDroppedFieldRuntimeState) {
    SegmentLoadInfo current_info(proto_, schema_);
    current_info.SetColumnGroupsForTesting(
        std::make_shared<milvus_storage::api::ColumnGroups>());
    current_info.SetFieldFilledWithDefault(FieldId(101));
    current_info.SetFieldFilledWithDefault(FieldId(102));
    current_info.SetTextIndexCreated(FieldId(101));
    current_info.SetTextIndexCreated(FieldId(102));
    current_info.CompactRuntimeInfoForManifest();

    auto new_schema = std::make_shared<Schema>();
    new_schema->AddField(
        FieldName("pk"), FieldId(100), DataType::INT64, false, std::nullopt);
    new_schema->AddField(FieldName("json_field"),
                         FieldId(102),
                         DataType::JSON,
                         false,
                         std::nullopt);
    new_schema->set_primary_field_id(FieldId(100));
    new_schema->set_schema_version(schema_->get_schema_version() + 1);

    SegmentLoadInfo new_info(current_info);
    new_info.ReplaceSchemaForReopen(new_schema);

    EXPECT_FALSE(new_info.HasIndexInfo(FieldId(101)));
    EXPECT_FALSE(new_info.HasIndexInfo(FieldId(102)));
    EXPECT_FALSE(new_info.IsFieldFilledWithDefault(FieldId(101)));
    EXPECT_TRUE(new_info.IsFieldFilledWithDefault(FieldId(102)));
    EXPECT_FALSE(new_info.HasTextIndexCreated(FieldId(101)));
    EXPECT_TRUE(new_info.HasTextIndexCreated(FieldId(102)));

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(new_schema));
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_replace.empty());
    // Vector field 101 is gone from the new schema, so its index is retired via
    // indexes_to_drop. Scalar field 102 stays in the schema and keeps its index.
    ASSERT_EQ(diff.indexes_to_drop.size(), 1u);
    EXPECT_EQ(diff.indexes_to_drop.at(FieldId(101)),
              std::unordered_set<int64_t>({1001}));

    SegmentLoadInfo next_info(new_info);
    next_info.ReplaceSchemaForReopen(new_schema);
    auto second_diff =
        new_info.ComputeDiff(next_info, LoadFieldsFor(new_schema));
    EXPECT_TRUE(second_diff.indexes_to_load.empty());
    EXPECT_TRUE(second_diff.indexes_to_replace.empty());
    EXPECT_TRUE(second_diff.indexes_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, BinlogInfo) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_EQ(info.GetBinlogPathCount(), 2);
    EXPECT_TRUE(info.HasBinlogPath(FieldId(101)));
    EXPECT_TRUE(info.HasBinlogPath(FieldId(104)));
    EXPECT_FALSE(info.HasBinlogPath(FieldId(999)));

    auto binlog = info.GetFieldBinlog(FieldId(101));
    EXPECT_NE(binlog, nullptr);
    EXPECT_EQ(binlog->binlogs_size(), 2);

    auto paths = info.GetFieldBinlogPaths(FieldId(101));
    EXPECT_EQ(paths.size(), 2);
    EXPECT_EQ(paths[0], "/path/to/binlog1");
    EXPECT_EQ(paths[1], "/path/to/binlog2");

    auto row_count = info.GetFieldBinlogRowCount(FieldId(101));
    EXPECT_EQ(row_count, 1000);

    // Test non-existent field
    auto empty_paths = info.GetFieldBinlogPaths(FieldId(999));
    EXPECT_TRUE(empty_paths.empty());

    auto zero_count = info.GetFieldBinlogRowCount(FieldId(999));
    EXPECT_EQ(zero_count, 0);
}

TEST_F(SegmentLoadInfoTest, ColumnGroup) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_TRUE(info.IsColumnGroup(FieldId(104)));
    EXPECT_FALSE(info.IsColumnGroup(FieldId(101)));
    EXPECT_FALSE(info.IsColumnGroup(FieldId(999)));

    auto child_fields = info.GetChildFieldIds(FieldId(104));
    EXPECT_EQ(child_fields.size(), 2);
    EXPECT_EQ(child_fields[0], 105);
    EXPECT_EQ(child_fields[1], 106);

    auto empty_children = info.GetChildFieldIds(FieldId(101));
    EXPECT_TRUE(empty_children.empty());
}

TEST_F(SegmentLoadInfoTest, StatsAndDeltaLogs) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_EQ(info.GetStatslogCount(), 1);
    EXPECT_EQ(info.GetDeltalogCount(), 1);

    const auto& statslog = info.GetStatslog(0);
    EXPECT_EQ(statslog.fieldid(), 101);

    const auto& deltalog = info.GetDeltalog(0);
    EXPECT_EQ(deltalog.fieldid(), 0);
}

TEST_F(SegmentLoadInfoTest, TextStats) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_TRUE(info.HasTextStatsLog(101));
    EXPECT_FALSE(info.HasTextStatsLog(999));

    auto text_stats = info.GetTextStatsLog(101);
    EXPECT_NE(text_stats, nullptr);
    EXPECT_EQ(text_stats->fieldid(), 101);
    EXPECT_EQ(text_stats->version(), 1);

    auto null_stats = info.GetTextStatsLog(999);
    EXPECT_EQ(null_stats, nullptr);
}

TEST_F(SegmentLoadInfoTest, JsonKeyStats) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_TRUE(info.HasJsonKeyStatsLog(102));
    EXPECT_FALSE(info.HasJsonKeyStatsLog(999));

    auto json_stats = info.GetJsonKeyStatsLog(102);
    EXPECT_NE(json_stats, nullptr);
    EXPECT_EQ(json_stats->fieldid(), 102);

    auto null_stats = info.GetJsonKeyStatsLog(999);
    EXPECT_EQ(null_stats, nullptr);
}

TEST_F(SegmentLoadInfoTest, Bm25Logs) {
    SegmentLoadInfo info(proto_, schema_);

    EXPECT_EQ(info.GetBm25logCount(), 1);
    const auto& bm25log = info.GetBm25log(0);
    EXPECT_EQ(bm25log.fieldid(), 103);
}

TEST_F(SegmentLoadInfoTest, UnderlyingProtoAccess) {
    SegmentLoadInfo info(proto_, schema_);

    const auto& proto = info.GetProto();
    EXPECT_EQ(proto.segmentid(), 12345);

    auto* mutable_proto = info.MutableProto();
    mutable_proto->set_segmentid(99999);
    info.RebuildCache(LoadFieldsFor(schema_));

    EXPECT_EQ(info.GetSegmentID(), 99999);
}

TEST_F(SegmentLoadInfoTest, EmptyManifestPath) {
    proto::segcore::SegmentLoadInfo empty_proto;
    empty_proto.set_segmentid(1);
    empty_proto.set_num_of_rows(100);

    SegmentLoadInfo info(empty_proto, schema_);
    EXPECT_FALSE(info.HasManifestPath());
    EXPECT_TRUE(info.GetManifestPath().empty());
}

TEST_F(SegmentLoadInfoTest, IndexWithoutFiles) {
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(1);

    // Add index info without files - should be ignored in cache
    auto* index_info = test_proto.add_index_infos();
    index_info->set_fieldid(101);
    index_info->set_indexid(1001);
    // No index_file_paths added

    SegmentLoadInfo info(test_proto, schema_);

    // Index without files should not be in cache
    EXPECT_FALSE(info.HasIndexInfo(FieldId(101)));
    EXPECT_EQ(info.GetIndexInfoCount(), 1);  // Proto still has it
}

// ==================== GetLoadDiff Tests ====================

TEST_F(SegmentLoadInfoTest, GetLoadDiffWithIndexesOnly) {
    // Create info with only indexes (no binlogs, no manifest)
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add two indexes
    auto* index1 = test_proto.add_index_infos();
    index1->set_fieldid(101);
    index1->set_indexid(1001);
    index1->add_index_file_paths("/path/to/index1");
    auto* index_param1 = index1->add_index_params();
    index_param1->set_key("index_type");
    index_param1->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    auto* index2 = test_proto.add_index_infos();
    index2->set_fieldid(102);
    index2->set_indexid(1002);
    index2->add_index_file_paths("/path/to/index2");
    auto* index_param2 = index2->add_index_params();
    index_param2->set_key("index_type");
    index_param2->set_value(milvus::index::INVERTED_INDEX_TYPE);

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));
    std::cout << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Both indexes should be in indexes_to_load
    EXPECT_EQ(diff.indexes_to_load.size(), 2);
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(101)) > 0);
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(102)) > 0);
    EXPECT_EQ(diff.indexes_to_load[FieldId(101)].size(), 1);
    EXPECT_EQ(diff.indexes_to_load[FieldId(102)].size(), 1);

    // No drops or other changes
    EXPECT_TRUE(diff.indexes_to_drop.empty());
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffWithBinlogsOnly) {
    // Create info with only binlogs (no indexes, no manifest)
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add binlog with child fields (field 104 with children 105, 106)
    auto* binlog = test_proto.add_binlog_paths();
    binlog->set_fieldid(104);
    binlog->add_child_fields(105);
    binlog->add_child_fields(106);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/binlog");
    log->set_entries_num(500);

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));
    std::cout << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Binlogs should be in binlogs_to_load
    EXPECT_EQ(diff.binlogs_to_load.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first.size(), 2);  // 2 child fields
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(), 105);
    EXPECT_EQ(diff.binlogs_to_load[0].first[1].get(), 106);

    // No index changes
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_drop.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffWithIndexesAndBinlogs) {
    // Create info with both indexes and binlogs
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add index
    auto* index = test_proto.add_index_infos();
    index->set_fieldid(101);
    index->set_indexid(1001);
    index->add_index_file_paths("/path/to/index");
    auto* index_param = index->add_index_params();
    index_param->set_key("index_type");
    index_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    // Add binlog with child fields (field 104 with child 105)
    auto* binlog = test_proto.add_binlog_paths();
    binlog->set_fieldid(104);
    binlog->add_child_fields(105);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/binlog");
    log->set_entries_num(500);

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));
    std::cout << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Index should be in indexes_to_load
    EXPECT_EQ(diff.indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(101)) > 0);

    // Binlog should be in binlogs_to_load
    EXPECT_EQ(diff.binlogs_to_load.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(), 105);

    // No drops
    EXPECT_TRUE(diff.indexes_to_drop.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffIgnoresIndexesWithoutFiles) {
    // Indexes without files should be ignored in GetLoadDiff
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add index with files
    auto* index1 = test_proto.add_index_infos();
    index1->set_fieldid(101);
    index1->set_indexid(1001);
    index1->add_index_file_paths("/path/to/index");
    auto* index_param1 = index1->add_index_params();
    index_param1->set_key("index_type");
    index_param1->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    // Add index without files - should be ignored
    auto* index2 = test_proto.add_index_infos();
    index2->set_fieldid(102);
    index2->set_indexid(1002);
    // No index_file_paths added

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));
    std::cout << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Only index with files should be in indexes_to_load
    EXPECT_EQ(diff.indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(101)) > 0);
    EXPECT_FALSE(diff.indexes_to_load.count(FieldId(102)) > 0);
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffWithMultipleIndexesPerField) {
    // A field can have multiple indexes (e.g., JSON field with multiple paths)
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add two indexes for the same field
    auto* index1 = test_proto.add_index_infos();
    index1->set_fieldid(101);
    index1->set_indexid(1001);
    index1->add_index_file_paths("/path/to/index1");
    auto* index_param1 = index1->add_index_params();
    index_param1->set_key("index_type");
    index_param1->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    auto* index2 = test_proto.add_index_infos();
    index2->set_fieldid(101);
    index2->set_indexid(1002);
    index2->add_index_file_paths("/path/to/index2");
    auto* index_param2 = index2->add_index_params();
    index_param2->set_key("index_type");
    index_param2->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.HasChanges());
    // Both indexes should be in indexes_to_load for the same field
    EXPECT_EQ(diff.indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(101)) > 0);
    EXPECT_EQ(diff.indexes_to_load[FieldId(101)].size(), 2);
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffWithMultipleBinlogGroups) {
    // Test with multiple binlog groups
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add first binlog group (field 104 with children 105, 106)
    auto* binlog1 = test_proto.add_binlog_paths();
    binlog1->set_fieldid(104);
    binlog1->add_child_fields(105);
    binlog1->add_child_fields(106);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/binlog1");
    log1->set_entries_num(500);

    // Add second binlog group (field 108 with child 109)
    auto* binlog2 = test_proto.add_binlog_paths();
    binlog2->set_fieldid(108);
    binlog2->add_child_fields(109);
    auto* log2 = binlog2->add_binlogs();
    log2->set_log_path("/path/to/binlog2");
    log2->set_entries_num(500);

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.HasChanges());
    // Both binlog groups should be in binlogs_to_load
    EXPECT_EQ(diff.binlogs_to_load.size(), 2);

    // Check first group
    EXPECT_EQ(diff.binlogs_to_load[0].first.size(), 2);
    // Check second group
    EXPECT_EQ(diff.binlogs_to_load[1].first.size(), 1);
}

// ==================== Legacy Format (v1) Tests ====================
// Test binlogs without child_fields (v1/legacy format where group_id == field_id)

TEST_F(SegmentLoadInfoTest, GetLoadDiffWithBinlogsLegacyFormat) {
    // Create info with binlogs without child_fields (legacy/v1 format)
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add binlog WITHOUT child_fields - this is the legacy format
    auto* binlog = test_proto.add_binlog_paths();
    binlog->set_fieldid(101);
    // Note: no child_fields added - this triggers the legacy handling
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/binlog");
    log->set_entries_num(500);

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));
    std::cout << "Legacy format diff: " << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // In legacy format, field_id itself is used as the child_id
    EXPECT_EQ(diff.binlogs_to_load.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(),
              101);  // field_id as child_id

    // No index changes
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_drop.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffWithMultipleBinlogsLegacyFormat) {
    // Test multiple binlogs in legacy format
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    // Add first binlog without child_fields
    auto* binlog1 = test_proto.add_binlog_paths();
    binlog1->set_fieldid(101);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/binlog1");
    log1->set_entries_num(500);

    // Add second binlog without child_fields
    auto* binlog2 = test_proto.add_binlog_paths();
    binlog2->set_fieldid(102);
    auto* log2 = binlog2->add_binlogs();
    log2->set_log_path("/path/to/binlog2");
    log2->set_entries_num(500);

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.HasChanges());
    EXPECT_EQ(diff.binlogs_to_load.size(), 2);
    EXPECT_EQ(diff.binlogs_to_load[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(), 101);
    EXPECT_EQ(diff.binlogs_to_load[1].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[1].first[0].get(), 102);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffWithBinlogsLegacyFormat) {
    // Test ComputeDiff between two SegmentLoadInfos using legacy format

    // Current: has field 101
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* binlog1 = current_proto.add_binlog_paths();
    binlog1->set_fieldid(101);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/binlog1");
    log1->set_entries_num(500);

    // New: has field 101 and 102
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog1 = new_proto.add_binlog_paths();
    new_binlog1->set_fieldid(101);
    auto* new_log1 = new_binlog1->add_binlogs();
    new_log1->set_log_path("/path/to/binlog1");
    new_log1->set_entries_num(500);

    auto* new_binlog2 = new_proto.add_binlog_paths();
    new_binlog2->set_fieldid(102);
    auto* new_log2 = new_binlog2->add_binlogs();
    new_log2->set_log_path("/path/to/binlog2");
    new_log2->set_entries_num(500);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "ComputeDiff legacy format: " << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Field 102 should be added
    EXPECT_EQ(diff.binlogs_to_load.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(), 102);

    // No fields should be dropped or replaced
    EXPECT_TRUE(diff.field_data_to_drop.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDropFieldLegacyFormat) {
    // Test ComputeDiff when dropping a field in legacy format

    // Current: has fields 101 and 102
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    auto* binlog1 = current_proto.add_binlog_paths();
    binlog1->set_fieldid(101);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/binlog1");
    log1->set_entries_num(500);

    auto* binlog2 = current_proto.add_binlog_paths();
    binlog2->set_fieldid(102);
    auto* log2 = binlog2->add_binlogs();
    log2->set_log_path("/path/to/binlog2");
    log2->set_entries_num(500);

    // New: only has field 101 (102 is dropped)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);

    auto* new_binlog1 = new_proto.add_binlog_paths();
    new_binlog1->set_fieldid(101);
    auto* new_log1 = new_binlog1->add_binlogs();
    new_log1->set_log_path("/path/to/binlog1");
    new_log1->set_entries_num(500);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.HasChanges());
    // No new binlogs to load or replace
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
    // Field 102 should be dropped
    EXPECT_EQ(diff.field_data_to_drop.size(), 1);
    EXPECT_TRUE(diff.field_data_to_drop.count(FieldId(102)) > 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffMixedFormats) {
    // Test ComputeDiff with mixed formats: legacy and column group

    // Current: has field 101 (legacy) and column group 104 with child fields 105, 106
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    // Legacy format binlog
    auto* binlog1 = current_proto.add_binlog_paths();
    binlog1->set_fieldid(101);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/binlog1");
    log1->set_entries_num(500);

    // Column group format binlog
    auto* binlog2 = current_proto.add_binlog_paths();
    binlog2->set_fieldid(104);
    binlog2->add_child_fields(105);
    binlog2->add_child_fields(106);
    auto* log2 = binlog2->add_binlogs();
    log2->set_log_path("/path/to/group_binlog");
    log2->set_entries_num(1000);

    // New: has all existing + new field 103 (legacy) + new field 107 in column group
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);

    auto* new_binlog1 = new_proto.add_binlog_paths();
    new_binlog1->set_fieldid(101);
    auto* new_log1 = new_binlog1->add_binlogs();
    new_log1->set_log_path("/path/to/binlog1");
    new_log1->set_entries_num(500);

    // New legacy field
    auto* new_binlog3 = new_proto.add_binlog_paths();
    new_binlog3->set_fieldid(103);
    auto* new_log3 = new_binlog3->add_binlogs();
    new_log3->set_log_path("/path/to/binlog3");
    new_log3->set_entries_num(500);

    // Updated column group with additional field
    auto* new_binlog2 = new_proto.add_binlog_paths();
    new_binlog2->set_fieldid(104);
    new_binlog2->add_child_fields(105);
    new_binlog2->add_child_fields(106);
    new_binlog2->add_child_fields(107);  // New field added to group
    auto* new_log2 = new_binlog2->add_binlogs();
    new_log2->set_log_path("/path/to/group_binlog_new");
    new_log2->set_entries_num(1500);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Mixed format diff: " << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Field 103 (legacy) and field 107 (in column group) should be loaded
    EXPECT_EQ(diff.binlogs_to_load.size(), 2);

    // Fields 105, 106 were in current (group 104) and group 104 is not found
    // as a child_id key in current_fields, so they go to binlogs_to_replace
    EXPECT_EQ(diff.binlogs_to_replace.size(), 1);
    EXPECT_EQ(diff.binlogs_to_replace[0].first.size(), 2);
    std::set<int64_t> replace_field_ids;
    for (const auto& fid : diff.binlogs_to_replace[0].first) {
        replace_field_ids.insert(fid.get());
    }
    EXPECT_TRUE(replace_field_ids.count(105) > 0);
    EXPECT_TRUE(replace_field_ids.count(106) > 0);

    // No fields should be dropped
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffNoChangesLegacyFormat) {
    // Test ComputeDiff when there are no changes (same binlogs)
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(101);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/binlog");
    log->set_entries_num(500);

    SegmentLoadInfo current_info(proto, schema_);
    auto diff = current_info.GetLoadDiff(LoadFieldsFor(schema_));
    for (const auto& field_id : diff.fields_to_fill_default) {
        current_info.SetFieldFilledWithDefault(field_id);
    }
    SegmentLoadInfo new_info(proto, schema_);
    diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_FALSE(diff.HasChanges());
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
    EXPECT_TRUE(diff.indexes_to_replace.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

// ==================== Default Value Filling Tests ====================

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFieldsBasic) {
    // Test that fields without data sources are added to fields_to_fill_default
    // Schema has fields 100-110, but we only provide binlog for field 100 (pk)
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    // Only add binlog for pk field (100)
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    SegmentLoadInfo empty_info(milvus::proto::segcore::SegmentLoadInfo(),
                               schema_);
    SegmentLoadInfo new_info(proto, schema_);

    auto diff = empty_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // Fields 101-110 should be in fields_to_fill_default (no data source)
    // Field 100 has binlog, so it should NOT be in fields_to_fill_default
    EXPECT_TRUE(diff.HasChanges());
    EXPECT_FALSE(diff.fields_to_fill_default.empty());

    // Check that field 100 is NOT in fields_to_fill_default
    for (const auto& field_id : diff.fields_to_fill_default) {
        EXPECT_NE(field_id.get(), 100);
    }

    // Fields 101-110 should be in fields_to_fill_default
    std::set<int64_t> expected_fields = {
        101, 102, 103, 104, 105, 106, 107, 108, 109, 110};
    std::set<int64_t> actual_fields;
    for (const auto& field_id : diff.fields_to_fill_default) {
        actual_fields.insert(field_id.get());
    }
    EXPECT_EQ(actual_fields, expected_fields);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFieldsSkipsFunctionOutput) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    schema->AddDebugField(
        "sparse_out", DataType::VECTOR_SPARSE_U32_F32, 0, std::nullopt);
    schema->set_primary_field_id(FieldId(100));
    const FieldId sparse_field_id = FieldId(102);
    schema->add_function_output_field_id(sparse_field_id);

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    SegmentLoadInfo empty_info(milvus::proto::segcore::SegmentLoadInfo(),
                               schema);
    SegmentLoadInfo new_info(proto, schema);
    auto diff = empty_info.ComputeDiff(new_info, LoadFieldsFor(schema));

    for (const auto& field_id : diff.fields_to_fill_default) {
        EXPECT_NE(field_id, sparse_field_id);
    }
    EXPECT_NE(std::find(diff.fields_to_fill_default.begin(),
                        diff.fields_to_fill_default.end(),
                        FieldId(101)),
              diff.fields_to_fill_default.end());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFieldsSkipAlreadyFilled) {
    // Test that fields already filled with default values are skipped
    // on subsequent ComputeDiff calls
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    // Only add binlog for pk field (100)
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    // First diff: empty -> proto (simulates initial load)
    SegmentLoadInfo empty_info(milvus::proto::segcore::SegmentLoadInfo(),
                               schema_);
    SegmentLoadInfo first_new_info(proto, schema_);
    auto first_diff =
        empty_info.ComputeDiff(first_new_info, LoadFieldsFor(schema_));

    // Verify fields were added to fields_to_fill_default
    EXPECT_FALSE(first_diff.fields_to_fill_default.empty());
    for (const auto& field_id : first_diff.fields_to_fill_default) {
        first_new_info.SetFieldFilledWithDefault(field_id);
    }

    SegmentLoadInfo second_new_info(proto, schema_);
    auto second_diff =
        first_new_info.ComputeDiff(second_new_info, LoadFieldsFor(schema_));

    // All previously filled fields should be skipped
    EXPECT_TRUE(second_diff.fields_to_fill_default.empty());

    second_new_info.SetFieldsFilledWithDefault(
        first_new_info.GetDefaultFilledFieldsForNewInfo(second_new_info));
    SegmentLoadInfo third_new_info(proto, schema_);
    auto third_diff =
        second_new_info.ComputeDiff(third_new_info, LoadFieldsFor(schema_));
    EXPECT_TRUE(third_diff.fields_to_fill_default.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFieldsWithIndex) {
    // Test that fields with index (that has raw data) are NOT added
    // to fields_to_fill_default
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    // Add binlog for pk field (100)
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    // Add index for field 101 (vec field) - FLAT index has raw data
    auto* index_info = proto.add_index_infos();
    index_info->set_fieldid(101);
    index_info->set_indexid(1001);
    index_info->add_index_file_paths("/path/to/index");
    auto* index_param = index_info->add_index_params();
    index_param->set_key("index_type");
    index_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IDMAP);

    SegmentLoadInfo empty_info(milvus::proto::segcore::SegmentLoadInfo(),
                               schema_);
    SegmentLoadInfo new_info(proto, schema_);
    auto diff = empty_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // Field 101 should NOT be in fields_to_fill_default (has index with raw
    // data)
    for (const auto& field_id : diff.fields_to_fill_default) {
        EXPECT_NE(field_id.get(), 101);
    }

    // Field 101 should be in indexes_to_load
    EXPECT_TRUE(diff.indexes_to_load.find(FieldId(101)) !=
                diff.indexes_to_load.end());

    // Dropping the raw-data-carrying scalar index on a default-evolution field (108: INT64)
    // that has no binlog must synthesize default values on reopen.
    proto::segcore::SegmentLoadInfo sort_proto;
    sort_proto.set_segmentid(101);
    sort_proto.set_num_of_rows(1000);
    auto* pk_bl = sort_proto.add_binlog_paths();
    pk_bl->set_fieldid(100);
    pk_bl->add_binlogs()->set_log_path("/path/to/pk");
    auto* sort_idx = sort_proto.add_index_infos();
    sort_idx->set_fieldid(108);
    sort_idx->set_indexid(5001);
    sort_idx->add_index_file_paths("/path/to/sort");
    auto* sort_p = sort_idx->add_index_params();
    sort_p->set_key("index_type");
    sort_p->set_value(milvus::index::ASCENDING_SORT);

    SegmentLoadInfo with_sort(sort_proto, schema_);
    proto::segcore::SegmentLoadInfo without_sort_proto;
    without_sort_proto.set_segmentid(101);
    without_sort_proto.set_num_of_rows(1000);
    auto* pk_bl2 = without_sort_proto.add_binlog_paths();
    pk_bl2->set_fieldid(100);
    pk_bl2->add_binlogs()->set_log_path("/path/to/pk");
    SegmentLoadInfo without_sort(without_sort_proto, schema_);

    auto drop_sort_diff =
        with_sort.ComputeDiff(without_sort, LoadFieldsFor(schema_));
    EXPECT_NE(std::find(drop_sort_diff.fields_to_fill_default.begin(),
                        drop_sort_diff.fields_to_fill_default.end(),
                        FieldId(108)),
              drop_sort_diff.fields_to_fill_default.end());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFieldsNotInBinlogsToLoad) {
    // Test that fields being loaded via binlogs_to_load are NOT added
    // to fields_to_fill_default
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    // Current has only pk field
    auto* binlog1 = current_proto.add_binlog_paths();
    binlog1->set_fieldid(100);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/pk_binlog");
    log1->set_entries_num(1000);

    // New has pk + field 101
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);

    auto* new_binlog1 = new_proto.add_binlog_paths();
    new_binlog1->set_fieldid(100);
    auto* new_log1 = new_binlog1->add_binlogs();
    new_log1->set_log_path("/path/to/pk_binlog");
    new_log1->set_entries_num(1000);

    auto* new_binlog2 = new_proto.add_binlog_paths();
    new_binlog2->set_fieldid(101);
    auto* new_log2 = new_binlog2->add_binlogs();
    new_log2->set_log_path("/path/to/field101_binlog");
    new_log2->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // Field 101 should be in binlogs_to_load, NOT in fields_to_fill_default
    bool found_in_binlogs = false;
    for (const auto& [field_ids, binlog_ptr] : diff.binlogs_to_load) {
        for (const auto& fid : field_ids) {
            if (fid.get() == 101) {
                found_in_binlogs = true;
                break;
            }
        }
    }
    EXPECT_TRUE(found_in_binlogs);

    // Field 101 should NOT be in fields_to_fill_default
    for (const auto& field_id : diff.fields_to_fill_default) {
        EXPECT_NE(field_id.get(), 101);
    }
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffDefaultFields) {
    // Test GetLoadDiff includes fields_to_fill_default for initial load
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    // Only add binlog for pk field (100) and vec field (101)
    auto* binlog1 = proto.add_binlog_paths();
    binlog1->set_fieldid(100);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/pk_binlog");
    log1->set_entries_num(1000);

    auto* binlog2 = proto.add_binlog_paths();
    binlog2->set_fieldid(101);
    auto* log2 = binlog2->add_binlogs();
    log2->set_log_path("/path/to/vec_binlog");
    log2->set_entries_num(1000);

    SegmentLoadInfo info(proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));

    // Fields 102-110 should be in fields_to_fill_default
    std::set<int64_t> expected_fields = {
        102, 103, 104, 105, 106, 107, 108, 109, 110};
    std::set<int64_t> actual_fields;
    for (const auto& field_id : diff.fields_to_fill_default) {
        actual_fields.insert(field_id.get());
    }
    EXPECT_EQ(actual_fields, expected_fields);
}

TEST_F(SegmentLoadInfoTest, LoadDiffToStringIncludesDefaultFields) {
    // Test that LoadDiff::ToString includes fields_to_fill_default
    LoadDiff diff;
    diff.fields_to_fill_default.push_back(FieldId(102));
    diff.fields_to_fill_default.push_back(FieldId(103));

    std::string str = diff.ToString();
    EXPECT_TRUE(str.find("fields_to_fill_default") != std::string::npos);
    EXPECT_TRUE(str.find("102") != std::string::npos);
    EXPECT_TRUE(str.find("103") != std::string::npos);
}

TEST_F(SegmentLoadInfoTest, LoadDiffHasChangesWithDefaultFields) {
    // Test that HasChanges returns true when only fields_to_fill_default
    // is non-empty
    LoadDiff diff;
    EXPECT_FALSE(diff.HasChanges());

    diff.fields_to_fill_default.push_back(FieldId(102));
    EXPECT_TRUE(diff.HasChanges());
}

TEST_F(SegmentLoadInfoTest, CopyPreservesDefaultFilledFields) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* current_binlog = current_proto.add_binlog_paths();
    current_binlog->set_fieldid(100);
    auto* current_log = current_binlog->add_binlogs();
    current_log->set_log_path("/path/to/pk");
    current_log->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);
    current_info.SetFieldFilledWithDefault(FieldId(101));

    SegmentLoadInfo copied(current_info);
    EXPECT_TRUE(copied.IsFieldFilledWithDefault(FieldId(101)));

    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(101);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/field101");
    new_log->set_entries_num(1000);

    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = copied.ComputeDiff(new_info, LoadFieldsFor(schema_));

    bool found_replace = false;
    for (const auto& [field_ids, binlog] : diff.binlogs_to_replace) {
        (void)binlog;
        for (auto field_id : field_ids) {
            found_replace = found_replace || field_id == FieldId(101);
        }
    }
    EXPECT_TRUE(found_replace);
}

TEST_F(SegmentLoadInfoTest, MovePreservesRawDataIndexFieldsForDefaultDiff) {
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk");
    log->set_entries_num(1000);

    auto* index_info = proto.add_index_infos();
    index_info->set_fieldid(101);
    index_info->set_indexid(1001);
    index_info->add_index_file_paths("/path/to/index");
    auto* index_param = index_info->add_index_params();
    index_param->set_key("index_type");
    index_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IDMAP);

    auto assert_field_101_has_data = [this](SegmentLoadInfo& info) {
        auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));
        EXPECT_TRUE(diff.indexes_to_load.count(FieldId(101)) > 0);
        for (const auto& field_id : diff.fields_to_fill_default) {
            EXPECT_NE(field_id, FieldId(101));
        }
    };

    SegmentLoadInfo original(proto, schema_);
    SegmentLoadInfo moved(std::move(original));
    assert_field_101_has_data(moved);

    SegmentLoadInfo original_for_assignment(proto, schema_);
    proto::segcore::SegmentLoadInfo empty_proto;
    SegmentLoadInfo assigned(empty_proto, schema_);
    assigned = std::move(original_for_assignment);
    assert_field_101_has_data(assigned);
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffClearsDefaultFilledWhenDataSourceAppears) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* current_binlog = current_proto.add_binlog_paths();
    current_binlog->set_fieldid(100);
    auto* current_log = current_binlog->add_binlogs();
    current_log->set_log_path("/path/to/pk");
    current_log->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);
    current_info.SetFieldFilledWithDefault(FieldId(101));

    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    auto* field_binlog = new_proto.add_binlog_paths();
    field_binlog->set_fieldid(101);
    auto* field_log = field_binlog->add_binlogs();
    field_log->set_log_path("/path/to/field101");
    field_log->set_entries_num(1000);

    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    for (const auto& field_id : diff.fields_to_fill_default) {
        EXPECT_NE(field_id, FieldId(101));
    }
    EXPECT_FALSE(new_info.IsFieldFilledWithDefault(FieldId(101)));
}

// ==================== Text Index Tests ====================

// Helper: create a schema with varchar field that has enable_match=true
static SchemaPtr
CreateSchemaWithTextMatchField() {
    auto schema = std::make_shared<Schema>();
    // 100=pk, 101=vec, 102=varchar_match, 103=varchar_no_match
    schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);

    // Varchar field with enable_match=true (field 102)
    std::map<std::string, std::string> params;
    schema->AddDebugVarcharField(FieldName("text_field"),
                                 DataType::VARCHAR,
                                 /*max_length=*/65535,
                                 /*nullable=*/false,
                                 /*enable_match=*/true,
                                 /*enable_analyzer=*/true,
                                 params,
                                 std::nullopt);

    // Varchar field without enable_match (field 103)
    schema->AddDebugField("plain_varchar", DataType::VARCHAR);

    schema->set_primary_field_id(FieldId(100));
    return schema;
}

TEST_F(SegmentLoadInfoTest, IndexLoadPoliciesStayCaptured) {
    proto_.clear_manifest_path();
    auto& config = SegcoreConfig::default_config();
    auto& cache = cachinglayer::TieredStorageConfig::GetInstance();
    const auto saved_lazy = config.get_lazy_index_slot_enabled();
    const auto saved_warmup = cache.warmup_policies();
    auto restore = folly::makeGuard([&] {
        config.set_lazy_index_slot_enabled(saved_lazy);
        cache.SetWarmupPolicies(saved_warmup);
    });
    config.set_lazy_index_slot_enabled(true);
    auto policies = saved_warmup;
    policies.vectorIndexCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    cache.SetWarmupPolicies(policies);
    const auto fields = LoadFieldsFor(schema_);
    SegmentLoadInfo info(proto_, fields);
    const auto diff = info.GetLoadDiff(fields);
    const auto& action = diff.indexes_to_load.at(FieldId(101)).front();
    EXPECT_TRUE(action.use_lazy_slot);
    EXPECT_EQ(action.warmup_policy, "disable");
    auto copy = action;
    LoadIndexInfo assigned;
    assigned = action;
    EXPECT_TRUE(copy.use_lazy_slot);
    EXPECT_TRUE(assigned.use_lazy_slot);

    config.set_lazy_index_slot_enabled(false);
    policies.vectorIndexCacheWarmupPolicy = CacheWarmupPolicy_Sync;
    cache.SetWarmupPolicies(policies);
    EXPECT_TRUE(action.use_lazy_slot);
    EXPECT_EQ(action.warmup_policy, "disable");
    const auto next = info.GetLoadDiff(fields);
    const auto& next_action = next.indexes_to_load.at(FieldId(101)).front();
    EXPECT_FALSE(next_action.use_lazy_slot);
    EXPECT_EQ(next_action.warmup_policy, "sync");
}

TEST_F(SegmentLoadInfoTest, TextIndexPoliciesStayCaptured) {
    auto schema = CreateSchemaWithTextMatchField();
    const auto fields = LoadFieldsFor(schema);
    auto& mmap = storage::MmapManager::GetInstance().GetMmapConfig();
    auto& config = SegcoreConfig::default_config();
    auto& cache = cachinglayer::TieredStorageConfig::GetInstance();
    const auto saved_mmap = mmap.scalar_index_enable_mmap;
    const auto saved_path = mmap.mmap_path;
    const auto saved_lazy = config.get_lazy_index_slot_enabled();
    const auto saved_warmup = cache.warmup_policies();
    auto restore = folly::makeGuard([&] {
        mmap.scalar_index_enable_mmap = saved_mmap;
        mmap.mmap_path = saved_path;
        config.set_lazy_index_slot_enabled(saved_lazy);
        cache.SetWarmupPolicies(saved_warmup);
    });
    mmap.scalar_index_enable_mmap = true;
    mmap.mmap_path = "/tmp/planned-text-index";
    config.set_lazy_index_slot_enabled(true);
    auto warmup = saved_warmup;
    warmup.scalarIndexCacheWarmupPolicy = CacheWarmupPolicy_Disable;
    cache.SetWarmupPolicies(warmup);

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(100);
    proto.add_binlog_paths()->set_fieldid(100);
    SegmentLoadInfo info(proto, fields);
    const auto builds = info.GetLoadDiff(fields);
    const auto& build = builds.text_indexes_to_create.at(FieldId(102));
    EXPECT_TRUE(build.enable_mmap);
    EXPECT_EQ(build.mmap_dir_path, mmap.mmap_path);

    (*proto.mutable_textstatslogs())[102].set_fieldid(102);
    SegmentLoadInfo indexed(proto, fields);
    const auto loads = indexed.GetLoadDiff(fields);
    const auto& load = loads.text_indexes_to_load.at(FieldId(102));
    EXPECT_TRUE(load.lazy);
    EXPECT_EQ(load.info->warmup_policy(), "disable");

    mmap.scalar_index_enable_mmap = false;
    mmap.mmap_path = "/tmp/changed-text-index";
    config.set_lazy_index_slot_enabled(false);
    warmup.scalarIndexCacheWarmupPolicy = CacheWarmupPolicy_Sync;
    cache.SetWarmupPolicies(warmup);
    EXPECT_TRUE(build.enable_mmap);
    EXPECT_EQ(build.mmap_dir_path, "/tmp/planned-text-index");
    EXPECT_TRUE(load.lazy);
    EXPECT_EQ(load.info->warmup_policy(), "disable");
    const auto new_builds = info.GetLoadDiff(fields);
    EXPECT_FALSE(
        new_builds.text_indexes_to_create.at(FieldId(102)).enable_mmap);
    const auto new_loads = indexed.GetLoadDiff(fields);
    EXPECT_FALSE(new_loads.text_indexes_to_load.at(FieldId(102)).lazy);
    EXPECT_EQ(
        new_loads.text_indexes_to_load.at(FieldId(102)).info->warmup_policy(),
        "sync");
}

TEST_F(SegmentLoadInfoTest, SetTextIndexCreatedAndHas) {
    // Test SetTextIndexCreated/HasTextIndexCreated tracking
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    SegmentLoadInfo info(proto, schema_);

    EXPECT_FALSE(info.HasTextIndexCreated(FieldId(101)));

    info.SetTextIndexCreated(FieldId(101));
    EXPECT_TRUE(info.HasTextIndexCreated(FieldId(101)));
    EXPECT_FALSE(info.HasTextIndexCreated(FieldId(102)));

    info.SetTextIndexCreated(FieldId(102));
    EXPECT_TRUE(info.HasTextIndexCreated(FieldId(102)));
}

TEST_F(SegmentLoadInfoTest, CreatedTextIndexesCopyConstructor) {
    // Test that created_text_indexes_ is preserved via copy constructor
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    SegmentLoadInfo info1(proto, schema_);
    info1.SetTextIndexCreated(FieldId(101));
    info1.SetTextIndexCreated(FieldId(102));

    // Copy constructor
    SegmentLoadInfo info2(info1);
    EXPECT_TRUE(info2.HasTextIndexCreated(FieldId(101)));
    EXPECT_TRUE(info2.HasTextIndexCreated(FieldId(102)));
    EXPECT_FALSE(info2.HasTextIndexCreated(FieldId(103)));
}

TEST_F(SegmentLoadInfoTest, CreatedTextIndexesMoveConstructor) {
    // Test that created_text_indexes_ is preserved via move constructor
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    SegmentLoadInfo info1(proto, schema_);
    info1.SetTextIndexCreated(FieldId(101));

    SegmentLoadInfo info2(std::move(info1));
    EXPECT_TRUE(info2.HasTextIndexCreated(FieldId(101)));
}

TEST_F(SegmentLoadInfoTest, CreatedTextIndexesCopyAssignment) {
    // Test that created_text_indexes_ is preserved via copy assignment
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    SegmentLoadInfo info1(proto, schema_);
    info1.SetTextIndexCreated(FieldId(101));

    proto::segcore::SegmentLoadInfo empty_proto;
    SegmentLoadInfo info2(empty_proto, schema_);
    info2 = info1;

    EXPECT_TRUE(info2.HasTextIndexCreated(FieldId(101)));
}

TEST_F(SegmentLoadInfoTest, CreatedTextIndexesMoveAssignment) {
    // Test that created_text_indexes_ is preserved via move assignment
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    SegmentLoadInfo info1(proto, schema_);
    info1.SetTextIndexCreated(FieldId(101));

    proto::segcore::SegmentLoadInfo empty_proto;
    SegmentLoadInfo info2(empty_proto, schema_);
    info2 = std::move(info1);

    EXPECT_TRUE(info2.HasTextIndexCreated(FieldId(101)));
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffTextIndexesFromStats) {
    // Test GetLoadDiff loads pre-built text indexes from textstatslogs
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_collectionid(200);
    proto.set_partitionid(300);
    proto.set_num_of_rows(1000);

    // Add a binlog to satisfy GetLoadDiff precondition
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    // Add text stats for field 101 (simulates pre-built text index)
    auto& text_stats = (*proto.mutable_textstatslogs())[101];
    text_stats.set_fieldid(101);
    text_stats.set_version(1);
    text_stats.set_buildid(5001);
    text_stats.set_memory_size(1024);
    text_stats.set_current_scalar_index_version(3);
    text_stats.add_files("/path/to/text_index_file1");
    text_stats.add_files("/path/to/text_index_file2");

    SegmentLoadInfo info(proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));

    // The text index should be in text_indexes_to_load
    EXPECT_EQ(diff.text_indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.text_indexes_to_load.count(FieldId(101)) > 0);

    // Verify the converted LoadTextIndexInfo
    auto& load_info = diff.text_indexes_to_load[FieldId(101)].info;
    EXPECT_NE(load_info, nullptr);
    EXPECT_EQ(load_info->fieldid(), 101);
    EXPECT_EQ(load_info->version(), 1);
    EXPECT_EQ(load_info->buildid(), 5001);
    EXPECT_EQ(load_info->files_size(), 2);
    EXPECT_EQ(load_info->files(0), "/path/to/text_index_file1");
    EXPECT_EQ(load_info->files(1), "/path/to/text_index_file2");
    EXPECT_EQ(load_info->collectionid(), 200);
    EXPECT_EQ(load_info->partitionid(), 300);
    EXPECT_EQ(load_info->index_size(), 1024);
    EXPECT_EQ(load_info->current_scalar_index_version(), 3);
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffTextIndexesToCreate) {
    // Test GetLoadDiff creates text indexes for enable_match fields
    // without pre-built text indexes
    auto text_schema = CreateSchemaWithTextMatchField();

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    // Add a binlog to satisfy GetLoadDiff precondition
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    // No text stats provided - the text_field (102) has enable_match
    // so it should be in text_indexes_to_create
    SegmentLoadInfo info(proto, text_schema);
    auto diff = info.GetLoadDiff(LoadFieldsFor(text_schema));

    // text_field (102) should be in text_indexes_to_create
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(102)) > 0);
    // plain_varchar (103) should NOT be (no enable_match)
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(103)) == 0);
    // No text indexes to load (no stats)
    EXPECT_TRUE(diff.text_indexes_to_load.empty());
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffTextIndexesPreBuiltSkipsCreate) {
    // When a pre-built text index exists, the field should NOT be
    // in text_indexes_to_create
    auto text_schema = CreateSchemaWithTextMatchField();

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_collectionid(200);
    proto.set_partitionid(300);
    proto.set_num_of_rows(1000);

    // Add a binlog to satisfy GetLoadDiff precondition
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    // Add pre-built text index for field 102 (text_field)
    auto& text_stats = (*proto.mutable_textstatslogs())[102];
    text_stats.set_fieldid(102);
    text_stats.set_version(1);
    text_stats.set_buildid(5001);
    text_stats.add_files("/path/to/text_index");

    SegmentLoadInfo info(proto, text_schema);
    auto diff = info.GetLoadDiff(LoadFieldsFor(text_schema));

    // Field 102 should be in text_indexes_to_load (pre-built)
    EXPECT_EQ(diff.text_indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.text_indexes_to_load.count(FieldId(102)) > 0);

    // Field 102 should NOT be in text_indexes_to_create (has pre-built)
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(102)) == 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffTextIndexNewTextStats) {
    // ComputeDiff: new_info has text stats that current doesn't -> load
    auto text_schema = CreateSchemaWithTextMatchField();

    // Current: no text stats
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    // New: has text stats for field 102
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_collectionid(200);
    new_proto.set_partitionid(300);
    new_proto.set_num_of_rows(1000);
    auto& text_stats = (*new_proto.mutable_textstatslogs())[102];
    text_stats.set_fieldid(102);
    text_stats.set_version(1);
    text_stats.set_buildid(5001);
    text_stats.add_files("/path/to/text_index");

    SegmentLoadInfo current_info(current_proto, text_schema);
    SegmentLoadInfo new_info(new_proto, text_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(text_schema));

    // Field 102 should be in text_indexes_to_load
    EXPECT_EQ(diff.text_indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.text_indexes_to_load.count(FieldId(102)) > 0);

    // Field 102 should NOT be in text_indexes_to_create (has pre-built in new)
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(102)) == 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffTextIndexAlreadyLoaded) {
    // ComputeDiff: both current and new have same text stats -> no diff
    auto text_schema = CreateSchemaWithTextMatchField();

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_collectionid(200);
    proto.set_partitionid(300);
    proto.set_num_of_rows(1000);

    // Add a binlog to satisfy GetLoadDiff precondition
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    auto& text_stats = (*proto.mutable_textstatslogs())[102];
    text_stats.set_fieldid(102);
    text_stats.set_version(1);
    text_stats.set_buildid(5001);
    text_stats.add_files("/path/to/text_index");

    SegmentLoadInfo current_info(proto, text_schema);
    // Calculate first diff to populate default fields etc.
    auto first_diff = current_info.GetLoadDiff(LoadFieldsFor(text_schema));
    SegmentLoadInfo new_info(proto, text_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(text_schema));

    // No text index changes - both have the same text stats
    EXPECT_TRUE(diff.text_indexes_to_load.empty());
    EXPECT_TRUE(diff.text_indexes_to_create.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffTextIndexCreatedFromRawData) {
    // ComputeDiff: current already created text index from raw data ->
    // should not be re-created or re-loaded
    auto text_schema = CreateSchemaWithTextMatchField();

    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);

    SegmentLoadInfo current_info(proto, text_schema);
    // Mark field 102 as having been created from raw data
    current_info.SetTextIndexCreated(FieldId(102));

    SegmentLoadInfo new_info(proto, text_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(text_schema));

    // Field 102 should NOT be in text_indexes_to_create (already created)
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(102)) == 0);
    // Field 102 should NOT be in text_indexes_to_load (no stats in new)
    EXPECT_TRUE(diff.text_indexes_to_load.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffTextIndexReplacesLocalReader) {
    auto schema = CreateSchemaWithTextMatchField();
    const FieldId field_id(102);
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    SegmentLoadInfo current(proto, schema);
    current.SetTextIndexCreated(field_id);

    auto& stats = (*proto.mutable_textstatslogs())[field_id.get()];
    stats.set_fieldid(field_id.get());
    stats.set_buildid(5001);
    stats.add_files("/path/to/text_index");
    SegmentLoadInfo target(proto, schema);
    const auto diff = current.ComputeDiff(target, LoadFieldsFor(schema));

    ASSERT_EQ(diff.text_indexes_to_load.count(field_id), 1);
    EXPECT_EQ(diff.text_indexes_to_load.at(field_id).info->buildid(), 5001);
    EXPECT_TRUE(diff.text_indexes_to_create.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffReloadsChangedTextStats) {
    auto schema = CreateSchemaWithTextMatchField();
    const FieldId field_id(102);
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto& stats = (*proto.mutable_textstatslogs())[field_id.get()];
    stats.set_fieldid(field_id.get());
    stats.set_buildid(5001);
    stats.set_version(1);
    stats.set_base_path("/path/to/old");
    stats.add_files("text_index");
    SegmentLoadInfo current(proto, schema);

    for (const auto replacement : {
             +[](proto::segcore::TextIndexStats& stats) {
                 stats.set_buildid(5002);
             },
             +[](proto::segcore::TextIndexStats& stats) {
                 stats.set_version(2);
             },
             +[](proto::segcore::TextIndexStats& stats) {
                 stats.set_files(0, "new");
             },
             +[](proto::segcore::TextIndexStats& stats) {
                 stats.set_base_path("/new");
             },
         }) {
        auto target_proto = proto;
        replacement((*target_proto.mutable_textstatslogs())[field_id.get()]);
        SegmentLoadInfo target(target_proto, schema);
        const auto diff = current.ComputeDiff(target, LoadFieldsFor(schema));
        EXPECT_EQ(diff.text_indexes_to_load.count(field_id), 1);
        EXPECT_TRUE(diff.text_indexes_to_create.empty());
    }
}

TEST_F(SegmentLoadInfoTest, ComputeDiffTextIndexCreateForUnindexed) {
    // ComputeDiff: enable_match field without pre-built index and not yet
    // created -> should be in text_indexes_to_create
    auto text_schema = CreateSchemaWithTextMatchField();

    // Current: no text stats, no created indexes
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    // New: also no text stats for field 102
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);

    SegmentLoadInfo current_info(current_proto, text_schema);
    SegmentLoadInfo new_info(new_proto, text_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(text_schema));

    // Field 102 (enable_match=true) should be in text_indexes_to_create
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(102)) > 0);
    // Field 103 (no enable_match) should NOT be in text_indexes_to_create
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(103)) == 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffExternalTextIndexCreateForUnindexed) {
    auto text_schema = CreateSchemaWithTextMatchField();
    text_schema->set_external_source("s3://external-bucket/table");

    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);

    SegmentLoadInfo current_info(current_proto, text_schema);
    SegmentLoadInfo new_info(new_proto, text_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(text_schema));

    // Match internal collection behavior: without persisted text index stats,
    // load can create a runtime text index from raw field data.
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(102)) > 0);
    EXPECT_TRUE(diff.text_indexes_to_load.empty());
}

TEST_F(SegmentLoadInfoTest, ConvertTextIndexStatsToLoadTextIndexInfo) {
    // Test the conversion of TextIndexStats to LoadTextIndexInfo
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_collectionid(200);
    proto.set_partitionid(300);
    proto.set_num_of_rows(1000);
    proto.set_priority(proto::common::LoadPriority::HIGH);

    proto::segcore::TextIndexStats text_stats;
    text_stats.set_fieldid(101);
    text_stats.set_version(3);
    text_stats.set_buildid(5001);
    text_stats.set_memory_size(2048);
    text_stats.set_current_scalar_index_version(3);
    text_stats.add_files("/path/to/file1");
    text_stats.add_files("/path/to/file2");
    text_stats.add_files("/path/to/file3");

    SegmentLoadInfo info(proto, schema_);
    auto load_info = info.ConvertTextIndexStatsToLoadTextIndexInfo(
        text_stats, FieldId(101), LoadFieldsFor(schema_));

    EXPECT_NE(load_info, nullptr);
    EXPECT_EQ(load_info->fieldid(), 101);
    EXPECT_EQ(load_info->version(), 3);
    EXPECT_EQ(load_info->buildid(), 5001);
    EXPECT_EQ(load_info->index_size(), 2048);
    EXPECT_EQ(load_info->current_scalar_index_version(), 3);
    EXPECT_EQ(load_info->files_size(), 3);
    EXPECT_EQ(load_info->files(0), "/path/to/file1");
    EXPECT_EQ(load_info->files(1), "/path/to/file2");
    EXPECT_EQ(load_info->files(2), "/path/to/file3");
    EXPECT_EQ(load_info->collectionid(), 200);
    EXPECT_EQ(load_info->partitionid(), 300);
    EXPECT_EQ(load_info->load_priority(), proto::common::LoadPriority::HIGH);
    // Schema should be populated
    EXPECT_TRUE(load_info->has_schema());
}

TEST_F(SegmentLoadInfoTest, LoadDiffHasChangesWithTextIndexesToLoad) {
    // Test that HasChanges returns true when text_indexes_to_load is non-empty
    LoadDiff diff;
    EXPECT_FALSE(diff.HasChanges());

    diff.text_indexes_to_load[FieldId(101)] = PreparedTextIndexLoad::Prepare(
        std::make_shared<proto::indexcgo::LoadTextIndexInfo>());
    EXPECT_TRUE(diff.HasChanges());
}

TEST_F(SegmentLoadInfoTest, LoadDiffHasChangesWithTextIndexesToCreate) {
    // Test that HasChanges returns true when text_indexes_to_create is non-empty
    LoadDiff diff;
    EXPECT_FALSE(diff.HasChanges());

    diff.text_indexes_to_create.emplace(FieldId(102), TextIndexBuildInfo{});
    EXPECT_TRUE(diff.HasChanges());
}

TEST_F(SegmentLoadInfoTest, LoadDiffToStringIncludesTextIndexes) {
    // Test that ToString includes text index fields
    LoadDiff diff;
    diff.text_indexes_to_load[FieldId(101)] = PreparedTextIndexLoad::Prepare(
        std::make_shared<proto::indexcgo::LoadTextIndexInfo>());
    diff.text_indexes_to_create.emplace(FieldId(102), TextIndexBuildInfo{});

    std::string str = diff.ToString();
    EXPECT_TRUE(str.find("text_indexes_to_load") != std::string::npos);
    EXPECT_TRUE(str.find("101") != std::string::npos);
    EXPECT_TRUE(str.find("text_indexes_to_create") != std::string::npos);
    EXPECT_TRUE(str.find("102") != std::string::npos);
}

TEST_F(SegmentLoadInfoTest, ConvertJsonKeyStatsToLoadJsonKeyIndexInfo) {
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_collectionid(200);
    proto.set_partitionid(300);
    proto.set_num_of_rows(1000);
    proto.set_priority(proto::common::LoadPriority::HIGH);

    proto::segcore::JsonKeyStats json_stats;
    json_stats.set_fieldid(102);
    json_stats.set_version(3);
    json_stats.set_buildid(5001);
    json_stats.set_log_size(4096);
    json_stats.set_memory_size(8192);
    json_stats.set_json_key_stats_data_format(
        std::stoll(JSON_STATS_DATA_FORMAT_VERSION));
    json_stats.set_base_path("/path/to/json_stats");
    json_stats.add_files("meta.json");
    json_stats.add_files("shared_key_index/file1");

    SegmentLoadInfo info(proto, schema_);
    auto load_info = info.ConvertJsonKeyStatsToLoadJsonKeyIndexInfo(
        json_stats, FieldId(102), LoadFieldsFor(schema_));

    EXPECT_NE(load_info, nullptr);
    EXPECT_EQ(load_info->fieldid(), 102);
    EXPECT_EQ(load_info->version(), 3);
    EXPECT_EQ(load_info->buildid(), 5001);
    EXPECT_EQ(load_info->stats_size(), 4096);
    EXPECT_EQ(load_info->base_path(), "/path/to/json_stats");
    EXPECT_EQ(load_info->files_size(), 2);
    EXPECT_EQ(load_info->files(0), "meta.json");
    EXPECT_EQ(load_info->files(1), "shared_key_index/file1");
    EXPECT_EQ(load_info->collectionid(), 200);
    EXPECT_EQ(load_info->partitionid(), 300);
    EXPECT_EQ(load_info->load_priority(), proto::common::LoadPriority::HIGH);
    EXPECT_TRUE(load_info->has_schema());
}

TEST_F(SegmentLoadInfoTest, LoadDiffHasChangesWithJsonStats) {
    LoadDiff diff;
    EXPECT_FALSE(diff.HasChanges());

    diff.json_stats_to_load[FieldId(102)] =
        std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
    EXPECT_TRUE(diff.HasChanges());

    diff.json_stats_to_load.clear();
    diff.json_stats_to_replace[FieldId(102)] =
        std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
    EXPECT_TRUE(diff.HasChanges());

    diff.json_stats_to_replace.clear();
    diff.json_stats_to_drop.insert(FieldId(102));
    EXPECT_TRUE(diff.HasChanges());
}

TEST_F(SegmentLoadInfoTest, LoadDiffToStringIncludesJsonStats) {
    LoadDiff diff;
    diff.json_stats_to_load[FieldId(102)] =
        std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
    diff.json_stats_to_replace[FieldId(103)] =
        std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
    diff.json_stats_to_drop.insert(FieldId(104));

    auto str = diff.ToString();
    EXPECT_TRUE(str.find("json_stats_to_load") != std::string::npos);
    EXPECT_TRUE(str.find("102") != std::string::npos);
    EXPECT_TRUE(str.find("json_stats_to_replace") != std::string::npos);
    EXPECT_TRUE(str.find("103") != std::string::npos);
    EXPECT_TRUE(str.find("json_stats_to_drop") != std::string::npos);
    EXPECT_TRUE(str.find("104") != std::string::npos);
}

TEST_F(SegmentLoadInfoTest, GetLoadDiffJsonStatsFromStats) {
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_collectionid(200);
    proto.set_partitionid(300);
    proto.set_num_of_rows(1000);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    auto& json_stats = (*proto.mutable_jsonkeystatslogs())[102];
    json_stats.set_fieldid(102);
    json_stats.set_version(1);
    json_stats.set_buildid(5001);
    json_stats.set_log_size(4096);
    json_stats.set_memory_size(8192);
    json_stats.set_json_key_stats_data_format(
        std::stoll(JSON_STATS_DATA_FORMAT_VERSION));
    json_stats.set_base_path("/path/to/json_stats");
    json_stats.add_files("meta.json");

    SegmentLoadInfo info(proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));

    EXPECT_EQ(diff.json_stats_to_load.size(), 1);
    EXPECT_TRUE(diff.json_stats_to_load.count(FieldId(102)) > 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffJsonStatsNewSameReplaceDropAndSkip) {
    const auto current_format = std::stoll(JSON_STATS_DATA_FORMAT_VERSION);

    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_collectionid(200);
    current_proto.set_partitionid(300);
    current_proto.set_num_of_rows(1000);
    auto& current_stats = (*current_proto.mutable_jsonkeystatslogs())[102];
    current_stats.set_fieldid(102);
    current_stats.set_version(1);
    current_stats.set_buildid(5001);
    current_stats.set_log_size(4096);
    current_stats.set_memory_size(8192);
    current_stats.set_json_key_stats_data_format(current_format);
    current_stats.set_base_path("/path/to/json_stats");
    current_stats.add_files("meta.json");

    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_same_info(new_proto, schema_);
    auto same_diff =
        current_info.ComputeDiff(new_same_info, LoadFieldsFor(schema_));
    EXPECT_TRUE(same_diff.json_stats_to_load.empty());
    EXPECT_TRUE(same_diff.json_stats_to_replace.empty());
    EXPECT_TRUE(same_diff.json_stats_to_drop.empty());

    auto& new_stats = (*new_proto.mutable_jsonkeystatslogs())[103];
    new_stats.set_fieldid(103);
    new_stats.set_version(1);
    new_stats.set_buildid(5002);
    new_stats.set_log_size(1024);
    new_stats.set_memory_size(2048);
    new_stats.set_json_key_stats_data_format(current_format);
    new_stats.set_base_path("/path/to/new_json_stats");
    new_stats.add_files("meta.json");
    SegmentLoadInfo new_info(new_proto, schema_);
    auto new_diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    EXPECT_EQ(new_diff.json_stats_to_load.size(), 1);
    EXPECT_TRUE(new_diff.json_stats_to_load.count(FieldId(103)) > 0);
    EXPECT_TRUE(new_diff.json_stats_to_drop.empty());

    (*new_proto.mutable_jsonkeystatslogs())[102].set_version(2);
    SegmentLoadInfo replace_info(new_proto, schema_);
    auto replace_diff =
        current_info.ComputeDiff(replace_info, LoadFieldsFor(schema_));
    EXPECT_EQ(replace_diff.json_stats_to_replace.size(), 1);
    EXPECT_TRUE(replace_diff.json_stats_to_replace.count(FieldId(102)) > 0);
    EXPECT_TRUE(replace_diff.json_stats_to_drop.empty());

    proto::segcore::SegmentLoadInfo drop_proto;
    drop_proto.set_segmentid(100);
    drop_proto.set_collectionid(200);
    drop_proto.set_partitionid(300);
    drop_proto.set_num_of_rows(1000);
    SegmentLoadInfo drop_info(drop_proto, schema_);
    auto drop_diff =
        current_info.ComputeDiff(drop_info, LoadFieldsFor(schema_));
    EXPECT_EQ(drop_diff.json_stats_to_drop.size(), 1);
    EXPECT_TRUE(drop_diff.json_stats_to_drop.count(FieldId(102)) > 0);

    proto::segcore::SegmentLoadInfo invalid_proto;
    invalid_proto.set_segmentid(100);
    invalid_proto.set_collectionid(200);
    invalid_proto.set_partitionid(300);
    invalid_proto.set_num_of_rows(1000);
    auto& invalid_stats = (*invalid_proto.mutable_jsonkeystatslogs())[102];
    invalid_stats.CopyFrom(current_stats);
    invalid_stats.set_json_key_stats_data_format(current_format - 1);
    SegmentLoadInfo invalid_info(invalid_proto, schema_);
    auto invalid_diff =
        current_info.ComputeDiff(invalid_info, LoadFieldsFor(schema_));
    EXPECT_TRUE(invalid_diff.json_stats_to_load.empty());
    EXPECT_TRUE(invalid_diff.json_stats_to_replace.empty());
    EXPECT_EQ(invalid_diff.json_stats_to_drop.size(), 1);
    EXPECT_TRUE(invalid_diff.json_stats_to_drop.count(FieldId(102)) > 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffJsonStatsDisabled) {
    SetDefaultJSONKeyStatsEnable(false);
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_collectionid(200);
    current_proto.set_partitionid(300);
    current_proto.set_num_of_rows(1000);

    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    auto& json_stats = (*new_proto.mutable_jsonkeystatslogs())[102];
    json_stats.set_fieldid(102);
    json_stats.set_version(1);
    json_stats.set_buildid(5001);
    json_stats.set_json_key_stats_data_format(
        std::stoll(JSON_STATS_DATA_FORMAT_VERSION));
    json_stats.add_files("meta.json");

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.json_stats_to_load.empty());
    EXPECT_TRUE(diff.json_stats_to_replace.empty());
    EXPECT_TRUE(diff.json_stats_to_drop.empty());
    SetDefaultJSONKeyStatsEnable(true);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffTextIndexMultipleFields) {
    // Test with multiple text stats fields in new_info
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    // Current has text stats for field 101
    auto& current_stats = (*current_proto.mutable_textstatslogs())[101];
    current_stats.set_fieldid(101);
    current_stats.set_version(1);
    current_stats.add_files("/path/to/old_text_index");

    // New has text stats for fields 101 and 102
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_collectionid(200);
    new_proto.set_partitionid(300);
    new_proto.set_num_of_rows(1000);

    auto& new_stats1 = (*new_proto.mutable_textstatslogs())[101];
    new_stats1.set_fieldid(101);
    new_stats1.set_version(1);
    new_stats1.add_files("/path/to/old_text_index");

    auto& new_stats2 = (*new_proto.mutable_textstatslogs())[102];
    new_stats2.set_fieldid(102);
    new_stats2.set_version(1);
    new_stats2.set_buildid(5002);
    new_stats2.add_files("/path/to/new_text_index");

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // Only field 102 should be in text_indexes_to_load (101 already exists)
    EXPECT_EQ(diff.text_indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.text_indexes_to_load.count(FieldId(102)) > 0);
    EXPECT_TRUE(diff.text_indexes_to_load.count(FieldId(101)) == 0);
}

// ==================== Replace Tests ====================
// Tests for indexes_to_replace, binlogs_to_replace, column_groups_to_replace

TEST_F(SegmentLoadInfoTest, ComputeDiffIndexReplace) {
    // When current has index for field 101 (index_id=1001) and new has
    // index for field 101 with different index_id (2001), it should go
    // to indexes_to_replace (not indexes_to_load)

    // Current: field 101 has index 1001
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_index = current_proto.add_index_infos();
    cur_index->set_fieldid(101);
    cur_index->set_indexid(1001);
    cur_index->add_index_file_paths("/path/to/old_index");
    auto* cur_param = cur_index->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    // New: field 101 has different index 2001
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_index = new_proto.add_index_infos();
    new_index->set_fieldid(101);
    new_index->set_indexid(2001);
    new_index->add_index_file_paths("/path/to/new_index");
    auto* new_param = new_index->add_index_params();
    new_param->set_key("index_type");
    new_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Index replace diff: " << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Field 101 should be in indexes_to_replace (already had index)
    EXPECT_EQ(diff.indexes_to_replace.size(), 1);
    EXPECT_TRUE(diff.indexes_to_replace.count(FieldId(101)) > 0);
    EXPECT_EQ(diff.indexes_to_replace[FieldId(101)].size(), 1);
    EXPECT_EQ(diff.indexes_to_replace[FieldId(101)][0].index_id, 2001);

    // Not in indexes_to_load
    EXPECT_TRUE(diff.indexes_to_load.empty());
    // Vector replacement is handled by indexes_to_replace, not indexes_to_drop
    EXPECT_TRUE(diff.indexes_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffIndexReplaceMixed) {
    // Mixed scenario: some indexes replaced, some new, some unchanged

    // Current: field 101 index_id=1001, field 102 index_id=1002
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    auto* cur_idx1 = current_proto.add_index_infos();
    cur_idx1->set_fieldid(101);
    cur_idx1->set_indexid(1001);
    cur_idx1->add_index_file_paths("/path/to/idx1");
    auto* cur_param1 = cur_idx1->add_index_params();
    cur_param1->set_key("index_type");
    cur_param1->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    auto* cur_idx2 = current_proto.add_index_infos();
    cur_idx2->set_fieldid(102);
    cur_idx2->set_indexid(1002);
    cur_idx2->add_index_file_paths("/path/to/idx2");
    auto* cur_param2 = cur_idx2->add_index_params();
    cur_param2->set_key("index_type");
    cur_param2->set_value(milvus::index::INVERTED_INDEX_TYPE);

    // New: field 101 index_id=2001 (replace), field 102 index_id=1002 (same),
    //      field 103 index_id=3001 (new)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);

    auto* new_idx1 = new_proto.add_index_infos();
    new_idx1->set_fieldid(101);
    new_idx1->set_indexid(2001);
    new_idx1->add_index_file_paths("/path/to/new_idx1");
    auto* new_param1 = new_idx1->add_index_params();
    new_param1->set_key("index_type");
    new_param1->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    auto* new_idx2 = new_proto.add_index_infos();
    new_idx2->set_fieldid(102);
    new_idx2->set_indexid(1002);
    new_idx2->add_index_file_paths("/path/to/idx2");
    auto* new_param2 = new_idx2->add_index_params();
    new_param2->set_key("index_type");
    new_param2->set_value(milvus::index::INVERTED_INDEX_TYPE);

    auto* new_idx3 = new_proto.add_index_infos();
    new_idx3->set_fieldid(103);
    new_idx3->set_indexid(3001);
    new_idx3->add_index_file_paths("/path/to/idx3");
    auto* new_param3 = new_idx3->add_index_params();
    new_param3->set_key("index_type");
    new_param3->set_value(milvus::index::INVERTED_INDEX_TYPE);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Index replace mixed diff: " << diff.ToString() << "\n";

    // Field 101: old index_id=1001 dropped, new index_id=2001 in replace
    EXPECT_EQ(diff.indexes_to_replace.size(), 1);
    EXPECT_TRUE(diff.indexes_to_replace.count(FieldId(101)) > 0);
    EXPECT_EQ(diff.indexes_to_replace[FieldId(101)][0].index_id, 2001);

    // Field 103: new index, should be in indexes_to_load
    EXPECT_EQ(diff.indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(103)) > 0);

    // Field 102: unchanged (same index_id), should not appear
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(102)) == 0);
    EXPECT_TRUE(diff.indexes_to_replace.count(FieldId(102)) == 0);

    // Vector replacement for field 101 is handled by indexes_to_replace
    EXPECT_TRUE(diff.indexes_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffIndexReplaceDropConflict) {
    // Planning must exclude the drop of a replacement before Execute runs.

    // Current: field 101 has index 1001
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_index = current_proto.add_index_infos();
    cur_index->set_fieldid(101);
    cur_index->set_indexid(1001);
    cur_index->add_index_file_paths("/path/to/old_index");
    auto* cur_param = cur_index->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    // New: field 101 has different index 2001 (replacement)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_index = new_proto.add_index_infos();
    new_index->set_fieldid(101);
    new_index->set_indexid(2001);
    new_index->add_index_file_paths("/path/to/new_index");
    auto* new_param = new_index->add_index_params();
    new_param->set_key("index_type");
    new_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // Vector index replacement goes strictly to indexes_to_replace, not
    // indexes_to_drop.
    EXPECT_TRUE(diff.indexes_to_replace.count(FieldId(101)) > 0);
    EXPECT_TRUE(diff.indexes_to_drop.empty());

    // Verify the replacement has the correct new index_id
    EXPECT_EQ(diff.indexes_to_replace[FieldId(101)][0].index_id, 2001);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDropsOneJsonIndexByIndexId) {
    auto add_json_index = [](proto::segcore::SegmentLoadInfo& proto,
                             int64_t index_id,
                             const std::string& nested_path) {
        auto* index = proto.add_index_infos();
        index->set_fieldid(102);
        index->set_indexid(index_id);
        index->add_index_file_paths("/path/to/json_index_" +
                                    std::to_string(index_id));
        auto* type = index->add_index_params();
        type->set_key(milvus::index::INDEX_TYPE);
        type->set_value(milvus::index::INVERTED_INDEX_TYPE);
        auto* path = index->add_index_params();
        path->set_key(JSON_PATH);
        path->set_value(nested_path);
        auto* cast = index->add_index_params();
        cast->set_key(JSON_CAST_TYPE);
        cast->set_value("DOUBLE");
    };

    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    current_proto.set_manifest_path("/path/to/manifest");
    add_json_index(current_proto, 5001, "a");
    add_json_index(current_proto, 5002, "b");

    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    new_proto.set_manifest_path("/path/to/manifest");
    add_json_index(new_proto, 5002, "b");

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    current_info.SetColumnGroupsForTesting(
        std::make_shared<milvus_storage::api::ColumnGroups>());
    new_info.SetColumnGroupsForTesting(
        std::make_shared<milvus_storage::api::ColumnGroups>());
    current_info.CompactRuntimeInfoForManifest();
    EXPECT_EQ(current_info.GetIndexInfoCount(), 0);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // Dropped by indexID: path "a"'s index (5001) is no longer listed, while
    // "b"'s (5002) stays -- so the field is NOT dropped at field level, which is
    // what keeps its sibling alive (identity is the indexID now, not the path).
    ASSERT_EQ(diff.indexes_to_drop.count(FieldId(102)), 1u);
    EXPECT_EQ(diff.indexes_to_drop.at(FieldId(102)).count(5001), 1u);
    EXPECT_EQ(diff.indexes_to_drop.at(FieldId(102)).count(5002), 0u);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffBinlogReplace) {
    // When a field's binlog group changes, it goes to binlogs_to_replace

    // Current: field 101 in group 101 (legacy format)
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(101);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_old");
    cur_log->set_entries_num(500);

    // New: field 101 in a column group 200 with children 101, 102
    // Field 101 already exists -> replace; field 102 is new -> load
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(200);
    new_binlog->add_child_fields(101);
    new_binlog->add_child_fields(102);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/group_binlog");
    new_log->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Binlog replace diff: " << diff.ToString() << "\n";

    EXPECT_TRUE(diff.HasChanges());
    // Field 102 is new -> binlogs_to_load
    EXPECT_EQ(diff.binlogs_to_load.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(), 102);

    // Field 101 already existed -> binlogs_to_replace
    EXPECT_EQ(diff.binlogs_to_replace.size(), 1);
    EXPECT_EQ(diff.binlogs_to_replace[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_replace[0].first[0].get(), 101);

    // Nothing dropped (field 101 still present, just in different group)
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffBinlogNoReplace) {
    // When binlogs don't change, no replacement should occur

    // Current and new: same field 101 in same group (legacy)
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(101);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/binlog");
    log->set_entries_num(500);

    SegmentLoadInfo current_info(proto, schema_);
    auto first_diff = current_info.GetLoadDiff(LoadFieldsFor(schema_));
    for (const auto& field_id : first_diff.fields_to_fill_default) {
        current_info.SetFieldFilledWithDefault(field_id);
    }

    SegmentLoadInfo new_info(proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_FALSE(diff.HasChanges());
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_replace.empty());
}

TEST_F(SegmentLoadInfoTest, LoadDiffHasChangesWithReplace) {
    // Test that HasChanges returns true for each replace field
    {
        LoadDiff diff;
        EXPECT_FALSE(diff.HasChanges());
        diff.indexes_to_replace[FieldId(101)].push_back(LoadIndexInfo{});
        EXPECT_TRUE(diff.HasChanges());
    }
    {
        LoadDiff diff;
        diff.binlogs_to_replace.emplace_back(std::vector<FieldId>{FieldId(101)},
                                             proto::segcore::FieldBinlog{});
        EXPECT_TRUE(diff.HasChanges());
    }
    {
        LoadDiff diff;
        diff.column_groups_to_replace.emplace_back(
            0, std::vector<FieldId>{FieldId(101)});
        EXPECT_TRUE(diff.HasChanges());
    }
    {
        LoadDiff diff;
        diff.column_groups_to_lazyreplace.emplace_back(
            0, std::vector<FieldId>{FieldId(101)});
        EXPECT_TRUE(diff.HasChanges());
    }
}

TEST_F(SegmentLoadInfoTest, LoadDiffToStringIncludesReplace) {
    // Test that ToString includes all replace fields
    LoadDiff diff;
    diff.indexes_to_replace[FieldId(101)].push_back(LoadIndexInfo{});
    diff.binlogs_to_replace.emplace_back(std::vector<FieldId>{FieldId(102)},
                                         proto::segcore::FieldBinlog{});
    diff.column_groups_to_replace.emplace_back(
        0, std::vector<FieldId>{FieldId(103)});
    diff.column_groups_to_lazyreplace.emplace_back(
        1, std::vector<FieldId>{FieldId(104)});

    std::string str = diff.ToString();
    EXPECT_TRUE(str.find("indexes_to_replace") != std::string::npos);
    EXPECT_TRUE(str.find("binlogs_to_replace") != std::string::npos);
    EXPECT_TRUE(str.find("column_groups_to_replace") != std::string::npos);
    EXPECT_TRUE(str.find("column_groups_to_lazyreplace") != std::string::npos);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFilledFieldBecomesReplace) {
    // When a field was previously filled with default values (no binlog)
    // and the new LoadInfo provides actual binlog data for it,
    // it should go to binlogs_to_replace (not binlogs_to_load)
    // because the segment already has data loaded for it.

    // Step 1: Initial load with only pk field (100).
    // Fields 101-110 will be filled with default values.
    proto::segcore::SegmentLoadInfo initial_proto;
    initial_proto.set_segmentid(100);
    initial_proto.set_num_of_rows(1000);
    auto* binlog1 = initial_proto.add_binlog_paths();
    binlog1->set_fieldid(100);
    auto* log1 = binlog1->add_binlogs();
    log1->set_log_path("/path/to/pk_binlog");
    log1->set_entries_num(1000);

    SegmentLoadInfo current_info(initial_proto, schema_);
    auto initial_diff = current_info.GetLoadDiff(LoadFieldsFor(schema_));
    EXPECT_FALSE(initial_diff.fields_to_fill_default.empty());
    for (const auto& field_id : initial_diff.fields_to_fill_default) {
        current_info.SetFieldFilledWithDefault(field_id);
    }

    // Step 2: New LoadInfo adds binlog for field 101 (was default-filled)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog1 = new_proto.add_binlog_paths();
    new_binlog1->set_fieldid(100);
    auto* new_log1 = new_binlog1->add_binlogs();
    new_log1->set_log_path("/path/to/pk_binlog");
    new_log1->set_entries_num(1000);

    auto* new_binlog2 = new_proto.add_binlog_paths();
    new_binlog2->set_fieldid(101);
    auto* new_log2 = new_binlog2->add_binlogs();
    new_log2->set_log_path("/path/to/vec_binlog");
    new_log2->set_entries_num(1000);

    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Default-filled replace diff: " << diff.ToString() << "\n";

    // Field 101 was default-filled → should be in binlogs_to_replace
    EXPECT_FALSE(diff.binlogs_to_replace.empty());
    bool found_101_in_replace = false;
    for (const auto& [field_ids, binlog] : diff.binlogs_to_replace) {
        for (const auto& fid : field_ids) {
            if (fid.get() == 101) {
                found_101_in_replace = true;
            }
        }
    }
    EXPECT_TRUE(found_101_in_replace);

    // Field 101 should NOT be in binlogs_to_load
    bool found_101_in_load = false;
    for (const auto& [field_ids, binlog] : diff.binlogs_to_load) {
        for (const auto& fid : field_ids) {
            if (fid.get() == 101) {
                found_101_in_load = true;
            }
        }
    }
    EXPECT_FALSE(found_101_in_load);

    // Field 101 should NOT be in fields_to_fill_default (has data source now)
    for (const auto& fid : diff.fields_to_fill_default) {
        EXPECT_NE(fid.get(), 101);
    }
}

// ==================== Raw Data Lifecycle Tests ====================
// Tests for field_data_to_drop generation and raw-data restoration

TEST_F(SegmentLoadInfoTest, ComputeDiffNewIndexWithRawDataNoFieldDrop) {
    // Test 1.1: When a new index has raw data (ASCENDING_SORT for scalar),
    // field_data_to_drop should NOT include that field.
    // Raw-data indexes no longer trigger field drop; field data is kept
    // (binlog mode) or lazified (column groups mode).
    // Scenario: current has no index -> new has ASCENDING_SORT index (raw=true)

    // Current: only binlog for field 108 (INT64, extra_field1)
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(108);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_108");
    cur_log->set_entries_num(1000);

    // New: same binlog + ASCENDING_SORT index for field 108 (has raw data)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(108);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/binlog_108");
    new_log->set_entries_num(1000);

    auto* index_info = new_proto.add_index_infos();
    index_info->set_fieldid(108);
    index_info->set_indexid(5001);
    index_info->add_index_file_paths("/path/to/sort_index");
    auto* param = index_info->add_index_params();
    param->set_key("index_type");
    param->set_value(milvus::index::ASCENDING_SORT);

    SegmentLoadInfo current_info(current_proto, schema_);
    // Initialize default fields
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "New index with raw data diff: " << diff.ToString() << "\n";

    // Index should be in indexes_to_load
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(108)) > 0);
    // field_data_to_drop should NOT include field 108
    // (raw-data index no longer triggers drop)
    EXPECT_TRUE(diff.field_data_to_drop.count(FieldId(108)) == 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffReplaceIndexWithRawDataNoFieldDrop) {
    // Test 1.2: When replacing an index and the new one has raw data,
    // field_data_to_drop should NOT include that field.
    // Raw-data indexes no longer trigger field drop.
    // Scenario: current has INVERTED index -> new has ASCENDING_SORT index

    // Current: field 108 has INVERTED index (no raw data)
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(108);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_108");
    cur_log->set_entries_num(1000);
    auto* cur_index = current_proto.add_index_infos();
    cur_index->set_fieldid(108);
    cur_index->set_indexid(5001);
    cur_index->add_index_file_paths("/path/to/inverted_index");
    auto* cur_param = cur_index->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(milvus::index::INVERTED_INDEX_TYPE);

    // New: field 108 has ASCENDING_SORT index (has raw data), different index_id
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(108);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/binlog_108");
    new_log->set_entries_num(1000);
    auto* new_index = new_proto.add_index_infos();
    new_index->set_fieldid(108);
    new_index->set_indexid(5002);
    new_index->add_index_file_paths("/path/to/sort_index");
    auto* new_param = new_index->add_index_params();
    new_param->set_key("index_type");
    new_param->set_value(milvus::index::ASCENDING_SORT);

    SegmentLoadInfo current_info(current_proto, schema_);
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Replace index with raw data diff: " << diff.ToString()
              << "\n";

    // Scalar index replacement uses indexes_to_load + indexes_to_drop by indexID
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(108)) > 0);
    EXPECT_TRUE(diff.indexes_to_drop.count(FieldId(108)) > 0);
    EXPECT_TRUE(diff.indexes_to_replace.empty());
    // field_data_to_drop should NOT include field 108
    // (raw-data index no longer triggers drop)
    EXPECT_TRUE(diff.field_data_to_drop.count(FieldId(108)) == 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffNewIndexNoRawDataNoFieldDrop) {
    // Test 1.3: When a new index has no raw data (INVERTED_INDEX_TYPE),
    // field_data_to_drop should NOT include that field.

    // Current: only binlog for field 108
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(108);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_108");
    cur_log->set_entries_num(1000);

    // New: same binlog + INVERTED index for field 108 (no raw data)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(108);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/binlog_108");
    new_log->set_entries_num(1000);
    auto* index_info = new_proto.add_index_infos();
    index_info->set_fieldid(108);
    index_info->set_indexid(5001);
    index_info->add_index_file_paths("/path/to/inverted_index");
    auto* param = index_info->add_index_params();
    param->set_key("index_type");
    param->set_value(milvus::index::INVERTED_INDEX_TYPE);

    SegmentLoadInfo current_info(current_proto, schema_);
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "New index no raw data diff: " << diff.ToString() << "\n";

    // Index should be in indexes_to_load
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(108)) > 0);
    // field_data_to_drop should NOT include field 108 (no raw data)
    EXPECT_TRUE(diff.field_data_to_drop.count(FieldId(108)) == 0);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffUnchangedIndexNoFieldDrop) {
    // Test 1.4: When the index is unchanged (same index_id),
    // field_data_to_drop should be empty.

    // Both current and new: field 108 has ASCENDING_SORT index with same id
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(108);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/binlog_108");
    log->set_entries_num(1000);
    auto* index_info = proto.add_index_infos();
    index_info->set_fieldid(108);
    index_info->set_indexid(5001);
    index_info->add_index_file_paths("/path/to/sort_index");
    auto* param = index_info->add_index_params();
    param->set_key("index_type");
    param->set_value(milvus::index::ASCENDING_SORT);

    SegmentLoadInfo current_info(proto, schema_);
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // No index changes
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_replace.empty());
    EXPECT_TRUE(diff.indexes_to_drop.empty());
    // field_data_to_drop should be empty (no change)
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffReloadFieldRawToNoRaw) {
    // Test 1.5: When index changes from raw=true to raw=false,
    // binlogs_to_replace should include the field's binlog.
    // Scenario: current has ASCENDING_SORT (raw=true) -> new has INVERTED (raw=false)

    // Current: field 108 with ASCENDING_SORT index + binlog
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(108);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_108");
    cur_log->set_entries_num(1000);
    auto* cur_index = current_proto.add_index_infos();
    cur_index->set_fieldid(108);
    cur_index->set_indexid(5001);
    cur_index->add_index_file_paths("/path/to/sort_index");
    auto* cur_param = cur_index->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(milvus::index::ASCENDING_SORT);

    // New: field 108 with INVERTED index (no raw) + same binlog
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(108);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/binlog_108");
    new_log->set_entries_num(1000);
    auto* new_index = new_proto.add_index_infos();
    new_index->set_fieldid(108);
    new_index->set_indexid(5002);
    new_index->add_index_file_paths("/path/to/inverted_index");
    auto* new_param = new_index->add_index_params();
    new_param->set_key("index_type");
    new_param->set_value(milvus::index::INVERTED_INDEX_TYPE);

    SegmentLoadInfo current_info(current_proto, schema_);
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Raw->NoRaw reload diff: " << diff.ToString() << "\n";

    // Scalar index replacement uses indexes_to_load + indexes_to_drop by indexID
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(108)) > 0);
    EXPECT_TRUE(diff.indexes_to_drop.count(FieldId(108)) > 0);
    EXPECT_TRUE(diff.indexes_to_replace.empty());

    // binlogs_to_replace should include field 108 (need to reload raw data)
    bool found_108_in_replace = false;
    for (const auto& [field_ids, binlog] : diff.binlogs_to_replace) {
        for (const auto& fid : field_ids) {
            if (fid.get() == 108) {
                found_108_in_replace = true;
            }
        }
    }
    EXPECT_TRUE(found_108_in_replace);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffReloadFieldIndexDropped) {
    // Test 1.6: When an index is dropped and it had raw data,
    // binlogs_to_replace should include the field's binlog.
    // Scenario: current has ASCENDING_SORT (raw=true) -> new has no index

    // Current: field 108 with ASCENDING_SORT index + binlog
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(108);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_108");
    cur_log->set_entries_num(1000);
    auto* cur_index = current_proto.add_index_infos();
    cur_index->set_fieldid(108);
    cur_index->set_indexid(5001);
    cur_index->add_index_file_paths("/path/to/sort_index");
    auto* cur_param = cur_index->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(milvus::index::ASCENDING_SORT);

    // New: field 108 with binlog only (no index)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(108);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/binlog_108");
    new_log->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));
    std::cout << "Index dropped reload diff: " << diff.ToString() << "\n";

    // Index should be dropped
    EXPECT_TRUE(diff.indexes_to_drop.count(FieldId(108)) > 0);

    // binlogs_to_replace should include field 108
    bool found_108_in_replace = false;
    for (const auto& [field_ids, binlog] : diff.binlogs_to_replace) {
        for (const auto& fid : field_ids) {
            if (fid.get() == 108) {
                found_108_in_replace = true;
            }
        }
    }
    EXPECT_TRUE(found_108_in_replace);
}

TEST_F(SegmentLoadInfoTest, ComputeDiffNoReloadWhenIndexStaysRaw) {
    // Test 1.7: When index stays raw=true (same index_id),
    // no reload should happen.

    // Both: field 108 with same ASCENDING_SORT index
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(108);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/binlog_108");
    log->set_entries_num(1000);
    auto* index_info = proto.add_index_infos();
    index_info->set_fieldid(108);
    index_info->set_indexid(5001);
    index_info->add_index_file_paths("/path/to/sort_index");
    auto* param = index_info->add_index_params();
    param->set_key("index_type");
    param->set_value(milvus::index::ASCENDING_SORT);

    SegmentLoadInfo current_info(proto, schema_);
    auto initial_diff = current_info.GetLoadDiff(LoadFieldsFor(schema_));
    for (const auto& field_id : initial_diff.fields_to_fill_default) {
        current_info.SetFieldFilledWithDefault(field_id);
    }
    SegmentLoadInfo new_info(proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // No changes at all
    EXPECT_FALSE(diff.HasChanges());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

// -----------------------------------------------------------------------------
// Tests for same-group file-change detection in ComputeDiffBinlogs and
// ComputeDiffColumnGroups.
// When compaction rewrites the data under the same group id / column group
// index, the files list changes but the field layout does not. These tests
// verify that the diff emits replace entries so the loader can evict stale
// cached columns.
// -----------------------------------------------------------------------------

TEST_F(SegmentLoadInfoTest,
       ComputeDiffBinlogSameGroupDifferentFilesTriggersReplace) {
    // Current: legacy field 105 pointing at binlog A
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(105);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_A");
    cur_log->set_entries_num(1000);

    // New: same group id, same child field, but a different log_path
    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    new_proto.mutable_binlog_paths(0)->mutable_binlogs(0)->set_log_path(
        "/path/to/binlog_B");

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.HasChanges());
    ASSERT_EQ(diff.binlogs_to_replace.size(), 1);
    ASSERT_EQ(diff.binlogs_to_replace[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_replace[0].first[0].get(), 105);
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffBinlogSameGroupDifferentFileCountTriggersReplace) {
    // Current: legacy field 105 with one binlog file
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(105);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_A");
    cur_log->set_entries_num(500);

    // New: same group id, same child, but an additional binlog file (post
    // compaction merging more files into the same group).
    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    auto* extra_log = new_proto.mutable_binlog_paths(0)->add_binlogs();
    extra_log->set_log_path("/path/to/binlog_B");
    extra_log->set_entries_num(500);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    ASSERT_EQ(diff.binlogs_to_replace.size(), 1);
    ASSERT_EQ(diff.binlogs_to_replace[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_replace[0].first[0].get(), 105);
    EXPECT_TRUE(diff.binlogs_to_load.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffBinlogSameGroupIdenticalFilesNoDiff) {
    // Current and new have identical binlog contents under group 105.
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(105);
    auto* log1 = binlog->add_binlogs();
    log1->set_log_path("/path/to/binlog_A");
    log1->set_entries_num(500);
    auto* log2 = binlog->add_binlogs();
    log2->set_log_path("/path/to/binlog_B");
    log2->set_entries_num(500);

    SegmentLoadInfo current_info(proto, schema_);
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffBinlogMultiFieldGroupIdenticalFilesNoDiff) {
    // Multi-field (storage v2) binlog group: group id 200 carries children
    // 105 and 106 under the same log file. Cur and new are identical, so
    // the diff must be empty. Regression for a bug where the mapping
    // lookup used the group id (which is not a map key) and spuriously
    // routed both children into binlogs_to_replace.
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(200);
    binlog->add_child_fields(105);
    binlog->add_child_fields(106);
    auto* log1 = binlog->add_binlogs();
    log1->set_log_path("/path/to/group_binlog_A");
    log1->set_entries_num(1000);

    SegmentLoadInfo current_info(proto, schema_);
    SegmentLoadInfo new_info(proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffBinlogMultiFieldGroupDifferentFilesReplacesAllChildren) {
    // Same multi-field group shape on both sides but the underlying
    // binlog file path changes — every child must land in
    // binlogs_to_replace so the loader evicts the stale cached columns.
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(200);
    cur_binlog->add_child_fields(105);
    cur_binlog->add_child_fields(106);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/group_binlog_A");
    cur_log->set_entries_num(1000);

    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    new_proto.mutable_binlog_paths(0)->mutable_binlogs(0)->set_log_path(
        "/path/to/group_binlog_B");

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    ASSERT_EQ(diff.binlogs_to_replace.size(), 1);
    std::set<int64_t> replaced;
    for (const auto& fid : diff.binlogs_to_replace[0].first) {
        replaced.insert(fid.get());
    }
    EXPECT_EQ(replaced, (std::set<int64_t>{105, 106}));
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffBinlogSameGroupFilesChangedWithNewChildSplitsReplaceAndLoad) {
    // Current: multi-field group 200 contains only child 105
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(200);
    cur_binlog->add_child_fields(105);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/group_binlog_A");
    cur_log->set_entries_num(1000);

    // New: same group id 200 but files changed AND child 106 is newly added.
    // Expect: 105 -> replace (already loaded, cache stale), 106 -> load (new).
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(200);
    new_binlog->add_child_fields(105);
    new_binlog->add_child_fields(106);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/group_binlog_B");
    new_log->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    ASSERT_EQ(diff.binlogs_to_replace.size(), 1);
    ASSERT_EQ(diff.binlogs_to_replace[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_replace[0].first[0].get(), 105);

    ASSERT_EQ(diff.binlogs_to_load.size(), 1);
    ASSERT_EQ(diff.binlogs_to_load[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(), 106);

    EXPECT_TRUE(diff.field_data_to_drop.empty());
}

// ---- Column group same-index file-change detection ----

namespace {

// Build a ColumnGroups payload from a list of (fields, files) pairs so
// tests can exercise ComputeDiffColumnGroups without a real manifest.
std::shared_ptr<milvus_storage::api::ColumnGroups>
MakeColumnGroups(
    std::initializer_list<
        std::pair<std::vector<int64_t>, std::vector<std::string>>> groups) {
    auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>();
    for (const auto& [field_ids, paths] : groups) {
        auto cg = std::make_shared<milvus_storage::api::ColumnGroup>();
        cg->format = "parquet";
        for (auto fid : field_ids) {
            cg->columns.push_back(std::to_string(fid));
        }
        for (const auto& p : paths) {
            milvus_storage::api::ColumnGroupFile f;
            f.path = p;
            f.start_index = 0;
            f.end_index = 0;
            cg->files.push_back(std::move(f));
        }
        cgs->push_back(std::move(cg));
    }
    return cgs;
}

std::shared_ptr<milvus_storage::api::ColumnGroups>
MakeExternalColumnGroups(
    std::initializer_list<
        std::pair<std::vector<std::string>, std::vector<std::string>>> groups) {
    auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>();
    for (const auto& [columns, paths] : groups) {
        auto cg = std::make_shared<milvus_storage::api::ColumnGroup>();
        cg->format = "parquet";
        for (const auto& column : columns) {
            cg->columns.push_back(column);
        }
        for (const auto& p : paths) {
            milvus_storage::api::ColumnGroupFile f;
            f.path = p;
            f.start_index = 0;
            f.end_index = 0;
            cg->files.push_back(std::move(f));
        }
        cgs->push_back(std::move(cg));
    }
    return cgs;
}

proto::segcore::SegmentLoadInfo
MakeManifestProto(const std::string& manifest_path) {
    proto::segcore::SegmentLoadInfo p;
    p.set_segmentid(100);
    p.set_num_of_rows(1000);
    p.set_manifest_path(manifest_path);
    return p;
}

SchemaPtr
MakeSchemaWithFieldIds(std::initializer_list<int64_t> field_ids) {
    auto schema = std::make_shared<Schema>();
    for (auto field_id : field_ids) {
        schema->AddField(FieldName("field_" + std::to_string(field_id)),
                         FieldId(field_id),
                         DataType::INT64,
                         false,
                         std::nullopt);
    }
    if (std::find(field_ids.begin(), field_ids.end(), 100) != field_ids.end()) {
        schema->set_primary_field_id(FieldId(100));
    }
    return schema;
}

}  // namespace

TEST(SealedFieldLayoutTest, RejectNullManifestGroupBeforeCaching) {
    SegmentLoadInfo info(MakeManifestProto("/manifest/v1"),
                         MakeSchemaWithFieldIds({100}));
    auto groups = MakeColumnGroups({{{100}, {"/pk"}}});
    groups->push_back(nullptr);
    EXPECT_THROW(info.SetColumnGroupsForTesting(groups), SegcoreError);
    EXPECT_EQ(info.GetCachedColumnGroups(), nullptr);
}

TEST(SealedFieldLayoutTest, ManifestBindingIsIndependentOfLogicalAndOldViews) {
    auto schema = MakeSchemaWithFieldIds({101, 103});
    schema->set_external_source("s3://bucket/snapshot");
    schema->set_external_spec(R"({"format":"milvus-table"})");
    auto logical = LoadFieldsFor(schema);
    auto groups =
        MakeExternalColumnGroups({{{"101", "103"}, {"file.parquet"}}});
    groups->front()->files.front().properties["milvus_table.field_id_mapping"] =
        R"({"101":"103","103":"101"})";
    SegmentLoadInfo first(
        MakeManifestProto(R"({"base_path":"target","ver":1})"), logical);
    first.SetColumnGroupsForTesting(groups);
    auto bound = first.BindManifestFields(logical);
    EXPECT_EQ(bound->get_storage_column_name(FieldId(101)), "103");
    EXPECT_EQ(bound->ResolveColumnFieldIds("101"),
              (std::vector<FieldId>{FieldId(103)}));
    EXPECT_EQ(
        bound->WithIndexMeta(nullptr)->get_storage_column_name(FieldId(103)),
        "101");
    EXPECT_EQ(logical->get_storage_column_name(FieldId(101)), "101");

    SegmentLoadInfo recovered(first);
    auto after_recovery = recovered.BindManifestFields(logical);
    EXPECT_EQ(after_recovery->get_storage_column_name(FieldId(101)), "103");
    auto next_groups =
        MakeExternalColumnGroups({{{"101", "103"}, {"next.parquet"}}});
    next_groups->front()
        ->files.front()
        .properties["milvus_table.field_id_mapping"] =
        R"({"101":"101","103":"103"})";
    SegmentLoadInfo next(MakeManifestProto(R"({"base_path":"target","ver":2})"),
                         logical);
    next.SetColumnGroupsForTesting(next_groups);
    next.InheritCachedColumnGroupsFrom(first);
    auto rebound = next.BindManifestFields(bound);
    EXPECT_EQ(rebound->get_storage_column_name(FieldId(101)), "101");
    EXPECT_EQ(bound->get_storage_column_name(FieldId(101)), "103");

    auto expanded = MakeSchemaWithFieldIds({101, 103, 104});
    expanded->set_external_source("s3://bucket/snapshot");
    expanded->set_external_spec(R"({"format":"milvus-table"})");
    auto before_refresh = first.BindManifestFields(LoadFieldsFor(expanded));
    EXPECT_FALSE(before_refresh->has_field(FieldId(104)));
    EXPECT_FALSE(before_refresh->ShouldPreload(FieldId(104)));
    EXPECT_EQ(before_refresh->get_field_ids(), bound->get_field_ids());
    EXPECT_THROW(before_refresh->get_storage_column_name(FieldId(104)),
                 SegcoreError);
    EXPECT_FALSE(recovered.BindManifestFields(LoadFieldsFor(expanded))
                     ->has_field(FieldId(104)));

    auto refreshed_groups =
        MakeExternalColumnGroups({{{"101", "103", "105"}, {"next.parquet"}}});
    refreshed_groups->front()
        ->files.front()
        .properties["milvus_table.field_id_mapping"] =
        R"({"101":"103","103":"101","104":"105"})";
    SegmentLoadInfo refreshed(
        MakeManifestProto(R"({"base_path":"target","ver":3})"),
        LoadFieldsFor(expanded));
    refreshed.SetColumnGroupsForTesting(refreshed_groups);
    auto after_refresh = refreshed.BindManifestFields(before_refresh);
    EXPECT_TRUE(after_refresh->has_field(FieldId(104)));
    EXPECT_TRUE(after_refresh->ShouldPreload(FieldId(104)));
    EXPECT_EQ(after_refresh->get_storage_column_name(FieldId(104)), "105");
    EXPECT_FALSE(before_refresh->has_field(FieldId(104)));
    EXPECT_EQ(bound->get_storage_column_name(FieldId(101)), "103");
}

TEST(SealedFieldLayoutTest, LegacyManifestKeepsAddedFieldsUnavailable) {
    auto schema = MakeSchemaWithFieldIds({101, 103, 104});
    schema->set_external_source("s3://bucket/snapshot");
    schema->set_external_spec(R"({"format":"milvus-table"})");
    auto logical = LoadFieldsFor(schema);
    SegmentLoadInfo info(MakeManifestProto(R"({"base_path":"target","ver":1})"),
                         logical);
    info.SetColumnGroupsForTesting(MakeExternalColumnGroups(
        {{{"101", "103", "0", "9223372036854775807"}, {"legacy.parquet"}}}));
    auto bound = info.BindManifestFields(logical);
    EXPECT_EQ(bound->get_storage_column_name(FieldId(101)), "101");
    EXPECT_TRUE(bound->has_field(FieldId(103)));
    EXPECT_FALSE(bound->has_field(FieldId(104)));
    EXPECT_FALSE(bound->ShouldPreload(FieldId(104)));
    EXPECT_THROW(bound->get_storage_column_name(FieldId(104)), SegcoreError);
    EXPECT_TRUE(logical->has_field(FieldId(104)));
    for (const auto& invalid :
         {"not-an-id", "01", "-1", "+101", "", "9223372036854775808"}) {
        SegmentLoadInfo malformed(
            MakeManifestProto(R"({"base_path":"target","ver":2})"), logical);
        malformed.SetColumnGroupsForTesting(
            MakeExternalColumnGroups({{{invalid}, {"legacy.parquet"}}}));
        try {
            (void)malformed.BindManifestFields(logical);
            FAIL() << "accepted invalid legacy field ID " << invalid;
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), DataFormatBroken);
        }
    }
}

TEST(SealedFieldLayoutTest, PrepareForLoadConvertsNewlyBoundFieldIndex) {
    auto schema = MakeSchemaWithFieldIds({101, 104});
    schema->set_external_source("s3://bucket/snapshot");
    schema->set_external_spec(R"({"format":"milvus-table"})");
    const FieldId added(104);
    auto logical = LoadFieldsFor(schema);
    SegmentLoadInfo previous(
        MakeManifestProto(R"({"base_path":"target","ver":1})"), logical);
    previous.SetColumnGroupsForTesting(
        MakeExternalColumnGroups({{{"101"}, {"old.parquet"}}}));
    auto previous_layout = previous.BindManifestFields(logical);
    ASSERT_FALSE(previous_layout->has_field(added));

    auto next_proto = MakeManifestProto(R"({"base_path":"target","ver":2})");
    SegmentLoadInfo cached(next_proto, logical);
    cached.SetColumnGroupsForTesting(
        MakeExternalColumnGroups({{{"101", "104"}, {"new.parquet"}}}));
    auto* index = next_proto.add_index_infos();
    index->set_fieldid(added.get());
    index->set_indexid(201);
    index->add_index_file_paths("index/201");
    auto* type = index->add_index_params();
    type->set_key(milvus::index::INDEX_TYPE);
    type->set_value(milvus::index::ASCENDING_SORT);

    auto [prepared, fields] =
        SegmentLoadInfo::PrepareForLoad(next_proto, previous_layout, cached);
    EXPECT_TRUE(fields->has_field(added));
    auto indexes = prepared.GetFieldIndexInfos(added);
    ASSERT_EQ(indexes.size(), 1);
    EXPECT_EQ(indexes.front().index_id, 201);
}

TEST(SealedFieldLayoutTest, NamedExternalColumnsDoNotUseLegacyIdentity) {
    auto schema = MakeSchemaWithFieldIds({101});
    schema->set_external_source("s3://bucket/data.parquet");
    schema->set_external_spec(R"({"format":"parquet"})");
    auto logical = LoadFieldsFor(schema);
    SegmentLoadInfo info(MakeManifestProto(R"({"base_path":"target","ver":1})"),
                         logical);
    info.SetColumnGroupsForTesting(
        MakeExternalColumnGroups({{{"named_column"}, {"data.parquet"}}}));
    auto bound = info.BindManifestFields(logical);
    EXPECT_EQ(bound->get_field_ids(), logical->get_field_ids());
}

TEST(SealedFieldLayoutTest, PartialScopePreservesColumnGroupLocalFormats) {
    auto schema = std::make_shared<Schema>();
    for (int64_t id : {101, 104}) {
        schema->AddField(FieldMeta(FieldName("field_" + std::to_string(id)),
                                   FieldId(id),
                                   DataType::INT64,
                                   false,
                                   std::nullopt,
                                   "",
                                   LOCAL_FORMAT_VORTEX));
    }
    auto partial =
        std::make_shared<const SealedFieldLayout>(schema, LoadScope({101}));
    EXPECT_TRUE(partial->IsVortexColumn("104"));
    EXPECT_FALSE(partial->has_field(FieldId(104)));
    auto external = std::make_shared<Schema>(*schema);
    external->set_external_source("s3://bucket/snapshot");
    external->set_external_spec(R"({"format":"milvus-table"})");
    auto external_partial =
        std::make_shared<const SealedFieldLayout>(external, LoadScope({101}));
    auto mapping = std::make_shared<MilvusTableFieldIdMapping>();
    mapping->physical_columns = {{101, "103"}, {104, "105"}};
    mapping->target_fields = {{"103", 101}, {"105", 104}};
    auto bound = external_partial->WithManifestMapping(mapping);
    EXPECT_TRUE(bound->IsVortexColumn("105"));
    EXPECT_FALSE(bound->has_field(FieldId(104)));
    auto projected = std::make_shared<MilvusTableFieldIdMapping>();
    projected->physical_columns = {{101, "103"}};
    projected->target_fields = {{"103", 101}};
    EXPECT_NO_THROW(external_partial->WithManifestMapping(projected));
}

TEST_F(SegmentLoadInfoTest, ConstructSkipsIndexInfoForDroppedField) {
    proto::segcore::SegmentLoadInfo p;
    p.set_segmentid(100);
    p.set_num_of_rows(1000);
    auto* index_info = p.add_index_infos();
    index_info->set_fieldid(102);
    index_info->set_indexid(1002);
    index_info->add_index_file_paths("/path/to/stale_index");
    auto* index_param = index_info->add_index_params();
    index_param->set_key("index_type");
    index_param->set_value(milvus::index::INVERTED_INDEX_TYPE);

    SegmentLoadInfo info(p, MakeSchemaWithFieldIds({100, 101}));

    EXPECT_FALSE(info.HasIndexInfo(FieldId(102)));
    EXPECT_TRUE(info.GetIndexedFieldIds().empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffSkipsNewBinlogForDroppedField) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* stale_binlog = new_proto.add_binlog_paths();
    stale_binlog->set_fieldid(102);
    auto* log = stale_binlog->add_binlogs();
    log->set_log_path("/path/to/stale_binlog");
    log->set_entries_num(1000);

    auto latest_schema = MakeSchemaWithFieldIds({100, 101});
    SegmentLoadInfo current_info(current_proto, latest_schema);
    SegmentLoadInfo new_info(new_proto, latest_schema);
    auto diff =
        current_info.ComputeDiff(new_info, LoadFieldsFor(latest_schema));

    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffFiltersDroppedChildFromMixedBinlogGroup) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* mixed_binlog = new_proto.add_binlog_paths();
    mixed_binlog->set_fieldid(104);
    mixed_binlog->add_child_fields(105);
    mixed_binlog->add_child_fields(106);
    auto* log = mixed_binlog->add_binlogs();
    log->set_log_path("/path/to/mixed_binlog");
    log->set_entries_num(1000);

    auto latest_schema = MakeSchemaWithFieldIds({100, 105});
    SegmentLoadInfo current_info(current_proto, latest_schema);
    SegmentLoadInfo new_info(new_proto, latest_schema);
    auto diff =
        current_info.ComputeDiff(new_info, LoadFieldsFor(latest_schema));

    ASSERT_EQ(diff.binlogs_to_load.size(), 1);
    ASSERT_EQ(diff.binlogs_to_load[0].first.size(), 1);
    EXPECT_EQ(diff.binlogs_to_load[0].first[0].get(), 105);
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffSkipsNewManifestColumnForDroppedField) {
    auto latest_schema = MakeSchemaWithFieldIds({100, 101});
    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"),
                                 latest_schema);
    current_info.SetColumnGroupsForTesting(MakeColumnGroups({}));
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/new"), latest_schema);
    new_info.SetColumnGroupsForTesting(
        MakeColumnGroups({{{102}, {"/path/to/stale.parquet"}}}));

    auto diff =
        current_info.ComputeDiff(new_info, LoadFieldsFor(latest_schema));

    EXPECT_TRUE(diff.column_groups_to_load.empty());
    EXPECT_TRUE(diff.column_groups_to_replace.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyload.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyreplace.empty());
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDropsManifestFieldRemovedFromSchema) {
    auto current_schema = MakeSchemaWithFieldIds({100, 102});
    auto latest_schema = MakeSchemaWithFieldIds({100});
    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"),
                                 current_schema);
    current_info.SetColumnGroupsForTesting(
        MakeColumnGroups({{{102}, {"/path/to/old.parquet"}}}));
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/new"), latest_schema);
    new_info.SetColumnGroupsForTesting(
        MakeColumnGroups({{{102}, {"/path/to/stale.parquet"}}}));

    auto diff =
        current_info.ComputeDiff(new_info, LoadFieldsFor(latest_schema));

    EXPECT_TRUE(diff.field_data_to_drop.count(FieldId(102)) > 0);
    EXPECT_TRUE(diff.column_groups_to_load.empty());
    EXPECT_TRUE(diff.column_groups_to_replace.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyload.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyreplace.empty());
}

TEST_F(SegmentLoadInfoTest, SchemaReopenLoadsNewFieldWithBinlog) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* current_binlog = current_proto.add_binlog_paths();
    current_binlog->set_fieldid(100);
    auto* current_log = current_binlog->add_binlogs();
    current_log->set_log_path("/path/to/pk");
    current_log->set_entries_num(1000);

    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    auto* field_binlog = new_proto.add_binlog_paths();
    field_binlog->set_fieldid(101);
    auto* field_log = field_binlog->add_binlogs();
    field_log->set_log_path("/path/to/field101");
    field_log->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, MakeSchemaWithFieldIds({100}));
    SegmentLoadInfo new_info(new_proto, MakeSchemaWithFieldIds({100, 101}));
    auto diff = current_info.ComputeDiff(
        new_info, LoadFieldsFor(MakeSchemaWithFieldIds({100, 101})));

    bool found_load = false;
    for (const auto& [field_ids, binlog] : diff.binlogs_to_load) {
        (void)binlog;
        for (auto field_id : field_ids) {
            found_load = found_load || field_id == FieldId(101);
        }
    }
    EXPECT_TRUE(found_load);
    for (auto field_id : diff.fields_to_fill_default) {
        EXPECT_NE(field_id, FieldId(101));
    }
}

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFieldsUsesNewSchema) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* current_binlog = current_proto.add_binlog_paths();
    current_binlog->set_fieldid(100);
    auto* current_log = current_binlog->add_binlogs();
    current_log->set_log_path("/path/to/pk");
    current_log->set_entries_num(1000);

    proto::segcore::SegmentLoadInfo new_proto = current_proto;

    SegmentLoadInfo current_info(current_proto, MakeSchemaWithFieldIds({100}));
    SegmentLoadInfo new_info(new_proto, MakeSchemaWithFieldIds({100, 101}));
    auto diff = current_info.ComputeDiff(
        new_info, LoadFieldsFor(MakeSchemaWithFieldIds({100, 101})));

    EXPECT_EQ(diff.fields_to_fill_default.size(), 1);
    EXPECT_EQ(diff.fields_to_fill_default[0].get(), 101);
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffDropsResourcesForFieldRemovedFromSchema) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* index_info = current_proto.add_index_infos();
    index_info->set_fieldid(102);
    index_info->set_indexid(1002);
    index_info->add_index_file_paths("/path/to/stale_index");
    auto* index_param = index_info->add_index_params();
    index_param->set_key("index_type");
    index_param->set_value(milvus::index::INVERTED_INDEX_TYPE);
    auto* binlog = current_proto.add_binlog_paths();
    binlog->set_fieldid(102);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/stale_binlog");
    log->set_entries_num(1000);

    proto::segcore::SegmentLoadInfo new_proto = current_proto;
    SegmentLoadInfo current_info(current_proto,
                                 MakeSchemaWithFieldIds({100, 102}));
    SegmentLoadInfo new_info(new_proto, MakeSchemaWithFieldIds({100}));
    auto diff = current_info.ComputeDiff(
        new_info, LoadFieldsFor(MakeSchemaWithFieldIds({100})));

    EXPECT_TRUE(diff.indexes_to_drop.count(FieldId(102)) > 0);
    EXPECT_TRUE(diff.field_data_to_drop.count(FieldId(102)) > 0);
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_load.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffExternalManifestWithNewIndexDoesNotParseColumnNames) {
    schema_->set_external_source("s3://external-bucket/table");

    auto cgs = MakeExternalColumnGroups(
        {{{"id"}, {"/external/id.parquet"}},
         {{"vector", "tenant"}, {"/external/data.parquet"}}});

    auto current_proto = MakeManifestProto("/manifest/v1");
    SegmentLoadInfo current_info(current_proto, schema_);
    current_info.SetColumnGroupsForTesting(cgs);

    auto new_proto = MakeManifestProto("/manifest/v1");
    auto* index_info = new_proto.add_index_infos();
    index_info->set_fieldid(101);
    index_info->set_indexid(2001);
    index_info->set_buildid(3001);
    index_info->set_index_version(1);
    index_info->add_index_file_paths("/path/to/index");
    auto* index_param = index_info->add_index_params();
    index_param->set_key("index_type");
    index_param->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);

    SegmentLoadInfo new_info(new_proto, schema_);
    new_info.SetColumnGroupsForTesting(cgs);

    LoadDiff diff;
    EXPECT_NO_THROW(
        { diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_)); });
    ASSERT_EQ(diff.indexes_to_load.size(), 1);
    EXPECT_TRUE(diff.indexes_to_load.count(FieldId(101)) > 0);
    EXPECT_FALSE(diff.load_external_manifest);
    EXPECT_TRUE(diff.column_groups_to_load.empty());
    EXPECT_TRUE(diff.column_groups_to_replace.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyload.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyreplace.empty());
}

TEST_F(SegmentLoadInfoTest, HasManifestColumnUsesManifestColumnNames) {
    schema_->set_external_source("s3://external-bucket/table");

    SegmentLoadInfo info(MakeManifestProto("/manifest/v1"), schema_);
    info.SetColumnGroupsForTesting(MakeExternalColumnGroups(
        {{{"id"}, {"/external/id.parquet"}},
         {{"vector", "tenant"}, {"/external/data.parquet"}}}));

    EXPECT_TRUE(info.HasManifestColumn("id"));
    EXPECT_TRUE(info.HasManifestColumn("vector"));
    EXPECT_TRUE(info.HasManifestColumn("tenant"));
    EXPECT_FALSE(info.HasManifestColumn("missing"));
    EXPECT_FALSE(info.HasManifestColumn("101"));
}

TEST_F(SegmentLoadInfoTest, MilvusTableMissingStructColumnsDoNotFillDefaults) {
    proto::schema::CollectionSchema pb;
    pb.set_external_source("s3://bucket/snapshot");
    pb.set_external_spec(R"({"format":"milvus-table"})");
    auto* pk = pb.add_fields();
    pk->set_fieldid(100);
    pk->set_name("id");
    pk->set_data_type(proto::schema::Int64);
    pk->set_is_primary_key(true);
    pk->set_external_field("id");
    auto* parent = pb.add_struct_array_fields();
    parent->set_fieldid(101);
    parent->set_name("clips");
    parent->set_nullable(true);
    auto* capacity = parent->add_type_params();
    capacity->set_key("max_capacity");
    capacity->set_value("4");
    for (int64_t id : {102, 103}) {
        auto* child = parent->add_fields();
        child->set_fieldid(id);
        child->set_name(id == 102 ? "clips[base]" : "clips[note]");
        child->set_external_field(child->name());
        child->set_data_type(proto::schema::Array);
        child->set_element_type(proto::schema::Int64);
        child->set_nullable(true);
        child->set_element_nullable(id == 103);
        *child->add_type_params() = *capacity;
    }
    auto schema = Schema::ParseFrom(pb);
    for (const bool has_sibling : {false, true}) {
        SCOPED_TRACE(has_sibling);
        auto groups =
            MakeExternalColumnGroups({{{"100"}, {"/external/id.parquet"}}});
        if (has_sibling) {
            auto sibling = MakeExternalColumnGroups(
                {{{"102"}, {"/external/base.parquet"}}});
            groups->push_back(sibling->at(0));
        }
        auto load_proto = MakeManifestProto("/manifest/v1");
        auto* fake = load_proto.add_binlog_paths();
        fake->set_fieldid(100);
        for (auto id : {100, 102, 103}) {
            fake->add_child_fields(id);
        }
        SegmentLoadInfo info(load_proto, schema);
        info.SetColumnGroupsForTesting(groups);
        const auto diff = info.GetLoadDiff(LoadFieldsFor(schema));
        const std::set<FieldId> filled(diff.fields_to_fill_default.begin(),
                                       diff.fields_to_fill_default.end());
        const std::set<FieldId> expected;
        EXPECT_TRUE(filled.empty());
        EXPECT_TRUE(diff.load_external_manifest);
        SegmentLoadInfo copied(info);
        EXPECT_EQ(copied.GetDefaultFilledFieldsForNewInfo(info), expected);
        auto repeated = copied.ComputeDiff(info, LoadFieldsFor(schema));
        EXPECT_TRUE(repeated.fields_to_fill_default.empty());
        auto schema_copy = std::make_shared<Schema>(*schema);
        Schema assigned;
        assigned = *schema;
        ASSERT_TRUE(schema_copy->GetStructFieldId("clips").has_value());
        EXPECT_EQ(schema_copy->GetStructFieldId("clips").value(), FieldId(101));
        ASSERT_TRUE(assigned.GetStructFieldId("clips").has_value());
        EXPECT_EQ(assigned.GetStructFieldId("clips").value(), FieldId(101));
        // A later physical column does not change the strict external policy.
        auto newer =
            MakeExternalColumnGroups({{{"104"}, {"/external/newer.parquet"}}});
        groups->push_back(newer->at(0));
        SegmentLoadInfo corrupt(load_proto, schema);
        corrupt.SetColumnGroupsForTesting(groups);
        EXPECT_TRUE(corrupt.GetLoadDiff(LoadFieldsFor(schema))
                        .fields_to_fill_default.empty());
    }
}

TEST_F(SegmentLoadInfoTest, CachedManifestColumnsCanBeInherited) {
    schema_->set_external_source("s3://external-bucket/table");

    SegmentLoadInfo current(MakeManifestProto("/manifest/v1"), schema_);
    current.SetColumnGroupsForTesting(MakeExternalColumnGroups(
        {{{"id"}, {"/external/id.parquet"}},
         {{"vector", "tenant"}, {"/external/data.parquet"}}}));

    SegmentLoadInfo next(current.GetProto(), schema_);
    next.InheritCachedColumnGroupsFrom(current);

    EXPECT_TRUE(next.HasManifestColumn("id"));
    EXPECT_TRUE(next.HasManifestColumn("vector"));
    EXPECT_TRUE(next.HasManifestColumn("tenant"));
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffExternalManifestUpdateReloadsExternalManifest) {
    schema_->set_external_source("s3://external-bucket/table");

    auto current_cgs = MakeExternalColumnGroups(
        {{{"id"}, {"/external/id_v1.parquet"}},
         {{"vector", "tenant"}, {"/external/data_v1.parquet"}}});
    auto new_cgs = MakeExternalColumnGroups(
        {{{"id"}, {"/external/id_v2.parquet"}},
         {{"vector", "tenant"}, {"/external/data_v2.parquet"}}});

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/v1"), schema_);
    current_info.SetColumnGroupsForTesting(current_cgs);
    current_info.SetFieldFilledWithDefault(FieldId(101));
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/v2"), schema_);
    new_info.SetColumnGroupsForTesting(new_cgs);

    LoadDiff diff;
    EXPECT_NO_THROW(
        { diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_)); });
    EXPECT_TRUE(diff.manifest_updated);
    EXPECT_EQ(diff.new_manifest_path, "/manifest/v2");
    EXPECT_TRUE(diff.load_external_manifest);
    EXPECT_TRUE(diff.column_groups_to_load.empty());
    EXPECT_TRUE(diff.column_groups_to_replace.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyload.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyreplace.empty());

    std::set<FieldId> default_fields;
    EXPECT_NO_THROW({
        default_fields =
            current_info.GetDefaultFilledFieldsForNewInfo(new_info);
    });
    EXPECT_TRUE(default_fields.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffColumnGroupSameIndexDifferentFilesTriggersReplace) {
    // Two column groups with identical shape {105,106} at index 0, but the
    // new manifest points at different parquet files. The pk (100) is in
    // its own group at index 1 so it stays untouched.
    auto current_cgs =
        MakeColumnGroups({{{100}, {"/pk/file_A.parquet"}},
                          {{105, 106}, {"/user/file_A.parquet"}}});
    auto new_cgs = MakeColumnGroups({{{100}, {"/pk/file_A.parquet"}},
                                     {{105, 106}, {"/user/file_B.parquet"}}});

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"), schema_);
    current_info.SetColumnGroupsForTesting(current_cgs);
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/new"), schema_);
    new_info.SetColumnGroupsForTesting(new_cgs);

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.manifest_updated);
    // User fields (105, 106) at the unchanged index 1 must be replaced
    // since the underlying parquet file changed.
    bool saw_user_group = false;
    for (const auto& action : diff.column_groups_to_replace) {
        if (action.group_id == 1) {
            saw_user_group = true;
            std::set<int64_t> ids;
            for (auto f : action.field_ids) {
                ids.insert(f.get());
            }
            EXPECT_EQ(ids, (std::set<int64_t>{105, 106}));
        }
    }
    EXPECT_TRUE(saw_user_group);
    // PK group (index 0) had identical files; no replace entry for it.
    for (const auto& action : diff.column_groups_to_replace) {
        EXPECT_NE(action.group_id, 0);
    }
    EXPECT_TRUE(diff.column_groups_to_load.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffColumnGroupSameIndexIdenticalFilesNoReplace) {
    auto cgs = MakeColumnGroups(
        {{{100}, {"/pk/file.parquet"}}, {{105, 106}, {"/user/file.parquet"}}});

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/v1"), schema_);
    current_info.SetColumnGroupsForTesting(cgs);
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/v1"), schema_);
    new_info.SetColumnGroupsForTesting(cgs);

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_FALSE(diff.manifest_updated);
    EXPECT_TRUE(diff.column_groups_to_load.empty());
    EXPECT_TRUE(diff.column_groups_to_replace.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyload.empty());
    EXPECT_TRUE(diff.column_groups_to_lazyreplace.empty());
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffColumnGroupSameIndexDifferentFileCountTriggersReplace) {
    auto current_cgs = MakeColumnGroups(
        {{{100}, {"/pk/file.parquet"}}, {{105, 106}, {"/user/a.parquet"}}});
    auto new_cgs = MakeColumnGroups(
        {{{100}, {"/pk/file.parquet"}},
         {{105, 106}, {"/user/a.parquet", "/user/b.parquet"}}});

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"), schema_);
    current_info.SetColumnGroupsForTesting(current_cgs);
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/new"), schema_);
    new_info.SetColumnGroupsForTesting(new_cgs);

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    bool saw_user_group = false;
    for (const auto& action : diff.column_groups_to_replace) {
        if (action.group_id == 1) {
            saw_user_group = true;
            std::set<int64_t> ids;
            for (auto f : action.field_ids) {
                ids.insert(f.get());
            }
            EXPECT_EQ(ids, (std::set<int64_t>{105, 106}));
        }
    }
    EXPECT_TRUE(saw_user_group);
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffColumnGroupMovedFieldNotDoubleEmittedWithFilesChanged) {
    // Current: field 106 lives at column-group index 0 (alongside 105).
    // New: field 106 moves to a new column-group index 2, and the files
    //      at index 0 also differ. 106 must appear exactly once in the
    //      diff — as a "moved" entry under group 2, not also under 0.
    auto current_cgs =
        MakeColumnGroups({{{100}, {"/pk/file.parquet"}},
                          {{105, 106}, {"/user/file_A.parquet"}}});
    auto new_cgs = MakeColumnGroups({{{100}, {"/pk/file.parquet"}},
                                     {{105}, {"/user/file_B.parquet"}},
                                     {{106}, {"/moved/file.parquet"}}});

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"), schema_);
    current_info.SetColumnGroupsForTesting(current_cgs);
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/new"), schema_);
    new_info.SetColumnGroupsForTesting(new_cgs);

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    int emissions_for_106 = 0;
    for (const auto& action : diff.column_groups_to_replace) {
        for (auto f : action.field_ids) {
            if (f.get() == 106) {
                emissions_for_106++;
            }
        }
    }
    for (const auto& action : diff.column_groups_to_lazyreplace) {
        for (auto f : action.field_ids) {
            if (f.get() == 106) {
                emissions_for_106++;
            }
        }
    }
    for (const auto& action : diff.column_groups_to_load) {
        for (auto f : action.field_ids) {
            if (f.get() == 106) {
                emissions_for_106++;
            }
        }
    }
    EXPECT_EQ(emissions_for_106, 1);
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffColumnGroupSamePathDifferentRowRangeTriggersReplace) {
    // Same file path on both sides, but the row range (start_index /
    // end_index) differs — e.g. compaction re-slices a packed file.
    // path-only comparison would miss this and leave stale cache.
    auto make_cgs = [](int64_t start, int64_t end) {
        auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>();
        auto pk_cg = std::make_shared<milvus_storage::api::ColumnGroup>();
        pk_cg->format = "parquet";
        pk_cg->columns.push_back("100");
        milvus_storage::api::ColumnGroupFile pk_file;
        pk_file.path = "/pk/file.parquet";
        pk_file.start_index = 0;
        pk_file.end_index = 0;
        pk_cg->files.push_back(std::move(pk_file));
        cgs->push_back(std::move(pk_cg));

        auto user_cg = std::make_shared<milvus_storage::api::ColumnGroup>();
        user_cg->format = "parquet";
        user_cg->columns.push_back("105");
        user_cg->columns.push_back("106");
        milvus_storage::api::ColumnGroupFile user_file;
        user_file.path = "/user/packed.parquet";
        user_file.start_index = start;
        user_file.end_index = end;
        user_cg->files.push_back(std::move(user_file));
        cgs->push_back(std::move(user_cg));
        return cgs;
    };

    auto current_cgs = make_cgs(0, 500);
    auto new_cgs = make_cgs(500, 1000);

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"), schema_);
    current_info.SetColumnGroupsForTesting(current_cgs);
    SegmentLoadInfo new_info(MakeManifestProto("/manifest/new"), schema_);
    new_info.SetColumnGroupsForTesting(new_cgs);

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    bool saw_user_group = false;
    for (const auto& action : diff.column_groups_to_replace) {
        std::set<int64_t> ids;
        for (auto f : action.field_ids) {
            ids.insert(f.get());
        }
        if (ids == std::set<int64_t>{105, 106}) {
            saw_user_group = true;
        }
    }
    EXPECT_TRUE(saw_user_group);
    EXPECT_TRUE(diff.column_groups_to_load.empty());
}

// ==================== Drop Field Tests ====================
// These tests verify that ComputeDiff correctly handles fields that exist
// in the old schema but have been dropped from the new schema.

TEST_F(SegmentLoadInfoTest, ComputeDiffDefaultFieldsDroppedField) {
    // Bug: ComputeDiffDefaultFields iterates schema_->get_fields() (old schema)
    // which still includes the dropped field. If the field has no data source
    // in either old or new, it gets added to fields_to_fill_default.
    //
    // Setup: old schema has field 110 (extra_field3). New schema drops it.
    // Old_info has no data for field 110 (never loaded).
    // Expected: field 110 should NOT appear in fields_to_fill_default.

    auto new_schema = std::make_shared<Schema>();
    new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    new_schema->AddDebugField("json_field", DataType::JSON);
    new_schema->AddDebugField("bm25_field", DataType::JSON);
    new_schema->AddDebugField("group_field", DataType::INT64);
    new_schema->AddDebugField("child_field1", DataType::FLOAT);
    new_schema->AddDebugField("child_field2", DataType::FLOAT);
    new_schema->AddDebugField("child_field3", DataType::FLOAT);
    new_schema->AddDebugField("extra_field1", DataType::INT64);
    new_schema->AddDebugField("extra_field2", DataType::FLOAT);
    // field 110 (extra_field3) intentionally NOT added — it is dropped
    new_schema->set_primary_field_id(FieldId(100));

    // Current: only has pk binlog, all other fields were default-filled
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* binlog = current_proto.add_binlog_paths();
    binlog->set_fieldid(100);
    auto* log = binlog->add_binlogs();
    log->set_log_path("/path/to/pk_binlog");
    log->set_entries_num(1000);

    // New: same, no data for field 110
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog = new_proto.add_binlog_paths();
    new_binlog->set_fieldid(100);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/pk_binlog");
    new_log->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);  // old schema has 110
    SegmentLoadInfo new_info(new_proto, new_schema);       // new schema no 110
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(new_schema));

    // Field 110 is dropped — it should NOT be in fields_to_fill_default
    for (const auto& fid : diff.fields_to_fill_default) {
        EXPECT_NE(fid.get(), 110)
            << "Dropped field 110 should not be in fields_to_fill_default";
    }
}

TEST_F(SegmentLoadInfoTest, ComputeDiffTextIndexesDroppedField) {
    // Bug: ComputeDiffTextIndexes iterates schema_->get_fields() (old schema)
    // and checks enable_match(). If the dropped field had enable_match, it
    // gets added to text_indexes_to_create.
    //
    // Setup: old schema has text_field (102) with enable_match=true.
    // New schema drops field 102.
    // Expected: field 102 should NOT appear in text_indexes_to_create.

    auto old_schema = CreateSchemaWithTextMatchField();
    // 100=pk, 101=vec, 102=text_field(enable_match), 103=plain_varchar

    // New schema: drops field 102 (text_field)
    auto new_schema = std::make_shared<Schema>();
    new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    // Skip field 102 (dropped)
    new_schema->AddDebugField("plain_varchar", DataType::VARCHAR);
    new_schema->set_primary_field_id(FieldId(100));

    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);

    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);

    SegmentLoadInfo current_info(current_proto, old_schema);
    SegmentLoadInfo new_info(new_proto, new_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(new_schema));

    // Field 102 is dropped — it should NOT be in text_indexes_to_create
    EXPECT_TRUE(diff.text_indexes_to_create.count(FieldId(102)) == 0)
        << "Dropped field 102 should not be in text_indexes_to_create";
}

// NOTE: ComputeDiffIndexes also has a schema filter for dropped fields, but
// it cannot be unit-tested because BuildCache() requires schema to contain all
// fields referenced by index_infos in the proto (it accesses schema[field_id]).
// The filter serves as defense-in-depth; Go layer filters dropped-field indexes
// before constructing the proto.

TEST_F(SegmentLoadInfoTest, ComputeDiffBinlogsDroppedField) {
    // Verify that ComputeDiffBinlogs skips binlogs for dropped fields.
    //
    // Setup: new_info has binlog for field 102 (legacy format).
    // New schema drops field 102.
    // The binlog should NOT appear in binlogs_to_load.

    auto new_schema = std::make_shared<Schema>();
    new_schema->AddDebugField("pk", DataType::INT64);
    new_schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    // field 102 (json_field) intentionally NOT added — dropped
    new_schema->set_primary_field_id(FieldId(100));

    // Current: binlog for field 101 only
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur_binlog = current_proto.add_binlog_paths();
    cur_binlog->set_fieldid(101);
    auto* cur_log = cur_binlog->add_binlogs();
    cur_log->set_log_path("/path/to/binlog_101");
    cur_log->set_entries_num(1000);

    // New: binlogs for fields 101 and 102 (legacy format)
    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    auto* new_binlog1 = new_proto.add_binlog_paths();
    new_binlog1->set_fieldid(101);
    auto* new_log1 = new_binlog1->add_binlogs();
    new_log1->set_log_path("/path/to/binlog_101");
    new_log1->set_entries_num(1000);
    auto* new_binlog2 = new_proto.add_binlog_paths();
    new_binlog2->set_fieldid(102);
    auto* new_log2 = new_binlog2->add_binlogs();
    new_log2->set_log_path("/path/to/binlog_102");
    new_log2->set_entries_num(1000);

    SegmentLoadInfo current_info(current_proto, schema_);
    SegmentLoadInfo new_info(new_proto, new_schema);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(new_schema));

    // Field 102 is dropped — should NOT appear in binlogs_to_load
    for (const auto& [field_ids, binlog] : diff.binlogs_to_load) {
        for (const auto& fid : field_ids) {
            EXPECT_NE(fid.get(), 102)
                << "Dropped field 102 should not be in binlogs_to_load";
        }
    }
    // Field 102 should be in field_data_to_drop (was filtered from new)
    // but since it wasn't in current either, it won't be there.
    // Just verify no crash and dropped field is excluded from load.
}

// NOTE: ComputeDiffColumnGroups also has a schema filter for dropped fields,
// but it cannot be unit-tested because GetColumnGroups() requires Loon FFI
// (real manifest file access). The filter uses the same pattern
// (new_info.schema_->has_field()) as ComputeDiffBinlogs tested above.

// ==================== storage-v3 raw-index skip (vector-only) ================
// Regression tests for the DiskANN double-footprint fix (PR #51541): on
// storage-v3 the skip is restricted to VECTOR fields — a vector index
// (IVF_FLAT / DiskANN / HNSW-with-raw) reconstructs the raw vector at retrieve
// (get_vector), so its raw column is dropped. Scalar / JSON / ARRAY raw columns
// always stay resident (their index-read paths do not cover every consumer).
// The vector skip + retrieve-from-index correctness is exercised end-to-end by
// the storage-v3 e2e / go-sdk suites; these unit tests pin the LoadDiff
// classification, in particular that scalars are NOT skipped.
// CanUseIndexRawDataForField additionally excludes JSON/ARRAY at the source.

namespace {

// True if `field_id` appears in any (group_index, fields) entry.
bool
ColumnGroupFieldPresent(const std::vector<ColumnGroupLoadAction>& groups,
                        int64_t field_id) {
    for (const auto& action : groups) {
        for (const auto& f : action.field_ids) {
            if (f.get() == field_id) {
                return true;
            }
        }
    }
    return false;
}

TEST(SealedFieldLayoutTest, RegroupingCanChangeBackendWithoutChangingFiles) {
    for (bool both_vortex : {false, true}) {
        auto schema = MakeSchemaWithFieldIds({100});
        for (int64_t id : {105, 106}) {
            schema->AddField(FieldMeta(FieldName("field_" + std::to_string(id)),
                                       FieldId(id),
                                       DataType::INT64,
                                       false,
                                       std::nullopt,
                                       "",
                                       id == 105 || both_vortex
                                           ? LOCAL_FORMAT_VORTEX
                                           : LOCAL_FORMAT_RAW));
        }
        const auto fields = LoadFieldsFor(schema);
        auto mixed = MakeColumnGroups({{{105, 106}, {"/shared"}}});
        auto split =
            MakeColumnGroups({{{106}, {"/shared"}}, {{105}, {"/shared"}}});
        mixed->front()->format = "vortex";
        for (const auto& group : *split) {
            group->format = "vortex";
        }
        SegmentLoadInfo before(MakeManifestProto("/manifest/old"), fields);
        SegmentLoadInfo after(MakeManifestProto("/manifest/new"), fields);
        before.SetColumnGroupsForTesting(mixed);
        after.SetColumnGroupsForTesting(split);
        auto reversed = MakeColumnGroups({{{106, 105}, {"/shared"}}});
        reversed->front()->format = "vortex";
        SegmentLoadInfo reordered(MakeManifestProto("/manifest/reordered"),
                                  fields);
        reordered.SetColumnGroupsForTesting(reversed);
        const auto unchanged = before.ComputeDiff(reordered, fields);
        EXPECT_TRUE(unchanged.column_groups_to_load.empty());
        EXPECT_TRUE(unchanged.column_groups_to_lazyload.empty());
        // Only Vortex revalidates a newly declared file size. A missing
        // size on the next revision must not invalidate a known backing.
        reversed->front()->files.front().Set(
            milvus_storage::api::kPropertyFileSize, uint64_t{4096});
        const auto declared = before.ComputeDiff(reordered, fields);
        EXPECT_EQ(
            ColumnGroupFieldPresent(declared.column_groups_to_replace, 105) ||
                ColumnGroupFieldPresent(declared.column_groups_to_lazyreplace,
                                        105),
            both_vortex);
        const auto absent = reordered.ComputeDiff(before, fields);
        EXPECT_TRUE(absent.column_groups_to_replace.empty());
        EXPECT_TRUE(absent.column_groups_to_lazyreplace.empty());
        for (const auto& diff : {before.ComputeDiff(after, fields),
                                 after.ComputeDiff(before, fields)}) {
            EXPECT_TRUE(
                ColumnGroupFieldPresent(diff.column_groups_to_load, 105) ||
                ColumnGroupFieldPresent(diff.column_groups_to_lazyload, 105));
            EXPECT_EQ(
                ColumnGroupFieldPresent(diff.column_groups_to_load, 106) ||
                    ColumnGroupFieldPresent(diff.column_groups_to_lazyload,
                                            106),
                both_vortex);
        }
    }
}

// Attach a scalar index (index_type) to a field so BuildCache populates
// field_index_has_raw_data_ (ASCENDING_SORT/STL_SORT => has raw data,
// INVERTED => no raw data).
void
AddScalarIndex(proto::segcore::SegmentLoadInfo& proto,
               int64_t field_id,
               int64_t index_id,
               const std::string& index_type) {
    auto* idx = proto.add_index_infos();
    idx->set_fieldid(field_id);
    idx->set_indexid(index_id);
    idx->add_index_file_paths("/idx/" + std::to_string(field_id));
    auto* param = idx->add_index_params();
    param->set_key("index_type");
    param->set_value(index_type);
}

SealedFieldLayoutPtr
ScalarBackfillFields(FieldId added) {
    auto schema = MakeSchemaWithFieldIds({100});
    DefaultValueType value;
    value.set_long_data(7);
    schema->AddField(FieldName("added"), added, DataType::INT64, true, value);
    return LoadFieldsFor(schema);
}

}  // namespace

TEST(SealedFieldLayoutTest, VortexIndexCoverageChangesGroupWarmup) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    config.set_prefer_field_data_when_index_has_raw_data(false);
    auto schema = MakeSchemaWithFieldIds({100});
    for (int64_t id : {105, 106}) {
        schema->AddField(FieldMeta(FieldName("f" + std::to_string(id)),
                                   FieldId(id),
                                   DataType::INT64,
                                   false,
                                   std::nullopt,
                                   "",
                                   LOCAL_FORMAT_VORTEX));
    }
    auto groups = MakeColumnGroups({{{105, 106}, {"/shared"}}});
    groups->front()->format = "vortex";
    auto target = MakeManifestProto("/manifest");
    AddScalarIndex(target, 105, 6001, milvus::index::ASCENDING_SORT);
    for (bool eager_sibling : {false, true}) {
        const auto fields = std::make_shared<const SealedFieldLayout>(
            schema,
            eager_sibling ? LoadScope({105, 106}, {105, 106})
                          : LoadScope({105, 106}, {105}));
        SegmentLoadInfo before(MakeManifestProto("/manifest"), fields);
        SegmentLoadInfo after(target, fields);
        before.SetColumnGroupsForTesting(groups);
        after.SetColumnGroupsForTesting(groups);
        ASSERT_TRUE(after.FieldIndexHasRawData(FieldId(105)));
        LoadDiffInputState existing;
        existing.stored_fields = {FieldId(105), FieldId(106)};
        existing.raw_ready_fields = existing.stored_fields;
        const auto diff = before.ComputeDiffFromState(after, fields, existing);
        EXPECT_TRUE(diff.column_groups_to_load.empty());
        EXPECT_EQ(ColumnGroupFieldPresent(diff.column_groups_to_lazyload, 105),
                  !eager_sibling);
        EXPECT_TRUE(diff.column_groups_to_replace.empty());
        EXPECT_TRUE(diff.column_groups_to_lazyreplace.empty());
        EXPECT_TRUE(diff.field_data_to_drop.empty());
    }
}

TEST_F(SegmentLoadInfoTest, ManifestDefaultSurvivesScalarIndexUntilBackfill) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    const FieldId added(103);
    const auto fields = ScalarBackfillFields(added);
    auto proto = MakeManifestProto("/manifest/v1");
    proto.set_storageversion(STORAGE_V3);
    auto groups = MakeColumnGroups({{{100}, {"/pk"}}});
    SegmentLoadInfo current(proto, fields);
    current.SetColumnGroupsForTesting(groups);
    ASSERT_EQ(current.GetLoadDiff(fields).fields_to_fill_default,
              std::vector<FieldId>{added});
    current.SetFieldFilledWithDefault(added);

    AddScalarIndex(proto, added.get(), 6001, milvus::index::ASCENDING_SORT);
    SegmentLoadInfo indexed(proto, fields);
    indexed.SetColumnGroupsForTesting(groups);
    ASSERT_TRUE(indexed.FieldIndexHasRawData(added));
    const auto add = current.ComputeDiff(indexed, fields);
    EXPECT_TRUE(add.indexes_to_load.contains(added));
    EXPECT_TRUE(add.field_data_to_drop.empty());
    EXPECT_TRUE(add.fields_to_fill_default.empty());
    indexed.SetFieldsFilledWithDefault(
        current.GetDefaultFilledFieldsForNewInfo(indexed));
    ASSERT_TRUE(indexed.IsFieldFilledWithDefault(added));

    proto.set_manifest_path("/manifest/v2");
    SegmentLoadInfo backfilled(proto, fields);
    backfilled.SetColumnGroupsForTesting(
        MakeColumnGroups({{{100}, {"/pk"}}, {{103}, {"/backfill"}}}));
    for (bool eager : {false, true}) {
        SCOPED_TRACE(eager);
        config.set_prefer_field_data_when_index_has_raw_data(eager);
        const auto diff = indexed.ComputeDiff(backfilled, fields);
        EXPECT_TRUE(diff.column_groups_to_load.empty());
        EXPECT_TRUE(diff.column_groups_to_lazyload.empty());
        EXPECT_TRUE(eager ? diff.column_groups_to_lazyreplace.empty()
                          : diff.column_groups_to_replace.empty());
        const auto& actions = eager ? diff.column_groups_to_replace
                                    : diff.column_groups_to_lazyreplace;
        ASSERT_EQ(actions.size(), 1u);
        EXPECT_EQ(actions.front().group_id, 1);
        EXPECT_EQ(actions.front().field_ids, std::vector<FieldId>{added});
    }
    EXPECT_TRUE(indexed.GetDefaultFilledFieldsForNewInfo(backfilled).empty());
}

TEST_F(SegmentLoadInfoTest, DroppingScalarIndexKeepsManifestDefault) {
    const FieldId added(103);
    const auto fields = ScalarBackfillFields(added);
    auto proto = MakeManifestProto("/manifest/v1");
    proto.set_storageversion(STORAGE_V3);
    auto groups = MakeColumnGroups({{{100}, {"/pk"}}});
    SegmentLoadInfo current(proto, fields);
    current.SetColumnGroupsForTesting(groups);
    current.SetFieldFilledWithDefault(added);
    SegmentLoadInfo dropped(proto, fields);
    dropped.SetColumnGroupsForTesting(groups);

    AddScalarIndex(proto, added.get(), 6001, milvus::index::ASCENDING_SORT);
    SegmentLoadInfo indexed(proto, fields);
    indexed.SetColumnGroupsForTesting(groups);
    ASSERT_TRUE(indexed.FieldIndexHasRawData(added));
    const auto add = current.ComputeDiff(indexed, fields);
    ASSERT_TRUE(add.indexes_to_load.contains(added));
    indexed.SetFieldsFilledWithDefault(
        current.GetDefaultFilledFieldsForNewInfo(indexed));
    const auto diff = indexed.ComputeDiff(dropped, fields);
    EXPECT_TRUE(diff.indexes_to_drop.contains(added));
    EXPECT_TRUE(diff.fields_to_fill_default.empty());
    EXPECT_TRUE(diff.field_data_to_drop.empty());
    EXPECT_EQ(indexed.GetDefaultFilledFieldsForNewInfo(dropped),
              std::set<FieldId>{added});
}

TEST_F(SegmentLoadInfoTest, BinlogBackfillReplacesIndexedDefault) {
    const FieldId added(103);
    const auto fields = ScalarBackfillFields(added);
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(STORAGE_V2);
    info.set_num_of_rows(1000);
    auto* pk = info.add_binlog_paths();
    pk->set_fieldid(0);
    pk->add_child_fields(100);
    pk->add_binlogs()->set_log_path("/pk");
    SegmentLoadInfo current(info, fields);
    current.SetFieldFilledWithDefault(added);
    AddScalarIndex(info, added.get(), 6001, milvus::index::ASCENDING_SORT);
    SegmentLoadInfo indexed(info, fields);
    ASSERT_TRUE(indexed.FieldIndexHasRawData(added));
    const auto add = current.ComputeDiff(indexed, fields);
    EXPECT_TRUE(add.indexes_to_load.contains(added));
    indexed.SetFieldsFilledWithDefault(
        current.GetDefaultFilledFieldsForNewInfo(indexed));
    ASSERT_TRUE(indexed.IsFieldFilledWithDefault(added));

    auto* group = info.add_binlog_paths();
    group->set_fieldid(1);
    group->add_child_fields(added.get());
    group->add_binlogs()->set_log_path("/backfill");
    SegmentLoadInfo backfilled(info, fields);
    const auto diff = indexed.ComputeDiff(backfilled, fields);
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    ASSERT_EQ(diff.binlogs_to_replace.size(), 1u);
    EXPECT_EQ(diff.binlogs_to_replace.front().first,
              std::vector<FieldId>{added});
    EXPECT_TRUE(indexed.GetDefaultFilledFieldsForNewInfo(backfilled).empty());
}

TEST_F(SegmentLoadInfoTest, ResidentColumnsWithoutDefaultMarkersAreReplaced) {
    const auto fields = LoadFieldsFor(MakeSchemaWithFieldIds({100, 103, 104}));
    LoadDiffInputState existing;
    existing.stored_fields.insert(FieldId(103));
    existing.raw_ready_fields.insert(FieldId(104));
    const std::vector<FieldId> expected{FieldId(103), FieldId(104)};

    SegmentLoadInfo before(MakeManifestProto("/manifest/v1"), fields);
    before.SetColumnGroupsForTesting(MakeColumnGroups({{{100}, {"/pk"}}}));
    SegmentLoadInfo after(MakeManifestProto("/manifest/v2"), fields);
    after.SetColumnGroupsForTesting(
        MakeColumnGroups({{{100}, {"/pk"}}, {{103, 104}, {"/backfill"}}}));
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(STORAGE_V2);
    SegmentLoadInfo empty(info, fields);
    auto* group = info.add_binlog_paths();
    group->set_fieldid(1);
    group->add_child_fields(103);
    group->add_child_fields(104);
    group->add_binlogs()->set_log_path("/backfill");
    SegmentLoadInfo backfilled(info, fields);
    for (bool initial : {false, true}) {
        SCOPED_TRACE(initial);
        const auto manifest =
            initial ? after.GetLoadDiffFromState(fields, existing)
                    : before.ComputeDiffFromState(after, fields, existing);
        // Only the PK needs a fresh load when planning from empty metadata.
        EXPECT_EQ(manifest.column_groups_to_load.size(), initial ? 1u : 0u);
        EXPECT_TRUE(manifest.column_groups_to_lazyload.empty());
        ASSERT_EQ(manifest.column_groups_to_replace.size(), 1u);
        EXPECT_EQ(manifest.column_groups_to_replace.front().field_ids,
                  expected);

        const auto binlogs =
            initial ? backfilled.GetLoadDiffFromState(fields, existing)
                    : empty.ComputeDiffFromState(backfilled, fields, existing);
        EXPECT_TRUE(binlogs.binlogs_to_load.empty());
        ASSERT_EQ(binlogs.binlogs_to_replace.size(), 1u);
        EXPECT_EQ(binlogs.binlogs_to_replace.front().first, expected);
    }
}

TEST_F(SegmentLoadInfoTest, RawVectorIndexDropsDefaultOnBinlogBackfill) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    config.set_prefer_field_data_when_index_has_raw_data(false);
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2, true);
    const auto fields = LoadFieldsFor(schema);
    proto::segcore::SegmentLoadInfo info;
    info.set_storageversion(STORAGE_V2);
    info.set_num_of_rows(1000);
    auto* base = info.add_binlog_paths();
    base->set_fieldid(0);
    base->add_child_fields(pk.get());
    base->add_binlogs()->set_log_path("/pk");
    SegmentLoadInfo current(info, fields);
    current.SetFieldFilledWithDefault(vec);

    auto* idx = info.add_index_infos();
    idx->set_fieldid(vec.get());
    idx->set_indexid(6001);
    idx->add_index_file_paths("/idx/vec");
    auto* type = idx->add_index_params();
    type->set_key("index_type");
    type->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    SegmentLoadInfo indexed(info, fields);
    ASSERT_TRUE(indexed.FieldIndexHasRawData(vec));
    const auto add = current.ComputeDiff(indexed, fields);
    ASSERT_TRUE(add.indexes_to_load.contains(vec));
    EXPECT_TRUE(add.field_data_to_drop.empty());
    indexed.SetFieldsFilledWithDefault(
        current.GetDefaultFilledFieldsForNewInfo(indexed));
    ASSERT_TRUE(indexed.IsFieldFilledWithDefault(vec));

    auto* group = info.add_binlog_paths();
    group->set_fieldid(1);
    group->add_child_fields(vec.get());
    group->add_binlogs()->set_log_path("/backfill");
    SegmentLoadInfo backfilled(info, fields);
    for (bool index_first : {false, true}) {
        SCOPED_TRACE(index_first);
        auto& before = index_first ? indexed : current;
        const auto diff = before.ComputeDiff(backfilled, fields);
        EXPECT_EQ(diff.indexes_to_load.contains(vec), !index_first);
        EXPECT_TRUE(diff.field_data_to_drop.contains(vec));
        EXPECT_TRUE(diff.binlogs_to_load.empty());
        EXPECT_TRUE(diff.binlogs_to_replace.empty());
        EXPECT_TRUE(
            before.GetDefaultFilledFieldsForNewInfo(backfilled).empty());
    }
}

TEST_F(SegmentLoadInfoTest, RawVectorIndexDropsDefaultOnManifestBackfill) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    config.set_prefer_field_data_when_index_has_raw_data(false);
    auto schema = std::make_shared<Schema>();
    schema->set_primary_field_id(schema->AddDebugField("pk", DataType::INT64));
    const auto vec = schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2, true);
    const auto fields = LoadFieldsFor(schema);
    SegmentLoadInfo current(MakeManifestProto("/manifest/v1"), fields);
    current.SetColumnGroupsForTesting(MakeColumnGroups({{{100}, {"/pk"}}}));
    current.SetFieldFilledWithDefault(vec);
    auto proto = MakeManifestProto("/manifest/v2");
    auto* idx = proto.add_index_infos();
    idx->set_fieldid(vec.get());
    idx->set_indexid(6001);
    idx->add_index_file_paths("/idx/vec");
    auto* type = idx->add_index_params();
    type->set_key("index_type");
    type->set_value(knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    SegmentLoadInfo target(proto, fields);
    target.SetColumnGroupsForTesting(
        MakeColumnGroups({{{100}, {"/pk"}}, {{vec.get()}, {"/backfill"}}}));
    ASSERT_TRUE(target.FieldIndexHasRawData(vec));
    const auto diff = current.ComputeDiff(target, fields);
    EXPECT_TRUE(diff.field_data_to_drop.contains(vec));
    EXPECT_FALSE(diff.HasColumnGroupActions());
}

TEST_F(SegmentLoadInfoTest, SparseColumnRequiresRawDataUntilBM25IndexExists) {
    const auto ordinary =
        schema_->AddDebugField("ordinary_sparse",
                               DataType::VECTOR_SPARSE_U32_F32,
                               0,
                               knowhere::metric::BM25);
    auto collection = schema_->ToProto();
    const FieldId sparse(200);
    auto* output = collection.add_fields();
    output->set_fieldid(sparse.get());
    output->set_name("bm25_output");
    output->set_data_type(proto::schema::SparseFloatVector);
    output->set_is_function_output(true);
    auto* function = collection.add_functions();
    function->set_type(proto::schema::BM25);
    function->add_output_field_ids(sparse.get());
    schema_ = Schema::ParseFrom(collection);
    const auto fields = LoadFieldsFor(schema_);
    const auto group = MakeColumnGroups({{{sparse.get()}, {"/cg/sparse"}},
                                         {{ordinary.get()}, {"/cg/ordinary"}}});
    auto proto = MakeManifestProto("/manifest/new");
    auto* index = proto.add_index_infos();
    index->set_fieldid(sparse.get());
    index->set_indexid(6001);
    auto* type = index->add_index_params();
    type->set_key("index_type");
    type->set_value("SPARSE_WAND");
    auto* metric = index->add_index_params();
    metric->set_key("metric_type");
    metric->set_value("BM25");

    SegmentLoadInfo empty(MakeManifestProto("/manifest/old"), fields);
    empty.SetColumnGroupsForTesting(MakeColumnGroups({}));
    SegmentLoadInfo unbuilt(proto, fields);
    unbuilt.SetColumnGroupsForTesting(group);
    auto cold = empty.ComputeDiff(unbuilt, fields);
    EXPECT_TRUE(
        ColumnGroupFieldPresent(cold.column_groups_to_load, sparse.get()));

    index->add_index_file_paths("/idx/sparse");
    auto* other = proto.add_index_infos();
    other->CopyFrom(*index);
    other->set_fieldid(ordinary.get());
    other->set_indexid(6002);
    SegmentLoadInfo indexed(proto, fields);
    indexed.SetColumnGroupsForTesting(group);
    EXPECT_FALSE(indexed.FieldIndexHasRawData(sparse));
    auto with_index = empty.ComputeDiff(indexed, fields);
    EXPECT_FALSE(ColumnGroupFieldPresent(with_index.column_groups_to_load,
                                         sparse.get()));
    EXPECT_FALSE(ColumnGroupFieldPresent(with_index.column_groups_to_lazyload,
                                         sparse.get()));

    EXPECT_TRUE(ColumnGroupFieldPresent(with_index.column_groups_to_load,
                                        ordinary.get()));

    // Prepared diffs must keep the source function identity across schema changes.
    auto ordinary_schema = collection;
    ordinary_schema.clear_functions();
    const auto ordinary_fields =
        LoadFieldsFor(Schema::ParseFrom(ordinary_schema));
    SegmentLoadInfo ordinary_target(proto, ordinary_fields);
    ordinary_target.SetColumnGroupsForTesting(group);
    const auto snapshot = ExistingSnapshot(fields);
    const auto captured = LoadDiffInputState::Capture(snapshot.get());
    const auto schema_restore = indexed.ComputeDiffFromState(
        ordinary_target, ordinary_fields, captured);
    EXPECT_TRUE(ColumnGroupFieldPresent(schema_restore.column_groups_to_replace,
                                        sparse.get()));

    index->clear_index_file_paths();
    SegmentLoadInfo without_index(proto, fields);
    without_index.SetColumnGroupsForTesting(group);
    indexed.CompactRuntimeInfoForManifest();
    auto restore = indexed.ComputeDiff(without_index, fields);
    EXPECT_TRUE(ColumnGroupFieldPresent(restore.column_groups_to_replace,
                                        sparse.get()));

    proto.clear_manifest_path();
    proto.set_storageversion(2);
    auto* binlog = proto.add_binlog_paths();
    binlog->set_fieldid(7);
    binlog->add_child_fields(sparse.get());
    binlog->add_binlogs()->set_log_path("/binlog/sparse");
    for (bool shared : {false, true}) {
        if (shared) {
            binlog->add_child_fields(ordinary.get());
        }
        SegmentLoadInfo raw(proto, fields);
        auto built_proto = proto;
        built_proto.mutable_index_infos(0)->add_index_file_paths("/idx/sparse");
        SegmentLoadInfo built(built_proto, fields);
        const auto diff = raw.ComputeDiff(built, fields);
        EXPECT_EQ(diff.field_data_to_drop.contains(sparse), !shared);
        EXPECT_FALSE(diff.field_data_to_drop.contains(ordinary));
    }
}

TEST_F(SegmentLoadInfoTest,
       RemovingIndexKeepsPreferredRawColumnInBinlogAndManifest) {
    auto& config = SegcoreConfig::default_config();
    const auto prefer = config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard(
        [&] { config.set_prefer_field_data_when_index_has_raw_data(prefer); });
    config.set_prefer_field_data_when_index_has_raw_data(true);

    const auto fields = LoadFieldsFor(schema_);
    const auto vec = FieldId(101);
    proto_.mutable_index_infos(0)->mutable_index_params(0)->set_value(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    for (bool manifest : {true, false}) {
        if (!manifest) {
            proto_.clear_manifest_path();
        }
        auto next = proto_;
        next.clear_index_infos();
        SegmentLoadInfo current(proto_, fields);
        SegmentLoadInfo target(next, fields);
        ASSERT_TRUE(current.FieldIndexHasRawData(vec));
        if (manifest) {
            auto groups = MakeColumnGroups({{{vec.get()}, {"/cg/vector"}}});
            current.SetColumnGroupsForTesting(groups);
            target.SetColumnGroupsForTesting(groups);
        }
        const auto diff = current.ComputeDiff(target, fields);
        EXPECT_TRUE(diff.indexes_to_drop.contains(vec));
        EXPECT_TRUE(diff.binlogs_to_replace.empty());
        EXPECT_TRUE(diff.column_groups_to_replace.empty());
        EXPECT_TRUE(diff.column_groups_to_lazyreplace.empty());
    }
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffColumnGroupDoesNotSkipScalarRawDataIndex) {
    // The skip is vector-only. A scalar field (108, INT64) with a raw-data
    // index (STL_SORT) must NOT be skipped: its raw column stays resident
    // (loaded) and is never dropped, because scalar index-read paths do not
    // cover every consumer (nullable Reverse_Lookup, column-scan-only exprs).
    auto new_proto = MakeManifestProto("/manifest/new");
    AddScalarIndex(new_proto, 108, 6001, milvus::index::ASCENDING_SORT);

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"), schema_);
    current_info.SetColumnGroupsForTesting(MakeColumnGroups({}));
    SegmentLoadInfo new_info(new_proto, schema_);
    new_info.SetColumnGroupsForTesting(
        MakeColumnGroups({{{108}, {"/cg/108.parquet"}}}));

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    bool loaded = ColumnGroupFieldPresent(diff.column_groups_to_load, 108) ||
                  ColumnGroupFieldPresent(diff.column_groups_to_lazyload, 108);
    EXPECT_TRUE(loaded)
        << "scalar raw column must stay resident (skip is vector-only)";
    EXPECT_EQ(diff.field_data_to_drop.count(FieldId(108)), 0u)
        << "scalar raw column must not be dropped";
}

TEST_F(SegmentLoadInfoTest, ComputeDiffColumnGroupNeverSkipsPrimaryKey) {
    // The pk (field 100) column must stay resident even when its index carries
    // raw data: sorted-segment row navigation (num_rows_until_chunk /
    // get_chunk_by_offset) reads the pk column directly, and a pk scalar index
    // is not registered for expression index-reads.
    auto new_proto = MakeManifestProto("/manifest/new");
    AddScalarIndex(new_proto, 100, 6002, milvus::index::ASCENDING_SORT);

    SegmentLoadInfo current_info(MakeManifestProto("/manifest/old"), schema_);
    current_info.SetColumnGroupsForTesting(MakeColumnGroups({}));
    SegmentLoadInfo new_info(new_proto, schema_);
    new_info.SetColumnGroupsForTesting(
        MakeColumnGroups({{{100}, {"/cg/100.parquet"}}}));

    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // pk must NOT be skipped: it lands in a load list (lazy, since its index
    // reports raw data, but still resident).
    bool pk_loaded =
        ColumnGroupFieldPresent(diff.column_groups_to_load, 100) ||
        ColumnGroupFieldPresent(diff.column_groups_to_lazyload, 100);
    EXPECT_TRUE(pk_loaded)
        << "primary key column must load even when its index has raw data";
}

TEST(IndexFactoryRawDataTest,
     CanUseIndexRawDataForFieldExcludesNonSubstitutableTypes) {
    // JSON and scalar ARRAY indexes only index a projection (a JSON path /
    // array elements) and may not substitute for the raw column.
    EXPECT_FALSE(
        milvus::index::CanUseIndexRawDataForField(DataType::JSON, true));
    EXPECT_FALSE(
        milvus::index::CanUseIndexRawDataForField(DataType::ARRAY, true));
    // VECTOR_ARRAY is allowed when the index carries raw embedding lists
    // (subject to element-nullability and struct-offset guards in
    // SegmentLoadInfo).
    EXPECT_TRUE(milvus::index::CanUseIndexRawDataForField(
        DataType::VECTOR_ARRAY, true));
    EXPECT_FALSE(milvus::index::CanUseIndexRawDataForField(
        DataType::VECTOR_ARRAY, false));
    // Other field types pass the index's has_raw_data through unchanged.
    EXPECT_TRUE(
        milvus::index::CanUseIndexRawDataForField(DataType::INT64, true));
    EXPECT_TRUE(milvus::index::CanUseIndexRawDataForField(
        DataType::VECTOR_FLOAT, true));
    EXPECT_TRUE(
        milvus::index::CanUseIndexRawDataForField(DataType::VARCHAR, true));
    // has_raw_data == false is always false.
    EXPECT_FALSE(
        milvus::index::CanUseIndexRawDataForField(DataType::INT64, false));
    EXPECT_FALSE(
        milvus::index::CanUseIndexRawDataForField(DataType::JSON, false));
}

TEST(SegmentLoadInfoLifetimeTest, SelectionSurvivesSchemaRetirement) {
    auto schema = std::make_shared<Schema>();
    auto id = schema->AddDebugField("value", DataType::INT64);
    schema->set_primary_field_id(id);
    std::weak_ptr<Schema> weak = schema;
    proto::segcore::SegmentLoadInfo info;
    SegmentLoadInfo load(info, schema, LoadScope({id.get()}));
    schema.reset();
    EXPECT_TRUE(weak.expired());
    EXPECT_TRUE(load.HasFieldInSchema(id));
    EXPECT_FALSE(load.HasFieldInSchema(FieldId(id.get() + 1)));
    auto retained = load;
    EXPECT_TRUE(retained.HasFieldInSchema(id));
}

TEST(SealedFieldLayoutTest, ExplicitEmptyScopeDoesNotLoadAllFields) {
    auto schema = std::make_shared<Schema>();
    auto id = schema->AddDebugField("value", DataType::INT64);
    SealedFieldLayout empty(schema, LoadScope({}));
    SealedFieldLayout selected(schema, LoadScope({id.get()}, {id.get()}));
    EXPECT_FALSE(empty.IsFieldInLoadScope(id));
    EXPECT_FALSE(empty.ShouldLoadField(id));
    EXPECT_TRUE(selected.IsFieldInLoadScope(id));
    EXPECT_TRUE(selected.ShouldLoadField(id));
    EXPECT_TRUE(schema->IsFieldInLoadScope(id));
}

TEST(SealedFieldLayoutTest, CopiedFieldDescriptionsOutliveSchemaAndLayouts) {
    auto schema = std::make_shared<Schema>();
    const auto a = schema->AddDebugField("a", DataType::INT64);
    const auto b = schema->AddDebugField("b", DataType::INT64);
    schema->set_schema_version(1);
    auto first =
        std::make_unique<SealedFieldLayout>(schema, LoadScope({a.get()}));
    auto second = std::make_unique<SealedFieldLayout>(
        schema, LoadScope({a.get(), b.get()}));
    auto group_fields = second->get_field_metas({a});
    auto column_field = group_fields.at(a);
    const auto* name = &(*schema)[a].get_name();

    EXPECT_EQ(&(*first)[a].get_name(), name);
    EXPECT_EQ(&(*second)[a].get_name(), name);
    EXPECT_EQ(&group_fields.at(a).get_name(), name);
    EXPECT_EQ(&column_field.get_name(), name);
    EXPECT_FALSE(first->has_field(b));
    EXPECT_TRUE(second->has_field(b));

    std::weak_ptr<Schema> weak_schema = schema;
    schema.reset();
    EXPECT_FALSE(weak_schema.expired());
    EXPECT_EQ((*first)[a].get_data_type(), DataType::INT64);
    EXPECT_EQ((*second)[b].get_name().get(), "b");
    first.reset();
    second.reset();
    EXPECT_TRUE(weak_schema.expired());
    EXPECT_EQ(column_field.get_name().get(), "a");
}

TEST(SealedFieldLayoutTest, LatePreparationUsesItsExactSchemaDescription) {
    proto::schema::CollectionSchema schema_proto;
    schema_proto.set_version(1);
    auto* pk = schema_proto.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    auto* field = schema_proto.add_fields();
    field->set_fieldid(101);
    field->set_name("b");
    field->set_data_type(proto::schema::DataType::Int64);
    field->mutable_default_value()->set_long_data(1);
    auto old_schema = Schema::ParseFrom(schema_proto);
    const FieldId b(101);
    SealedFieldLayout old_layout(old_schema, LoadScope({b.get()}));

    schema_proto.set_version(2);
    field->mutable_default_value()->set_long_data(2);
    auto* added = schema_proto.add_fields();
    added->set_fieldid(102);
    added->set_name("c");
    added->set_data_type(proto::schema::DataType::Int64);
    auto new_schema = Schema::ParseFrom(schema_proto);
    const FieldId c(102);
    SealedFieldLayout early(new_schema, LoadScope({b.get(), c.get()}));
    old_schema.reset();
    SealedFieldLayout late(new_schema, LoadScope({b.get(), c.get()}));

    EXPECT_NE(&old_layout[b].get_name(), &early[b].get_name());
    EXPECT_EQ(&early[b].get_name(), &late[b].get_name());
    EXPECT_EQ(&(*new_schema)[b].get_name(), &late[b].get_name());
    EXPECT_FALSE(old_layout.has_field(c));
    EXPECT_TRUE(early.has_field(c));
    EXPECT_TRUE(late.has_field(c));
    new_schema.reset();
    EXPECT_EQ(old_layout[b].default_value()->long_data(), 1);
    EXPECT_EQ(early[b].default_value()->long_data(), 2);
    EXPECT_EQ(late[b].default_value()->long_data(), 2);
}

TEST(SealedFieldLayoutTest, ExplicitScopeIsIndependentOfLegacySchemaScope) {
    auto schema = std::make_shared<Schema>();
    auto a = schema->AddDebugField("a", DataType::INT64);
    auto b = schema->AddDebugField("b", DataType::INT64);
    schema->UpdateLoadFields({a.get()});
    SealedFieldLayout selected(schema, LoadScope({b.get()}, {b.get()}));
    EXPECT_FALSE(selected.IsFieldInLoadScope(a));
    EXPECT_FALSE(selected.has_field(a));
    EXPECT_EQ(selected.get_field_ids().size(), 1);
    EXPECT_TRUE(selected.ShouldLoadField(b));
    EXPECT_FALSE(schema->IsFieldInLoadScope(b));
}

TEST(SealedFieldLayoutTest, PhysicalDependenciesDoNotExpandExplicitScope) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto ttl = schema->AddDebugField("expires", DataType::INT64);
    auto value = schema->AddDebugField("value", DataType::INT64);
    schema->set_primary_field_id(pk);
    schema->set_ttl_field_id(ttl);
    auto scope =
        LoadScope({value.get()}, {value.get()}).WithDependencies(*schema);
    EXPECT_FALSE(scope.Contains(pk));
    EXPECT_FALSE(scope.Contains(ttl));
    EXPECT_FALSE(scope.Requires(pk));
    EXPECT_FALSE(scope.Requires(ttl));
    SealedFieldLayout layout(schema, scope);
    EXPECT_FALSE(layout.ShouldLoadField(pk));
    EXPECT_FALSE(layout.ShouldLoadField(ttl));
    EXPECT_TRUE(layout.ShouldLoadField(value));
}

TEST_F(SegmentLoadInfoTest, PreparedInfoDoesNotRetainFieldLayout) {
    auto old_layout = LoadFieldsFor(schema_);
    std::weak_ptr<const SealedFieldLayout> weak_layout = old_layout;
    SegmentLoadInfo current_info(proto_, old_layout);
    SegmentLoadInfo copied(current_info);
    old_layout.reset();
    ASSERT_TRUE(weak_layout.expired());

    // Retained metadata can still answer physical membership after the
    // preparation context has been destroyed. Diff borrows a fresh context.
    EXPECT_TRUE(copied.HasFieldInSchema(FieldId(101)));
    EXPECT_TRUE(copied.HasIndexInfo(FieldId(101)));
    auto target_layout = LoadFieldsFor(schema_);
    std::weak_ptr<const SealedFieldLayout> weak_target = target_layout;
    SegmentLoadInfo target(proto_, target_layout);
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    copied.SetColumnGroupsForTesting(groups);
    target.SetColumnGroupsForTesting(groups);
    auto diff = copied.ComputeDiff(target, target_layout);
    target_layout.reset();
    EXPECT_TRUE(weak_target.expired());
    EXPECT_TRUE(target.HasFieldInSchema(FieldId(101)));
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_drop.empty());
}
// Counterexample (one field, several indexes v1): two indexes on one scalar field both
// land in indexes_to_load[field], rather than one load plus one replace.
//
// This is the precondition for the AssertInfo trip in
// ChunkedSegmentSealedImpl::LoadScalarIndex: LoadBatchIndexes commits one
// LoadIndex(..., is_replace=false) per element of the field's vector, and
// StagedStateCommitter::Commit is exclusive, so the second one is guaranteed to
// observe the first.
// has_index == true。
TEST_F(SegmentLoadInfoTest, GetLoadDiffWithTwoScalarIndexesOnSameField) {
    proto::segcore::SegmentLoadInfo test_proto;
    test_proto.set_segmentid(100);
    test_proto.set_num_of_rows(1000);

    constexpr int64_t kFieldId = 103;  // varchar scalar field
    for (int64_t index_id : {1001LL, 1002LL}) {
        auto* index_info = test_proto.add_index_infos();
        index_info->set_fieldid(kFieldId);
        index_info->set_indexid(index_id);
        index_info->add_index_file_paths("/path/to/index" +
                                         std::to_string(index_id));
        auto* index_param = index_info->add_index_params();
        index_param->set_key("index_type");
        index_param->set_value(milvus::index::INVERTED_INDEX_TYPE);
    }

    SegmentLoadInfo info(test_proto, schema_);
    auto diff = info.GetLoadDiff(LoadFieldsFor(schema_));

    ASSERT_TRUE(diff.HasChanges());
    // the key assertion: both indexes are in indexes_to_load (a two-element vector)
    ASSERT_TRUE(diff.indexes_to_load.count(FieldId(kFieldId)) > 0);
    EXPECT_EQ(diff.indexes_to_load[FieldId(kFieldId)].size(), 2);
    // no replace branch today: the field had no index before
    EXPECT_TRUE(diff.indexes_to_replace.empty());
    EXPECT_TRUE(diff.indexes_to_drop.empty());
}

// One field, several indexes v1 / T7: scalar drop is strictly per (field, indexID).
TEST_F(SegmentLoadInfoTest, ComputeDiffDropOneOfTwoScalarIndexesOnSameField) {
    constexpr int64_t kFieldId = 108;  // int64 scalar field (extra_field1)
    constexpr int64_t kFirstIndexId = 1001;
    constexpr int64_t kSecondIndexId = 1002;

    auto make_proto = [&](const std::vector<int64_t>& index_ids) {
        proto::segcore::SegmentLoadInfo p;
        p.set_segmentid(100);
        p.set_num_of_rows(1000);
        for (int64_t index_id : index_ids) {
            auto* index_info = p.add_index_infos();
            index_info->set_fieldid(kFieldId);
            index_info->set_indexid(index_id);
            index_info->add_index_file_paths("/path/to/index" +
                                             std::to_string(index_id));
            auto* index_param = index_info->add_index_params();
            index_param->set_key("index_type");
            index_param->set_value(milvus::index::INVERTED_INDEX_TYPE);
        }
        return p;
    };

    // current state (two indexes) versus a config that keeps only the second
    SegmentLoadInfo current_info(make_proto({kFirstIndexId, kSecondIndexId}),
                                 schema_);
    SegmentLoadInfo new_info(make_proto({kSecondIndexId}), schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    // only the dropped indexID goes away
    ASSERT_EQ(diff.indexes_to_drop.count(FieldId(kFieldId)), 1u);
    ASSERT_EQ(diff.indexes_to_drop.at(FieldId(kFieldId)).size(), 1u);
    EXPECT_EQ(*diff.indexes_to_drop.at(FieldId(kFieldId)).begin(),
              kFirstIndexId);
    // the survivor is neither reloaded nor replaced -- it stays on the segment, still usable
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.indexes_to_replace.empty());

    // both gone: both scalar indexIDs are listed in indexes_to_drop
    SegmentLoadInfo empty_info(make_proto({}), schema_);
    auto drop_all =
        current_info.ComputeDiff(empty_info, LoadFieldsFor(schema_));
    ASSERT_EQ(drop_all.indexes_to_drop.count(FieldId(kFieldId)), 1u);
    EXPECT_EQ(drop_all.indexes_to_drop.at(FieldId(kFieldId)).size(), 2u);
    EXPECT_EQ(
        drop_all.indexes_to_drop.at(FieldId(kFieldId)).count(kFirstIndexId),
        1u);
    EXPECT_EQ(
        drop_all.indexes_to_drop.at(FieldId(kFieldId)).count(kSecondIndexId),
        1u);
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffReloadsColumnWhenSecondIndexJoinsInPlace) {
    // The in-place path (the gap the adversarial review pointed out): a loaded segment
    // whose field carries a single STL_SORT index had its column skipped as "the index has
    // raw data"; a second index (INVERTED) is then built on the same field and the index
    // checker issues Reopen. The runtime guard (IndexHasRawDataFromState: more than one
    // index on a field => false) then makes readers fall back to the column, so the diff
    // must put the field back into the reload set -- same predicate as the guard: a field
    // with more than one scalar index does not count as "the index provides raw data".
    auto scalar_schema = std::make_shared<Schema>();
    scalar_schema->AddField(
        FieldName("pk"), FieldId(100), DataType::INT64, false, std::nullopt);
    scalar_schema->AddField(FieldName("scalar"),
                            FieldId(103),
                            DataType::INT64,
                            false,
                            std::nullopt);
    scalar_schema->set_primary_field_id(FieldId(100));

    // binlog mode (no manifest path): reload goes through binlogs_to_replace
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(1);
    current_proto.set_collectionid(200);
    current_proto.set_partitionid(100);
    current_proto.set_num_of_rows(10);
    auto* field_binlog = current_proto.add_binlog_paths();
    field_binlog->set_fieldid(103);
    field_binlog->add_binlogs();
    AddScalarIndex(current_proto,
                   103,
                   7001,
                   milvus::index::ASCENDING_SORT);  // carries raw data

    auto new_proto = current_proto;
    AddScalarIndex(new_proto,
                   103,
                   7002,
                   milvus::index::INVERTED_INDEX_TYPE);  // the second index

    SegmentLoadInfo current_info(current_proto, scalar_schema);
    SegmentLoadInfo new_info(new_proto, scalar_schema);

    // precondition: with a single index the field counts as "the index provides raw data" (so the column was skipped)
    EXPECT_TRUE(current_info.HasFieldInSchema(FieldId(103)));
    EXPECT_TRUE(current_info.FieldIndexHasRawData(FieldId(103)));
    EXPECT_FALSE(new_info.FieldIndexHasRawData(FieldId(103)));
    auto diff =
        current_info.ComputeDiff(new_info, LoadFieldsFor(scalar_schema));

    bool field_binlog_reloaded = false;
    for (const auto& [fields, reload_binlog] : diff.binlogs_to_replace) {
        if (reload_binlog.fieldid() == 103) {
            field_binlog_reloaded = true;
        }
    }
    EXPECT_TRUE(field_binlog_reloaded)
        << "once a second index joins the field, Reopen must load the column "
           "back, "
           "otherwise the reader's fallback hits AssertInfo(column != nullptr)";

    // Even if the second index also has raw data, >=2 scalar indexes on a field
    // never count as FieldIndexHasRawData under D5-A and must reload the column.
    auto two_raw_proto = current_proto;
    AddScalarIndex(two_raw_proto, 103, 7003, milvus::index::ASCENDING_SORT);
    SegmentLoadInfo two_raw_info(two_raw_proto, scalar_schema);
    EXPECT_FALSE(two_raw_info.FieldIndexHasRawData(FieldId(103)));
    auto two_raw_diff =
        current_info.ComputeDiff(two_raw_info, LoadFieldsFor(scalar_schema));
    EXPECT_EQ(two_raw_diff.binlogs_to_replace.size(), 1u);

    // When binlog files also change simultaneously with raw_data_lost, binlogs_to_replace deduplicates.
    two_raw_proto.mutable_binlog_paths(0)->mutable_binlogs(0)->set_log_path(
        "/path/to/new_binlog");
    SegmentLoadInfo changed_and_lost(two_raw_proto, scalar_schema);
    auto dedup_binlog_diff = current_info.ComputeDiff(
        changed_and_lost, LoadFieldsFor(scalar_schema));
    EXPECT_EQ(dedup_binlog_diff.binlogs_to_replace.size(), 1u);
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffKeepsSingleFieldBinlogWhenMultiIndexShrinksToSingleRaw) {
    auto scalar_schema = std::make_shared<Schema>();
    scalar_schema->AddField(
        FieldName("pk"), FieldId(100), DataType::INT64, false, std::nullopt);
    scalar_schema->AddField(FieldName("scalar"),
                            FieldId(103),
                            DataType::INT64,
                            false,
                            std::nullopt);
    scalar_schema->set_primary_field_id(FieldId(100));

    proto::segcore::SegmentLoadInfo two_idx_proto;
    two_idx_proto.set_segmentid(1);
    two_idx_proto.set_collectionid(200);
    two_idx_proto.set_partitionid(100);
    two_idx_proto.set_num_of_rows(10);
    auto* field_binlog = two_idx_proto.add_binlog_paths();
    field_binlog->set_fieldid(103);
    auto* log = field_binlog->add_binlogs();
    log->set_log_path("/path/to/binlog_103");
    log->set_entries_num(10);
    AddScalarIndex(two_idx_proto, 103, 7001, milvus::index::ASCENDING_SORT);
    AddScalarIndex(
        two_idx_proto, 103, 7002, milvus::index::INVERTED_INDEX_TYPE);

    proto::segcore::SegmentLoadInfo single_raw_proto;
    single_raw_proto.set_segmentid(1);
    single_raw_proto.set_collectionid(200);
    single_raw_proto.set_partitionid(100);
    single_raw_proto.set_num_of_rows(10);
    auto* new_binlog = single_raw_proto.add_binlog_paths();
    new_binlog->set_fieldid(103);
    auto* new_log = new_binlog->add_binlogs();
    new_log->set_log_path("/path/to/binlog_103");
    new_log->set_entries_num(10);
    AddScalarIndex(single_raw_proto, 103, 7001, milvus::index::ASCENDING_SORT);

    SegmentLoadInfo current_info(two_idx_proto, scalar_schema);
    SegmentLoadInfo new_info(single_raw_proto, scalar_schema);
    EXPECT_FALSE(current_info.FieldIndexHasRawData(FieldId(103)));
    EXPECT_TRUE(new_info.FieldIndexHasRawData(FieldId(103)));

    auto diff =
        current_info.ComputeDiff(new_info, LoadFieldsFor(scalar_schema));
    ASSERT_EQ(diff.indexes_to_drop.count(FieldId(103)), 1u);
    EXPECT_EQ(diff.indexes_to_drop.at(FieldId(103)).count(7002), 1u);
    EXPECT_TRUE(diff.indexes_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_load.empty());
    EXPECT_TRUE(diff.binlogs_to_replace.empty());
    EXPECT_EQ(diff.field_data_to_drop.count(FieldId(103)), 0u);

    // A single lazy scalar slot (lazy_index_slot_enabled && warmup="disable")
    // still supplies raw data on demand, while keeping existing V1 binlogs
    // intact when shrinking from two indexes; a second index clears the flag.
    auto prev_lazy =
        SegcoreConfig::default_config().get_lazy_index_slot_enabled();
    SegcoreConfig::default_config().set_lazy_index_slot_enabled(true);
    auto lazy_raw_proto = single_raw_proto;
    auto* warmup_param =
        lazy_raw_proto.mutable_index_infos(0)->add_index_params();
    warmup_param->set_key("warmup");
    warmup_param->set_value("disable");
    SegmentLoadInfo lazy_info(lazy_raw_proto, scalar_schema);
    EXPECT_TRUE(lazy_info.FieldIndexHasRawData(FieldId(103)));
    auto lazy_diff =
        current_info.ComputeDiff(lazy_info, LoadFieldsFor(scalar_schema));
    EXPECT_EQ(lazy_diff.field_data_to_drop.count(FieldId(103)), 0u);

    auto lazy_two_proto = lazy_raw_proto;
    AddScalarIndex(
        lazy_two_proto, 103, 7002, milvus::index::INVERTED_INDEX_TYPE);
    SegmentLoadInfo lazy_two_info(lazy_two_proto, scalar_schema);
    SegcoreConfig::default_config().set_lazy_index_slot_enabled(prev_lazy);
    EXPECT_FALSE(lazy_two_info.FieldIndexHasRawData(FieldId(103)));
}

TEST_F(SegmentLoadInfoTest,
       ComputeDiffColumnGroupsRawDataLostRespectsLoadScopeAndDeduplicates) {
    auto cg_schema = MakeSchemaWithFieldIds({100, 108});
    auto eager_fields = std::make_shared<SealedFieldLayout>(
        cg_schema, LoadScope({100, 108}, {100, 108}));
    auto lazy_fields = std::make_shared<SealedFieldLayout>(
        cg_schema, LoadScope({100, 108}, {100}));

    auto cur_proto = MakeManifestProto(R"({"base_path":"seg","ver":1})");
    AddScalarIndex(cur_proto, 108, 8001, milvus::index::ASCENDING_SORT);
    auto new_proto = MakeManifestProto(R"({"base_path":"seg","ver":2})");
    AddScalarIndex(new_proto, 108, 8002, milvus::index::INVERTED_INDEX_TYPE);

    auto same_groups = MakeColumnGroups(
        {{{100}, {"pk.parquet"}}, {{108}, {"scalar_v1.parquet"}}});

    SegmentLoadInfo cur_eager(cur_proto, eager_fields);
    cur_eager.SetColumnGroupsForTesting(same_groups);
    SegmentLoadInfo next_eager(new_proto, eager_fields);
    next_eager.SetColumnGroupsForTesting(same_groups);
    auto eager_diff = cur_eager.ComputeDiff(next_eager, eager_fields);
    ASSERT_EQ(eager_diff.column_groups_to_replace.size(), 1u);
    EXPECT_EQ(eager_diff.column_groups_to_replace[0].group_id, 1);
    EXPECT_EQ(eager_diff.column_groups_to_replace[0].field_ids,
              std::vector<FieldId>{FieldId(108)});
    EXPECT_TRUE(eager_diff.column_groups_to_lazyreplace.empty());

    SegmentLoadInfo cur_lazy(cur_proto, lazy_fields);
    cur_lazy.SetColumnGroupsForTesting(same_groups);
    SegmentLoadInfo next_lazy(new_proto, lazy_fields);
    next_lazy.SetColumnGroupsForTesting(same_groups);
    auto lazy_diff = cur_lazy.ComputeDiff(next_lazy, lazy_fields);
    EXPECT_TRUE(lazy_diff.column_groups_to_replace.empty());
    ASSERT_EQ(lazy_diff.column_groups_to_lazyreplace.size(), 1u);
    EXPECT_EQ(lazy_diff.column_groups_to_lazyreplace[0].group_id, 1);
    EXPECT_EQ(lazy_diff.column_groups_to_lazyreplace[0].field_ids,
              std::vector<FieldId>{FieldId(108)});

    // Deduplicate when files_changed and raw_data_lost both fire on group 1.
    auto changed_groups = MakeColumnGroups(
        {{{100}, {"pk.parquet"}}, {{108}, {"scalar_v2.parquet"}}});
    SegmentLoadInfo next_changed(new_proto, eager_fields);
    next_changed.SetColumnGroupsForTesting(changed_groups);
    auto dedup_cg_diff = cur_eager.ComputeDiff(next_changed, eager_fields);
    ASSERT_EQ(dedup_cg_diff.column_groups_to_replace.size(), 1u);
    EXPECT_EQ(dedup_cg_diff.column_groups_to_replace[0].field_ids,
              std::vector<FieldId>{FieldId(108)});
}

// {A} -> {B,C}: several indexes arriving together must all be loaded, never
// treated as replacements (each replacement commit erases the field's scalar
// entries, so two of them in sequence would leave only the last one).
TEST_F(SegmentLoadInfoTest, ComputeDiffOneIndexReplacedBySeveralLoadsAll) {
    proto::segcore::SegmentLoadInfo current_proto;
    current_proto.set_segmentid(100);
    current_proto.set_num_of_rows(1000);
    auto* cur = current_proto.add_index_infos();
    cur->set_fieldid(108);
    cur->set_indexid(5001);
    cur->add_index_file_paths("/path/to/a");
    auto* cur_param = cur->add_index_params();
    cur_param->set_key("index_type");
    cur_param->set_value(milvus::index::INVERTED_INDEX_TYPE);

    proto::segcore::SegmentLoadInfo new_proto;
    new_proto.set_segmentid(100);
    new_proto.set_num_of_rows(1000);
    for (const auto index_id : {5002, 5003}) {
        auto* info = new_proto.add_index_infos();
        info->set_fieldid(108);
        info->set_indexid(index_id);
        info->add_index_file_paths("/path/to/b");
        auto* param = info->add_index_params();
        param->set_key("index_type");
        param->set_value(milvus::index::INVERTED_INDEX_TYPE);
    }

    SegmentLoadInfo current_info(current_proto, schema_);
    (void)current_info.GetLoadDiff(LoadFieldsFor(schema_));
    SegmentLoadInfo new_info(new_proto, schema_);
    auto diff = current_info.ComputeDiff(new_info, LoadFieldsFor(schema_));

    EXPECT_TRUE(diff.indexes_to_replace.count(FieldId(108)) == 0)
        << "several incoming indexes must not use the replace path";
    ASSERT_TRUE(diff.indexes_to_load.count(FieldId(108)) > 0);
    EXPECT_EQ(diff.indexes_to_load.at(FieldId(108)).size(), 2);
}

TEST(SealedFieldLayoutTest, ExternalStructBindingUsesIdentityAndOrigin) {
    proto::schema::FieldSchema field;
    field.set_fieldid(103);
    field.set_name("items[b]");
    field.set_external_field("source[b]");
    field.set_data_type(proto::schema::DataType::ArrayOfVector);
    field.set_element_type(proto::schema::DataType::FloatVector);
    auto dim = field.add_type_params();
    dim->set_key("dim");
    dim->set_value("2");
    auto original = FieldMeta::ParseFrom(field);
    EXPECT_TRUE(IsOrdinaryExternalStructChildBound(original, true, nullptr));
    auto marker = field.add_type_params();
    marker->set_key("__struct_sub_field_added__");
    marker->set_value("true");
    auto added = FieldMeta::ParseFrom(field);
    EXPECT_TRUE(
        FieldMeta::ParseFrom(added.ToProto()).is_added_struct_sub_field());
    EXPECT_FALSE(IsOrdinaryExternalStructChildBound(added, true, nullptr));
    EXPECT_TRUE(IsOrdinaryExternalStructChildBound(added, false, nullptr));

    milvus_storage::api::Manifest manifest;
    EXPECT_FALSE(ReadExternalStructBindings(manifest));
    auto& entries = manifest.stats()[kExternalStructBindingsStatKey].metadata;
    entries["103"] = "source[a]";
    EXPECT_FALSE(IsOrdinaryExternalStructChildBound(
        added, true, ReadExternalStructBindings(manifest).get()));
    entries["103"] = "source[b]";
    EXPECT_TRUE(IsOrdinaryExternalStructChildBound(
        added, true, ReadExternalStructBindings(manifest).get()));
    for (const auto& key :
         {"-1", "103x", "0103", "9223372036854775808", "104"}) {
        entries[key] = std::string_view(key) == "104" ? "" : "source[b]";
        try {
            (void)ReadExternalStructBindings(manifest);
            FAIL() << "accepted invalid binding " << key;
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), DataFormatBroken);
        }
        entries.erase(key);
    }
}

TEST(SealedFieldLayoutTest, OrdinaryStructProjectionRespectsLoadScope) {
    milvus::proto::schema::CollectionSchema source;
    source.set_external_source("s3://bucket/path");
    source.set_external_spec(R"({"format":"parquet"})");
    auto* pk = source.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(milvus::proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);
    pk->set_external_field("id_col");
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
    SealedFieldLayout partial(schema, LoadScope({202}, {202}));
    auto projection =
        partial.GetOrdinaryStructProjections(schema->get_field_ids());
    ASSERT_EQ(projection.size(), 1);
    EXPECT_EQ(projection.at("items").parent_field_id, FieldId(200));
    EXPECT_EQ(projection.at("items").child_field_ids,
              std::vector<FieldId>{FieldId(202)});
    EXPECT_TRUE(partial.GetOrdinaryStructProjections({}).empty());
    EXPECT_TRUE(partial.GetOrdinaryStructProjections({FieldId(201)}).empty());
    SealedFieldLayout empty(schema, LoadScope({}));
    EXPECT_TRUE(
        empty.GetOrdinaryStructProjections(schema->get_field_ids()).empty());
    SealedFieldLayout all(schema, LoadScope::FromLegacySchema(*schema));
    auto all_projection = all.GetOrdinaryStructProjections(all.get_field_ids());
    ASSERT_EQ(all_projection.size(), 1);
    EXPECT_EQ(all_projection.at("items").child_field_ids,
              (std::vector<FieldId>{FieldId(201), FieldId(202)}));
}

TEST_F(SegmentLoadInfoTest,
       InterimPlanRequiresUsableCollectionIndexDefinition) {
    proto_.clear_manifest_path();
    proto_.clear_index_infos();
    const auto original = LoadFieldsFor(schema_);
    const auto vector = FieldId(101);
    auto expect_plan = [&](const SealedFieldLayoutPtr& fields, bool expected) {
        SegmentLoadInfo target(proto_, fields);
        const auto diff = target.GetLoadDiff(fields);
        ASSERT_FALSE(diff.binlogs_to_load.empty());
        EXPECT_EQ(!diff.interim_indexes_to_build.empty(), expected);
    };
    expect_plan(original, false);
    expect_plan(original->WithIndexMeta(empty_index_meta), false);
    for (const std::string type : {"", "FLAT", "HNSW"}) {
        SCOPED_TRACE(type);
        std::map<std::string, std::string> params{{"metric_type", "L2"}};
        if (!type.empty()) {
            params.emplace("index_type", type);
        }
        std::map<FieldId, FieldIndexMeta> definitions;
        definitions.emplace(vector,
                            FieldIndexMeta(vector, std::move(params), {}));
        auto fields =
            original->WithIndexMeta(std::make_shared<CollectionIndexMeta>(
                1024, std::move(definitions)));
        expect_plan(fields, type == "HNSW");
    }
}

TEST_F(SegmentLoadInfoTest, InterimPlanUsesTargetIndexBeforeLoading) {
    proto_.clear_manifest_path();
    auto fields = WithInterimIndexDefinitions(LoadFieldsFor(schema_));
    SegmentLoadInfo indexed(proto_, fields);
    auto with_index = indexed.GetLoadDiff(fields);
    ASSERT_TRUE(with_index.indexes_to_load.contains(FieldId(101)));
    ASSERT_FALSE(with_index.binlogs_to_load.empty());
    EXPECT_TRUE(with_index.interim_indexes_to_build.empty());

    proto_.clear_index_infos();
    SegmentLoadInfo raw(proto_, fields);
    auto without_index = raw.GetLoadDiff(fields);
    EXPECT_EQ(without_index.interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{FieldId(101)}}));
    EXPECT_TRUE(
        raw.GetLoadDiff(fields, ExistingSnapshot(fields, {}, {FieldId(101)}))
            .interim_indexes_to_build.empty());
    auto unchanged = raw.ComputeDiff(raw, fields);
    EXPECT_TRUE(unchanged.interim_indexes_to_build.empty());
}

TEST_F(SegmentLoadInfoTest, InterimPlanExcludesRetainedAndReplacedIndexes) {
    proto_.clear_manifest_path();
    auto fields = WithInterimIndexDefinitions(LoadFieldsFor(schema_));
    SegmentLoadInfo current(proto_, fields);
    proto_.mutable_binlog_paths(0)->mutable_binlogs(0)->set_log_path(
        "/path/to/new_binlog");
    SegmentLoadInfo retained(proto_, fields);
    auto retained_diff = current.ComputeDiff(retained, fields);
    ASSERT_FALSE(retained_diff.binlogs_to_replace.empty());
    ASSERT_TRUE(retained_diff.indexes_to_load.empty());
    ASSERT_TRUE(retained_diff.indexes_to_replace.empty());
    EXPECT_TRUE(retained_diff.interim_indexes_to_build.empty());

    proto_.mutable_index_infos(0)->set_indexid(9001);
    SegmentLoadInfo replaced(proto_, fields);
    auto replaced_diff = current.ComputeDiff(replaced, fields);
    ASSERT_TRUE(replaced_diff.indexes_to_replace.contains(FieldId(101)));
    EXPECT_TRUE(replaced_diff.interim_indexes_to_build.empty());

    proto_.clear_index_infos();
    SegmentLoadInfo removed(proto_, fields);
    auto removed_diff = current.ComputeDiff(removed, fields);
    ASSERT_TRUE(removed_diff.indexes_to_drop.contains(FieldId(101)));
    EXPECT_EQ(removed_diff.interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{FieldId(101)}}));
}

TEST_F(SegmentLoadInfoTest, InterimPlanDeduplicatesRawReloadActions) {
    proto_.clear_manifest_path();
    proto_.mutable_index_infos(0)->mutable_index_params(0)->set_value(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    auto fields = WithInterimIndexDefinitions(LoadFieldsFor(schema_));
    SegmentLoadInfo current(proto_, fields);
    proto_.clear_index_infos();
    proto_.mutable_binlog_paths(0)->mutable_binlogs(0)->set_log_path(
        "/path/to/new_binlog");
    SegmentLoadInfo target(proto_, fields);
    auto diff = current.ComputeDiff(target, fields);
    // Index raw-data removal and changed binlogs produce one target action.
    ASSERT_EQ(diff.binlogs_to_replace.size(), 1);
    EXPECT_EQ(diff.interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{FieldId(101)}}));
    // A retained interim index binds the old column. A replaced column
    // invalidates that binding, so the build is re-planned instead of
    // skipped.
    EXPECT_EQ(
        current
            .ComputeDiff(
                target, fields, ExistingSnapshot(fields, {}, {FieldId(101)}))
            .interim_indexes_to_build,
        (std::vector<std::vector<FieldId>>{{FieldId(101)}}));
}

TEST_F(SegmentLoadInfoTest, InterimPlanRebuildsRetainedIndexOnlyOnReplace) {
    proto_.clear_manifest_path();
    proto_.clear_index_infos();
    auto fields = WithInterimIndexDefinitions(LoadFieldsFor(schema_));
    SegmentLoadInfo current(proto_, fields);
    const auto snapshot = ExistingSnapshot(fields, {}, {FieldId(101)});
    // Unchanged binlogs keep the retained interim index; no rebuild planned.
    auto unchanged = current.ComputeDiff(current, fields, snapshot);
    EXPECT_TRUE(unchanged.binlogs_to_replace.empty());
    EXPECT_TRUE(unchanged.interim_indexes_to_build.empty());
    EXPECT_TRUE(unchanged.interim_indexes_to_retire.empty());
    // Changed binlogs replace the column, so the retained interim index is
    // re-planned and rebuilt from the new column.
    proto_.mutable_binlog_paths(0)->mutable_binlogs(0)->set_log_path(
        "/path/to/new_binlog");
    SegmentLoadInfo target(proto_, fields);
    auto replaced = current.ComputeDiff(target, fields, snapshot);
    ASSERT_EQ(replaced.binlogs_to_replace.size(), 1);
    EXPECT_EQ(replaced.interim_indexes_to_retire,
              (std::unordered_set<FieldId>{FieldId(101)}));
    EXPECT_EQ(replaced.interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{FieldId(101)}}));
}

TEST_F(SegmentLoadInfoTest, InterimPlanKeepsCompactedManifestIndexIdentity) {
    auto fields = WithInterimIndexDefinitions(LoadFieldsFor(schema_));
    auto groups = MakeExternalColumnGroups({{{"101"}, {"old.parquet"}}});
    SegmentLoadInfo current(proto_, fields);
    current.SetColumnGroupsForTesting(groups);
    SegmentLoadInfo target(proto_, fields);
    target.SetColumnGroupsForTesting(
        MakeExternalColumnGroups({{{"101"}, {"new.parquet"}}}));
    current.CompactRuntimeInfoForManifest();
    target.CompactRuntimeInfoForManifest();
    ASSERT_FALSE(target.HasIndexInfo(FieldId(101)));
    ASSERT_TRUE(target.HasPersistedIndex(FieldId(101)));
    auto diff = current.ComputeDiff(target, fields);
    ASSERT_FALSE(diff.column_groups_to_replace.empty());
    ASSERT_TRUE(diff.indexes_to_load.empty());
    ASSERT_TRUE(diff.indexes_to_replace.empty());
    EXPECT_TRUE(diff.interim_indexes_to_build.empty());
}

TEST_F(SegmentLoadInfoTest, InterimPlanRetainsUnchangedExternalRawFields) {
    schema_->set_external_source("s3://external-bucket/table");
    proto_.clear_index_infos();
    auto fields = WithInterimIndexDefinitions(LoadFieldsFor(schema_));
    SegmentLoadInfo initial(proto_, fields);
    auto groups = MakeExternalColumnGroups({{{"101"}, {"vec.parquet"}}});
    initial.SetColumnGroupsForTesting(groups);
    auto initial_diff = initial.GetLoadDiff(fields);
    ASSERT_TRUE(initial_diff.load_external_manifest);
    EXPECT_EQ(initial_diff.interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{FieldId(101)}}));
    EXPECT_TRUE(
        initial.GetLoadDiff(fields, ExistingSnapshot(fields, {FieldId(101)}))
            .interim_indexes_to_build.empty());

    proto_.set_manifest_path("/path/to/new_manifest");
    SegmentLoadInfo updated(proto_, fields);
    updated.SetColumnGroupsForTesting(groups);
    auto diff = initial.ComputeDiff(
        updated, fields, ExistingSnapshot(fields, {FieldId(101)}));
    ASSERT_TRUE(diff.manifest_updated);
    ASSERT_TRUE(diff.load_external_manifest);
    EXPECT_EQ(diff.interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{FieldId(101)}}));
    updated.SetColumnGroupsForTesting(
        MakeExternalColumnGroups({{{"100"}, {"pk.parquet"}}}));
    EXPECT_TRUE(
        initial.ComputeDiff(updated, fields).interim_indexes_to_build.empty());
}

TEST_F(SegmentLoadInfoTest, BinlogRestoreAndFileChangeEmitOneGroupAction) {
    proto_.clear_manifest_path();
    proto_.clear_binlog_paths();
    proto_.clear_index_infos();
    auto* group = proto_.add_binlog_paths();
    group->set_fieldid(10);
    group->add_child_fields(101);
    group->add_child_fields(108);
    group->add_binlogs()->set_log_path("old-packed-file");
    for (const auto& [field, type] :
         std::vector<std::pair<int64_t, std::string>>{
             {101, knowhere::IndexEnum::INDEX_FAISS_IVFFLAT},
             {108, milvus::index::ASCENDING_SORT}}) {
        auto* index = proto_.add_index_infos();
        index->set_fieldid(field);
        index->set_indexid(field);
        index->add_index_file_paths("old-index");
        auto* param = index->add_index_params();
        param->set_key("index_type");
        param->set_value(type);
    }
    const auto fields = LoadFieldsFor(schema_);
    SegmentLoadInfo current(proto_, fields);
    ASSERT_TRUE(current.FieldIndexHasRawData(FieldId(101)));
    ASSERT_TRUE(current.FieldIndexHasRawData(FieldId(108)));
    proto_.clear_index_infos();
    proto_.mutable_binlog_paths(0)->mutable_binlogs(0)->set_log_path(
        "new-packed-file");
    SegmentLoadInfo target(proto_, fields);
    const auto diff = current.ComputeDiff(target, fields);
    ASSERT_EQ(diff.binlogs_to_replace.size(), 1);
    EXPECT_EQ(diff.binlogs_to_replace.front().first,
              (std::vector<FieldId>{FieldId(101), FieldId(108)}));
    EXPECT_EQ(diff.binlogs_to_replace.front().second.binlogs(0).log_path(),
              "new-packed-file");
    EXPECT_TRUE(diff.binlogs_to_load.empty());
}

TEST_F(SegmentLoadInfoTest, ManifestRestoreUsesOneTargetActionAndLoadPolicy) {
    const auto vec = FieldId(101);
    const auto scalar = FieldId(105);
    const auto fields = std::make_shared<const SealedFieldLayout>(
        schema_, LoadScope({vec.get(), scalar.get()}, {scalar.get()}));
    proto_.mutable_index_infos(0)->mutable_index_params(0)->set_value(
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT);
    SegmentLoadInfo current(proto_, fields);
    current.SetColumnGroupsForTesting(
        MakeExternalColumnGroups({{{"101", "105"}, {"old.parquet"}}}));
    proto_.mutable_index_infos(0)->set_indexid(9001);
    proto_.mutable_index_infos(0)->mutable_index_params(0)->set_value(
        knowhere::IndexEnum::INDEX_FAISS_IVFSQ8);
    for (const auto* path : {"old.parquet", "new.parquet"}) {
        SCOPED_TRACE(path);
        SegmentLoadInfo target(proto_, fields);
        target.SetColumnGroupsForTesting(
            MakeExternalColumnGroups({{{"101", "105"}, {path}}}));
        const auto diff = current.ComputeDiff(target, fields);
        ASSERT_EQ(diff.column_groups_to_lazyreplace.size(), 1);
        EXPECT_EQ(diff.column_groups_to_lazyreplace.front().field_ids,
                  (std::vector<FieldId>{vec}));
        EXPECT_TRUE(diff.column_groups_to_load.empty());
        EXPECT_TRUE(diff.column_groups_to_lazyload.empty());
        if (std::string_view(path) == "new.parquet") {
            ASSERT_EQ(diff.column_groups_to_replace.size(), 1);
            EXPECT_EQ(diff.column_groups_to_replace.front().field_ids,
                      (std::vector<FieldId>{scalar}));
        } else {
            EXPECT_TRUE(diff.column_groups_to_replace.empty());
        }
    }
}

TEST_F(SegmentLoadInfoTest, TextBuildPlansDefaultFillDependency) {
    const auto schema = CreateSchemaWithTextMatchField();
    const auto fields = LoadFieldsFor(schema);
    const auto text_field = FieldId(102);
    proto::segcore::SegmentLoadInfo proto;
    proto.set_segmentid(100);
    proto.set_num_of_rows(1000);
    auto* pk = proto.add_binlog_paths();
    pk->set_fieldid(100);
    pk->add_binlogs()->set_log_path("pk-binlog");
    SegmentLoadInfo defaults(proto, fields);
    auto diff = defaults.GetLoadDiff(fields);
    ASSERT_EQ(diff.text_indexes_to_create.size(), 1);
    EXPECT_EQ(std::count(diff.fields_to_fill_default.begin(),
                         diff.fields_to_fill_default.end(),
                         text_field),
              1);
    diff = defaults.GetLoadDiff(fields, ExistingSnapshot(fields, {text_field}));
    EXPECT_EQ(diff.text_indexes_to_create.count(text_field), 1);
    EXPECT_EQ(std::count(diff.fields_to_fill_default.begin(),
                         diff.fields_to_fill_default.end(),
                         text_field),
              0);

    auto* raw = proto.add_binlog_paths();
    raw->set_fieldid(text_field.get());
    raw->add_binlogs()->set_log_path("text-binlog");
    SegmentLoadInfo current(proto, fields);
    diff = current.GetLoadDiff(fields);
    EXPECT_EQ(diff.text_indexes_to_create.count(text_field), 1);
    EXPECT_EQ(std::count(diff.fields_to_fill_default.begin(),
                         diff.fields_to_fill_default.end(),
                         text_field),
              0);
    SegmentLoadInfo unchanged(proto, fields);
    diff = current.ComputeDiff(unchanged, fields);
    EXPECT_EQ(diff.text_indexes_to_create.count(text_field), 1);

    auto* index = proto.add_index_infos();
    index->set_fieldid(text_field.get());
    index->set_indexid(9001);
    index->add_index_file_paths("new-scalar-index");
    auto* param = index->add_index_params();
    param->set_key("index_type");
    param->set_value(milvus::index::INVERTED_INDEX_TYPE);
    SegmentLoadInfo indexed(proto, fields);
    diff = current.ComputeDiff(indexed, fields);
    EXPECT_EQ(diff.text_indexes_to_create.count(text_field), 1);
    proto.mutable_binlog_paths(1)->mutable_binlogs(0)->set_log_path(
        "new-text-binlog");
    SegmentLoadInfo replaced(proto, fields);
    diff = current.ComputeDiff(replaced, fields);
    EXPECT_EQ(diff.text_indexes_to_create.count(text_field), 1);
}

TEST_F(SegmentLoadInfoTest, TextBuildNeedsNoDefaultsForLazyManifestColumn) {
    const auto schema = CreateSchemaWithTextMatchField();
    const auto fields =
        std::make_shared<const SealedFieldLayout>(schema, LoadScope({102}, {}));
    SegmentLoadInfo info(MakeManifestProto("/manifest/v1"), fields);
    info.SetColumnGroupsForTesting(
        MakeExternalColumnGroups({{{"102"}, {"text.parquet"}}}));
    const auto diff = info.GetLoadDiff(fields);
    ASSERT_EQ(diff.column_groups_to_lazyload.size(), 1);
    EXPECT_EQ(diff.text_indexes_to_create.count(FieldId(102)), 1);
    EXPECT_EQ(std::count(diff.fields_to_fill_default.begin(),
                         diff.fields_to_fill_default.end(),
                         FieldId(102)),
              0);
}

TEST_F(SegmentLoadInfoTest, TextBuildNeedsNoDefaultsForExternalColumns) {
    const auto schema = CreateSchemaWithTextMatchField();
    schema->set_external_source("s3://external-bucket/table");
    const auto fields = LoadFieldsFor(schema);
    const auto groups = MakeExternalColumnGroups({{{"102"}, {"text.parquet"}}});
    SegmentLoadInfo current(MakeManifestProto("/manifest/v1"), fields);
    current.SetColumnGroupsForTesting(groups);
    const auto text_field = FieldId(102);
    EXPECT_EQ(
        current.GetLoadDiff(fields).text_indexes_to_create.count(text_field),
        1);
    EXPECT_EQ(
        std::count(current.GetLoadDiff(fields).fields_to_fill_default.begin(),
                   current.GetLoadDiff(fields).fields_to_fill_default.end(),
                   text_field),
        0);
    EXPECT_EQ(
        current.GetLoadDiff(fields, ExistingSnapshot(fields, {text_field}))
            .text_indexes_to_create.count(text_field),
        1);
    SegmentLoadInfo target(MakeManifestProto("/manifest/v2"), fields);
    target.SetColumnGroupsForTesting(groups);
    EXPECT_EQ(
        current
            .ComputeDiff(target, fields, ExistingSnapshot(fields, {text_field}))
            .text_indexes_to_create.count(text_field),
        1);

    current.SetTextIndexCreated(text_field);
    const auto snapshot = ExistingSnapshot(fields, {text_field});
    SegmentLoadInfo same(MakeManifestProto("/manifest/v1"), fields);
    same.SetColumnGroupsForTesting(groups);
    same.SetTextIndexCreated(text_field);
    EXPECT_TRUE(current.ComputeDiff(same, fields, snapshot)
                    .text_indexes_to_create.empty());
    EXPECT_TRUE(same.HasTextIndexCreated(text_field));
    auto redirected = std::make_shared<Schema>(*schema);
    redirected->set_external_source("s3://other-bucket/table");
    const auto changed = LoadFieldsFor(redirected);
    SegmentLoadInfo rebound(MakeManifestProto("/manifest/v1"), changed);
    rebound.SetColumnGroupsForTesting(groups);
    rebound.SetTextIndexCreated(text_field);
    EXPECT_TRUE(current.ComputeDiff(rebound, changed, snapshot)
                    .text_indexes_to_create.contains(text_field));
    EXPECT_FALSE(rebound.HasTextIndexCreated(text_field));
}

TEST_F(SegmentLoadInfoTest, InterimPlanPreservesGroupBuildConcurrency) {
    const auto other_vec = schema_->AddDebugField(
        "other_vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    const auto vec = FieldId(101);
    proto_.clear_index_infos();
    const auto groups = MakeExternalColumnGroups(
        {{{"101", std::to_string(other_vec.get())}, {"vectors.parquet"}}});
    const auto eager =
        WithInterimIndexDefinitions(std::make_shared<const SealedFieldLayout>(
            schema_,
            LoadScope({vec.get(), other_vec.get()},
                      {vec.get(), other_vec.get()})));
    SegmentLoadInfo together(proto_, eager);
    together.SetColumnGroupsForTesting(groups);
    EXPECT_EQ(together.GetLoadDiff(eager).interim_indexes_to_build,
              (std::vector<std::vector<FieldId>>{{vec, other_vec}}));

    const auto mixed =
        WithInterimIndexDefinitions(std::make_shared<const SealedFieldLayout>(
            schema_, LoadScope({vec.get(), other_vec.get()}, {vec.get()})));
    SegmentLoadInfo separate(proto_, mixed);
    separate.SetColumnGroupsForTesting(groups);
    const auto split_plan = separate.GetLoadDiff(mixed);
    ASSERT_EQ(split_plan.interim_indexes_to_build.size(), 2);
    for (const auto& group : split_plan.interim_indexes_to_build) {
        EXPECT_EQ(group.size(), 1);
    }
}

TEST_F(SegmentLoadInfoTest, ExternalInterimGroupsFollowVectorIndexWarmup) {
    const auto vector_index = proto_.index_infos(0);
    proto_.clear_index_infos();
    const auto groups =
        MakeExternalColumnGroups({{{"101", "111"}, {"vectors.parquet"}}});
    for (const auto& policy : {"sync", "disable"}) {
        SCOPED_TRACE(policy);
        proto::schema::CollectionSchema schema_proto;
        auto* pk = schema_proto.add_fields();
        pk->set_fieldid(100);
        pk->set_name("pk");
        pk->set_data_type(proto::schema::DataType::Int64);
        pk->set_is_primary_key(true);
        for (const auto id : {101, 111}) {
            auto* field = schema_proto.add_fields();
            field->set_fieldid(id);
            field->set_name(std::to_string(id));
            field->set_external_field(field->name());
            field->set_data_type(proto::schema::DataType::FloatVector);
            auto* dim = field->add_type_params();
            dim->set_key("dim");
            dim->set_value("128");
        }
        auto* warmup = schema_proto.add_properties();
        warmup->set_key("warmup.vectorIndex");
        warmup->set_value(policy);
        auto* field_warmup = schema_proto.add_properties();
        field_warmup->set_key("warmup.vectorField");
        field_warmup->set_value("disable");
        auto schema = Schema::ParseFrom(schema_proto);
        schema->set_external_source("s3://bucket/table");
        const auto fields = WithInterimIndexDefinitions(
            std::make_shared<const SealedFieldLayout>(
                schema, LoadScope({101, 111}, {101, 111})));
        SegmentLoadInfo info(proto_, fields);
        info.SetColumnGroupsForTesting(groups);
        const auto plan = info.GetLoadDiff(fields);
        if (std::string_view(policy) == "sync") {
            EXPECT_EQ(plan.interim_indexes_to_build,
                      (std::vector<std::vector<FieldId>>{
                          {FieldId(101), FieldId(111)}}));
            auto target = proto_;
            *target.add_index_infos() = vector_index;
            for (const auto* format : {"parquet", "vortex"}) {
                auto physical = MakeExternalColumnGroups(
                    {{{"101", "111"}, {"vectors.data"}}});
                physical->front()->format = format;
                SegmentLoadInfo current(proto_, fields);
                SegmentLoadInfo indexed(target, fields);
                current.SetColumnGroupsForTesting(physical);
                indexed.SetColumnGroupsForTesting(physical);
                const auto diff = current.ComputeDiff(
                    indexed,
                    fields,
                    ExistingSnapshot(fields, {FieldId(101), FieldId(111)}));
                EXPECT_EQ(diff.load_external_manifest,
                          std::string_view(format) == "vortex");
                EXPECT_TRUE(diff.interim_indexes_to_build.empty());
            }
        } else {
            ASSERT_EQ(plan.interim_indexes_to_build.size(), 2);
            for (const auto& group : plan.interim_indexes_to_build) {
                EXPECT_EQ(group.size(), 1);
            }
        }
        const auto mixed = WithInterimIndexDefinitions(
            std::make_shared<const SealedFieldLayout>(
                schema, LoadScope({101, 111}, {101})));
        SegmentLoadInfo separate(proto_, mixed);
        separate.SetColumnGroupsForTesting(groups);
        const auto split_plan = separate.GetLoadDiff(mixed);
        ASSERT_EQ(split_plan.interim_indexes_to_build.size(), 2);
        for (const auto& group : split_plan.interim_indexes_to_build) {
            EXPECT_EQ(group.size(), 1);
        }
        // Raw fallback may follow either vector policy on reopen.
        for (const auto* key : {"warmup.vectorIndex", "warmup.vectorField"}) {
            auto changed = schema_proto;
            auto* option = changed.mutable_properties(0);
            if (std::string_view(key) == "warmup.vectorField") {
                option = changed.mutable_properties(1);
            }
            option->set_value("async");
            SealedFieldLayout next(Schema::ParseFrom(changed),
                                   LoadScope({101, 111}, {101, 111}));
            EXPECT_FALSE(fields->SameVortexLoadPolicy(FieldId(101), next));
        }
    }
}

TEST_F(SegmentLoadInfoTest, PlansInventoryOnlySchemaRemovals) {
    proto_.clear_manifest_path();
    const auto fields = LoadFieldsFor(schema_);
    SegmentLoadInfo current(proto_, fields);
    LoadDiffInputState existing;
    existing.fields = fields;
    existing.stored_fields = {FieldId(101), FieldId(999)};
    existing.interim_index_fields = {FieldId(101), FieldId(999)};
    const IndexKey retained{FieldId(101), IndexIdentity::SegmentLocal(1)};
    const IndexKey removed{FieldId(999), IndexIdentity::SegmentLocal(2)};
    existing.text_indexes = {retained, removed};
    const auto diff = current.ComputeDiffFromState(current, fields, existing);
    EXPECT_EQ(diff.schema_fields_to_drop, (std::vector<FieldId>{FieldId(999)}));
    EXPECT_EQ(diff.interim_indexes_to_retire,
              (std::unordered_set<FieldId>{FieldId(999)}));
    EXPECT_TRUE(diff.interim_indexes_to_build.empty());
    EXPECT_EQ(diff.schema_text_indexes_to_drop,
              (std::vector<IndexKey>{removed}));
    EXPECT_TRUE(diff.HasChanges());
    current.SetFieldFilledWithDefault(FieldId(999));
    const auto retired =
        current.ComputeDiffFromState(current, fields, existing);
    EXPECT_TRUE(retired.field_data_to_drop.contains(FieldId(999)));
    EXPECT_TRUE(retired.schema_fields_to_drop.empty());
    EXPECT_EQ(retired.interim_indexes_to_retire,
              diff.interim_indexes_to_retire);
    existing.stored_fields.clear();
    existing.text_indexes.clear();
    EXPECT_EQ(diff.schema_text_indexes_to_drop,
              (std::vector<IndexKey>{removed}));
}

TEST_F(SegmentLoadInfoTest, PreparedTextIndexRetainsConvertedMetadata) {
    auto info = std::make_shared<proto::indexcgo::LoadTextIndexInfo>();
    info->set_warmup_policy("disable");
    info->add_files("text-index-file");
    const auto* original = info.get();
    const auto prepared = PreparedTextIndexLoad::Prepare(std::move(info));
    EXPECT_EQ(prepared.info.get(), original);
    EXPECT_EQ(prepared.info->warmup_policy(), "disable");
    EXPECT_EQ(prepared.info->files(0), "text-index-file");
}

TEST_F(SegmentLoadInfoTest, VectorArrayRawColumnSkipAndGuards) {
    auto& config = SegcoreConfig::default_config();
    const auto saved_prefer =
        config.get_prefer_field_data_when_index_has_raw_data();
    auto restore = folly::makeGuard([&] {
        config.set_prefer_field_data_when_index_has_raw_data(saved_prefer);
    });
    config.set_prefer_field_data_when_index_has_raw_data(false);

    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    // 1) Struct with a scalar ARRAY sibling: VECTOR_ARRAY can skip raw column.
    const auto s_label =
        schema->AddDebugArrayField("frames[label]", DataType::INT64, false);
    const auto s_vec = schema->AddDebugVectorArrayField(
        "frames[emb]", DataType::VECTOR_FLOAT, 4, knowhere::metric::MAX_SIM);
    // 2) Pure VECTOR_ARRAY-only struct (two VECTOR_ARRAY children, no ARRAY
    //    sibling): must keep raw column for struct offsets.
    const auto solo_vec = schema->AddDebugVectorArrayField(
        "solo[emb]", DataType::VECTOR_FLOAT, 4, knowhere::metric::MAX_SIM);
    const auto solo_vec2 = schema->AddDebugVectorArrayField(
        "solo[emb2]", DataType::VECTOR_FLOAT, 4, knowhere::metric::MAX_SIM);
    // 3) Standalone VECTOR_ARRAY (not in any struct): retains raw column.
    const auto standalone_vec = schema->AddDebugVectorArrayField(
        "standalone_emb", DataType::VECTOR_FLOAT, 4, knowhere::metric::MAX_SIM);
    // 4) Element-nullable & 5) element-level metric (L2) VECTOR_ARRAYs.
    auto collection = schema->ToProto();
    auto add_vec_field = [&](FieldId id, const char* name, bool elem_nullable) {
        auto* f = collection.add_fields();
        f->set_fieldid(id.get());
        f->set_name(name);
        f->set_data_type(proto::schema::ArrayOfVector);
        f->set_element_type(proto::schema::FloatVector);
        f->set_nullable(elem_nullable);
        f->set_element_nullable(elem_nullable);
        auto* d = f->add_type_params();
        d->set_key("dim");
        d->set_value("4");
    };
    const FieldId elem_null_vec(250);
    const FieldId elem_metric_vec(251);
    add_vec_field(elem_null_vec, "frames[elem_null_emb]", true);
    add_vec_field(elem_metric_vec, "frames[l2_emb]", false);

    schema = Schema::ParseFrom(collection);
    const auto fields = LoadFieldsFor(schema);

    auto add_idx = [](proto::segcore::SegmentLoadInfo& proto,
                      FieldId fid,
                      int64_t index_id,
                      const std::string& metric = knowhere::metric::MAX_SIM) {
        auto* idx = proto.add_index_infos();
        idx->set_fieldid(fid.get());
        idx->set_indexid(index_id);
        idx->set_index_size(1024);
        idx->set_current_index_version(
            knowhere::Version::GetCurrentVersion().VersionNumber());
        idx->add_index_file_paths("/idx/" + std::to_string(fid.get()));
        auto set_p = [&](const char* k, const std::string& v) {
            auto* p = idx->add_index_params();
            p->set_key(k);
            p->set_value(v);
        };
        set_p("index_type", knowhere::IndexEnum::INDEX_HNSW);
        set_p("metric_type", metric);
        set_p("dim", "4");
    };
    auto make_info = [](const proto::segcore::SegmentLoadInfo& proto,
                        const SealedFieldLayoutPtr& layout,
                        std::shared_ptr<milvus_storage::api::ColumnGroups> cg) {
        SegmentLoadInfo info(proto, layout);
        info.SetColumnGroupsForTesting(std::move(cg));
        return info;
    };

    auto groups = MakeColumnGroups({
        {{pk.get()}, {"/cg/pk"}},
        {{s_label.get()}, {"/cg/s_label"}},
        {{s_vec.get()}, {"/cg/s_vec"}},
        {{solo_vec.get()}, {"/cg/solo_vec"}},
        {{solo_vec2.get()}, {"/cg/solo_vec2"}},
        {{standalone_vec.get()}, {"/cg/standalone_vec"}},
        {{elem_null_vec.get()}, {"/cg/elem_null_vec"}},
        {{elem_metric_vec.get()}, {"/cg/elem_metric_vec"}},
    });

    auto indexed_proto = MakeManifestProto("/manifest/v1");
    add_idx(indexed_proto, s_vec, 7001);
    add_idx(indexed_proto, solo_vec, 7002);
    add_idx(indexed_proto, standalone_vec, 7003);
    add_idx(indexed_proto, elem_null_vec, 7004);
    add_idx(indexed_proto, elem_metric_vec, 7005, knowhere::metric::L2);

    auto empty = make_info(
        MakeManifestProto("/manifest/empty"), fields, MakeColumnGroups({}));
    auto indexed = make_info(indexed_proto, fields, groups);

    const auto live_siblings = indexed.BuildStructsWithLiveArraySibling(fields);
    EXPECT_EQ(live_siblings, (std::unordered_set<std::string>{"frames"}));
    EXPECT_TRUE(indexed.FieldIndexHasRawData(s_vec));
    EXPECT_TRUE(indexed.CanIndexSkipRawFieldData(s_vec, fields));
    EXPECT_TRUE(
        indexed.CanIndexSkipRawFieldData(s_vec, fields, &live_siblings));
    EXPECT_TRUE(indexed.FieldIndexHasRawData(solo_vec));
    EXPECT_FALSE(
        indexed.CanIndexSkipRawFieldData(solo_vec, fields, &live_siblings));
    EXPECT_TRUE(indexed.FieldIndexHasRawData(standalone_vec));
    EXPECT_FALSE(indexed.CanIndexSkipRawFieldData(standalone_vec, fields));
    EXPECT_FALSE(indexed.FieldIndexHasRawData(elem_null_vec));
    EXPECT_FALSE(indexed.CanIndexSkipRawFieldData(elem_null_vec, fields));
    EXPECT_FALSE(indexed.FieldIndexHasRawData(elem_metric_vec));

    auto is_cg_loaded = [](const LoadDiff& diff, FieldId fid) {
        return ColumnGroupFieldPresent(diff.column_groups_to_load, fid.get()) ||
               ColumnGroupFieldPresent(diff.column_groups_to_lazyload,
                                       fid.get());
    };
    auto is_cg_replaced = [](const LoadDiff& diff, FieldId fid) {
        return ColumnGroupFieldPresent(diff.column_groups_to_replace,
                                       fid.get()) ||
               ColumnGroupFieldPresent(diff.column_groups_to_lazyreplace,
                                       fid.get());
    };

    // Initial load skips only s_vec; guarded fields & standalone retain raw.
    const auto initial_diff = empty.ComputeDiff(indexed, fields);
    EXPECT_TRUE(is_cg_loaded(initial_diff, s_label));
    EXPECT_FALSE(is_cg_loaded(initial_diff, s_vec));
    EXPECT_TRUE(is_cg_loaded(initial_diff, standalone_vec));
    EXPECT_TRUE(is_cg_loaded(initial_diff, solo_vec));
    EXPECT_TRUE(is_cg_loaded(initial_diff, elem_null_vec));
    EXPECT_TRUE(is_cg_loaded(initial_diff, elem_metric_vec));

    // Reopen add-index drops only s_vec; drop-index restores only s_vec.
    auto raw_only =
        make_info(MakeManifestProto("/manifest/v1"), fields, groups);
    const auto add_idx_diff = raw_only.ComputeDiff(indexed, fields);
    EXPECT_TRUE(add_idx_diff.field_data_to_drop.contains(s_vec));
    EXPECT_FALSE(add_idx_diff.field_data_to_drop.contains(standalone_vec));
    EXPECT_FALSE(add_idx_diff.field_data_to_drop.contains(solo_vec));
    EXPECT_FALSE(add_idx_diff.field_data_to_drop.contains(elem_null_vec));
    EXPECT_FALSE(add_idx_diff.field_data_to_drop.contains(elem_metric_vec));
    const auto drop_idx_diff = indexed.ComputeDiff(raw_only, fields);
    EXPECT_TRUE(is_cg_replaced(drop_idx_diff, s_vec));
    EXPECT_FALSE(is_cg_replaced(drop_idx_diff, standalone_vec));
    EXPECT_FALSE(is_cg_replaced(drop_idx_diff, solo_vec));

    // Narrowing LoadScope out of s_label disables skip & restores s_vec.
    const auto narrow_fields = std::make_shared<const SealedFieldLayout>(
        schema, LoadScope({pk.get(), s_vec.get()}, {pk.get(), s_vec.get()}));
    auto narrow_indexed = make_info(indexed_proto, narrow_fields, groups);
    EXPECT_FALSE(narrow_indexed.CanIndexSkipRawFieldData(s_vec, narrow_fields));
    LoadDiffInputState existing_state;
    existing_state.fields = fields;
    EXPECT_TRUE(
        is_cg_replaced(indexed.ComputeDiffFromState(
                           narrow_indexed, narrow_fields, existing_state),
                       s_vec));

    // prefer_field_data_when_index_has_raw_data=true keeps all raw columns.
    config.set_prefer_field_data_when_index_has_raw_data(true);
    const auto prefer_diff = empty.ComputeDiff(indexed, fields);
    EXPECT_TRUE(is_cg_loaded(prefer_diff, s_vec));
    EXPECT_TRUE(is_cg_loaded(prefer_diff, standalone_vec));
    config.set_prefer_field_data_when_index_has_raw_data(false);

    // Missing or default-filled ARRAY sibling blocks VECTOR_ARRAY skip.
    EXPECT_FALSE(make_info(indexed_proto,
                           fields,
                           MakeColumnGroups({{{pk.get()}, {"/cg/pk"}},
                                             {{s_vec.get()}, {"/cg/s_vec"}}}))
                     .CanIndexSkipRawFieldData(s_vec, fields));
    auto default_sib = make_info(indexed_proto, fields, groups);
    default_sib.SetFieldFilledWithDefault(s_label);
    EXPECT_FALSE(default_sib.CanIndexSkipRawFieldData(s_vec, fields));

    // Co-located {{s_label, s_vec}}: skip, drop, and restore transitions.
    auto colocated_cg = MakeColumnGroups({
        {{pk.get()}, {"/cg/pk"}},
        {{s_label.get(), s_vec.get()}, {"/cg/frames"}},
    });
    auto colocated_proto = MakeManifestProto("/manifest/colocated");
    add_idx(colocated_proto, s_vec, 7101);
    auto colocated_raw = make_info(
        MakeManifestProto("/manifest/colocated"), fields, colocated_cg);
    auto colocated_idx = make_info(colocated_proto, fields, colocated_cg);
    const auto colocated_init = empty.ComputeDiff(colocated_idx, fields);
    EXPECT_TRUE(is_cg_loaded(colocated_init, s_label));
    EXPECT_FALSE(is_cg_loaded(colocated_init, s_vec));
    EXPECT_TRUE(colocated_raw.ComputeDiff(colocated_idx, fields)
                    .field_data_to_drop.contains(s_vec));
    EXPECT_TRUE(is_cg_replaced(colocated_idx.ComputeDiff(colocated_raw, fields),
                               s_vec));
    auto colocated_narrow =
        make_info(colocated_proto, narrow_fields, colocated_cg);
    EXPECT_TRUE(
        is_cg_replaced(colocated_idx.ComputeDiffFromState(
                           colocated_narrow, narrow_fields, existing_state),
                       s_vec));

    // Schema-evolved standalone VECTOR_ARRAY with index still default-fills.
    auto evolved_cg = MakeColumnGroups({{{pk.get()}, {"/cg/pk"}},
                                        {{s_label.get()}, {"/cg/s_label"}},
                                        {{s_vec.get()}, {"/cg/s_vec"}}});
    auto evolved_proto = MakeManifestProto("/manifest/evolved");
    add_idx(evolved_proto, standalone_vec, 7201);
    auto evolved_idx = make_info(evolved_proto, fields, evolved_cg);
    const auto evolved_defaults =
        empty.ComputeDiff(evolved_idx, fields).fields_to_fill_default;
    EXPECT_NE(
        std::find(
            evolved_defaults.begin(), evolved_defaults.end(), standalone_vec),
        evolved_defaults.end());
    auto evolved_def =
        make_info(MakeManifestProto("/manifest/evolved"), fields, evolved_cg);
    evolved_def.SetFieldFilledWithDefault(standalone_vec);
    EXPECT_TRUE(evolved_def.GetDefaultFilledFieldsForNewInfo(evolved_idx)
                    .contains(standalone_vec));

    // External collection reopen must not throw std::stoll and must not skip.
    proto::schema::CollectionSchema ext_proto;
    ext_proto.set_external_source("s3://bucket/ext");
    ext_proto.set_external_spec(R"({"format":"parquet"})");
    auto add_ext = [](proto::schema::FieldSchema* f,
                      int64_t id,
                      const char* name,
                      proto::schema::DataType dt) {
        f->set_fieldid(id);
        f->set_name(name);
        f->set_external_field(name);
        f->set_data_type(dt);
        return f;
    };
    add_ext(ext_proto.add_fields(), 100, "pk", proto::schema::Int64)
        ->set_is_primary_key(true);
    auto* ext_st = ext_proto.add_struct_array_fields();
    ext_st->set_fieldid(200);
    ext_st->set_name("frames");
    add_ext(ext_st->add_fields(), 201, "frames[label]", proto::schema::Array)
        ->set_element_type(proto::schema::Int64);
    auto* ext_vec = add_ext(
        ext_st->add_fields(), 202, "frames[emb]", proto::schema::ArrayOfVector);
    ext_vec->set_element_type(proto::schema::FloatVector);
    auto* ext_dim = ext_vec->add_type_params();
    ext_dim->set_key("dim");
    ext_dim->set_value("4");
    auto ext_fields = LoadFieldsFor(Schema::ParseFrom(ext_proto));
    auto ext_cgs = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto ext_cg = std::make_shared<milvus_storage::api::ColumnGroup>();
    ext_cg->columns = {"pk", "frames"};
    ext_cg->format = "parquet";
    ext_cg->files.emplace_back().path = "/ext/data.parquet";
    ext_cgs->push_back(std::move(ext_cg));
    auto ext_idx_proto = MakeManifestProto("/manifest/ext");
    add_idx(ext_idx_proto, FieldId(202), 7301);
    auto ext_idx = make_info(ext_idx_proto, ext_fields, ext_cgs);
    auto ext_raw =
        make_info(MakeManifestProto("/manifest/ext"), ext_fields, ext_cgs);
    EXPECT_FALSE(ext_idx.CanIndexSkipRawFieldData(FieldId(202), ext_fields));
    EXPECT_NO_THROW((void)ext_idx.ComputeDiff(ext_raw, ext_fields));

    // Defensive policy guard: element-nullable ARRAY never skips raw data,
    // while non-element-nullable ARRAY does not depend on struct siblings.
    auto always_true = [](const std::string&) { return true; };
    auto always_false = [](const std::string&) { return false; };
    EXPECT_FALSE(CanIndexSkipRawFieldDataPolicy(
        DataType::ARRAY, true, std::nullopt, always_true));
    EXPECT_FALSE(CanIndexSkipRawFieldDataPolicy(
        DataType::ARRAY, true, std::string("frames"), always_true));
    EXPECT_TRUE(CanIndexSkipRawFieldDataPolicy(
        DataType::ARRAY, false, std::string("frames"), always_false));
}
