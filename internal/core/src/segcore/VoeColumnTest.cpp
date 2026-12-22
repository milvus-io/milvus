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

#include "segcore/VoeColumn.h"

#include <filesystem>
#include <fstream>
#include <future>
#include <gtest/gtest.h>
#include <memory>
#include <vector>

#include "cachinglayer/Metrics.h"
#include "common/StructElementOffsets.h"
#include "mmap/ChunkedColumnGroup.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/default_fs.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/RemoteOutputStream.h"
#include "storage/VoeStream.h"
#include "segcore/json_stats/utils.h"
#include "test_utils/TmpPath.h"

namespace milvus::segcore {
namespace {

class VoeColumnTest : public testing::Test {
 protected:
    using Range = ColumnInterface::RowRange;

    void
    SetUp() override {
        auto schema = std::make_shared<Schema>();
        schema->set_primary_field_id(
            schema->AddDebugField("pk", DataType::INT64));
        a = schema->AddDebugField("a", DataType::INT64, true);
        b = schema->AddDebugField("b", DataType::VARCHAR, true);
        layout = std::make_shared<SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));
        auto raw = std::make_shared<ChunkedColumnGroup>(
            11,
            2,
            [](OpContext*)
                -> std::unique_ptr<cachinglayer::Translator<GroupChunk>> {
                ADD_FAILURE() << "VOE read opened a lazy binlog reader";
                return nullptr;
            });
        for (auto id : {a, b}) {
            fields[id] =
                std::make_shared<ProxyChunkColumn>(raw, id, (*schema)[id]);
        }
        path = (dir.get() / "group.voe").string();
        proto.set_segmentid(42);
        proto.set_storageversion(STORAGE_V3);
        proto.set_manifest_path(R"({"base_path":"s","ver":3})");
        proto.set_num_of_rows(11);
        Bind({a.get(), b.get()});
    }

    SegmentLoadInfo
    Bind(std::vector<int64_t> members, const std::string& child = {}) {
        auto groups = std::make_shared<ManifestFieldMetadata::VoeGroups>();
        groups->push_back({0, std::move(members), {path}});
        if (!child.empty()) {
            groups->push_back({1, {202}, {child}});
        }
        SegmentLoadInfo info(proto, layout);
        ManifestFieldMetadata metadata{
            std::make_shared<milvus_storage::api::ColumnGroups>(), nullptr};
        metadata.voe = std::move(groups);
        info.SetCachedManifestMetadata(std::move(metadata));
        VoeColumn::Bind(nullptr, info, *layout, fields, columns);
        return info;
    }

    void
    Write(int64_t last_rows = 3, bool include_b = true) {
        auto output = GetDefaultArrowFileSystem()->OpenOutputStream(path);
        ASSERT_TRUE(output.ok()) << output.status().ToString();
        storage::IndexEntryDirectStreamWriter entries(
            std::make_shared<storage::RemoteOutputStream>(
                std::move(output).ValueOrDie()));
        storage::VoeFileWriter file(entries);
        const uint8_t first[] = {0x81};
        const uint8_t last[] = {0x06};
        const uint8_t other[] = {0x55, 0x05};
        const auto name = fmt::format("validity/{}", a.get());
        file.WriteCell(name, "p0", 0, 8, first);
        file.WriteCell(name, "p1", 8, last_rows, last);
        if (include_b) {
            file.WriteCell(
                fmt::format("validity/{}", b.get()), "p2", 0, 11, other);
        }
        file.Finish();
    }

    void
    BindArrays(int64_t rows = 4) {
        milvus::proto::schema::CollectionSchema pb;
        using Type = milvus::proto::schema::DataType;
        auto* pk = pb.add_fields();
        pk->set_fieldid(100);
        pk->set_name("pk");
        pk->set_data_type(Type::Int64);
        pk->set_is_primary_key(true);
        auto* tags = pb.add_fields();
        tags->set_fieldid(101);
        tags->set_name("tags");
        tags->set_data_type(Type::Array);
        tags->set_element_type(Type::Int32);
        tags->set_element_nullable(true);
        auto* parent = pb.add_struct_array_fields();
        parent->set_fieldid(200);
        parent->set_name("items");
        parent->set_nullable(true);
        auto* city = parent->add_fields();
        *city = *tags;
        city->set_name("items[city]");
        city->set_fieldid(201);
        auto* labels = parent->add_fields();
        *labels = *tags;
        labels->set_name("items[labels]");
        labels->set_fieldid(202);
        labels->set_element_type(Type::Array);
        auto* root = labels->mutable_type_schema();
        root->set_nullable(true);
        auto* inner = root->mutable_array_element();
        inner->set_nullable(true);
        auto* leaf = inner->mutable_array_element();
        leaf->set_leaf_type(Type::Int32);
        leaf->set_nullable(true);
        auto schema = Schema::ParseFrom(pb);
        layout = std::make_shared<SealedFieldLayout>(
            schema, LoadScope::FromLegacySchema(*schema));
        auto raw = std::make_shared<ChunkedColumnGroup>(
            rows,
            3,
            [](OpContext*)
                -> std::unique_ptr<cachinglayer::Translator<GroupChunk>> {
                ADD_FAILURE() << "VOE Array read opened a lazy binlog reader";
                return nullptr;
            });
        fields.clear();
        for (int64_t id : {101, 201, 202}) {
            const FieldId field(id);
            fields[field] = std::make_shared<ProxyChunkColumn>(
                raw, field, (*schema)[field]);
        }
        proto.set_num_of_rows(rows);
        Bind({101, 200});
    }

    void
    WriteArrays(int64_t end = 3) {
        auto output = GetDefaultArrowFileSystem()->OpenOutputStream(path);
        ASSERT_TRUE(output.ok());
        storage::IndexEntryDirectStreamWriter entries(
            std::make_shared<storage::RemoteOutputStream>(
                std::move(output).ValueOrDie()));
        storage::VoeFileWriter file(entries);
        const auto bytes = [](std::span<const int64_t> values) {
            return std::span(reinterpret_cast<const uint8_t*>(values.data()),
                             values.size_bytes());
        };
        const int64_t starts[] = {0, 2};
        const int64_t rest[] = {2, 2, end};
        const int64_t inner[] = {0, 2, 2, 2};
        const uint8_t rows[] = {0x0d}, city[] = {0x06}, tags[] = {0x05};
        file.WriteCell("offsets/200", "a", 0, 2, bytes(starts));
        file.WriteCell("offsets/200", "b", 2, 3, bytes(rest));
        file.WriteCell("validity/200", "c", 0, 4, rows);
        file.WriteCell("validity/201", "d", 0, 3, city);
        file.WriteCell("validity/202", "e", 0, 3, tags);
        file.WriteCell("offsets/202", "f", 0, 4, bytes(inner));
        file.WriteCell("validity/202[]", "g", 0, 2, tags);
        file.WriteCell("offsets/101", "h", 0, 2, bytes(starts));
        file.WriteCell("offsets/101", "i", 2, 3, bytes(rest));
        file.WriteCell("validity/101[]", "j", 0, 3, tags);
        file.Finish();
    }

    test::TmpPath dir;
    std::string path;
    FieldId a{0}, b{0};
    SealedFieldLayoutPtr layout;
    proto::segcore::SegmentLoadInfo proto;
    std::unordered_map<FieldId, std::shared_ptr<ChunkStorage>> fields;
    VoeColumn::Bindings columns;
};

TEST_F(VoeColumnTest, ProjectedArrayAndAnonymousItemKeys) {
    BindArrays();
    WriteArrays();
    const auto& tags = columns.at(FieldId(101));
    const auto& city = columns.at(FieldId(201));
    const auto& labels = columns.at(FieldId(202));
    EXPECT_TRUE(labels->SameRoot(*city));
    EXPECT_FALSE(tags->SameRoot(*city));
    EXPECT_EQ(tags->ReadArrayLengths(nullptr, Range{0, 4}),
              (std::vector<int64_t>{2, 0, 0, 1}));
    EXPECT_EQ(city->ReadArrayLengths(nullptr, Range{0, 4}),
              (std::vector<int64_t>{2, -1, 0, 1}));
    const int32_t take[] = {3, 1, 0, 1, 2};
    EXPECT_EQ(labels->ReadArrayLengths(nullptr, OffsetView::From(take, 5)),
              (std::vector<int64_t>{1, -1, 2, -1, 0}));
    const auto mapping = labels->ReadStructOffsets(nullptr, 4);
    ASSERT_TRUE(mapping);
    EXPECT_EQ(mapping->GetTotalElementCount(), 3);
    EXPECT_FALSE(mapping->IsRowValid(1));
    EXPECT_TRUE(mapping->IsRowValid(2));
    EXPECT_EQ(mapping->ElementIDRangeOfRow(3), std::make_pair(2, 3));
    const VoeColumn::Domain elements{1, 3};
    EXPECT_EQ(labels->ReadArrayLengths(nullptr, Range{0, 3}, elements),
              (std::vector<int64_t>{2, -1, 0}));
    const auto cities = city->ReadValidity(nullptr, Range{0, 3}, elements);
    const auto items = tags->ReadValidity(nullptr, Range{0, 3}, elements);
    const auto leaves =
        labels->ReadValidity(nullptr, Range{0, 2}, VoeColumn::Domain{2, 2});
    ASSERT_TRUE(cities && items && leaves);
    EXPECT_FALSE((*cities)[0]);
    EXPECT_TRUE((*cities)[1]);
    EXPECT_TRUE((*items)[0]);
    EXPECT_FALSE((*items)[1]);
    EXPECT_TRUE((*leaves)[0]);
    EXPECT_FALSE((*leaves)[1]);
}

TEST_F(VoeColumnTest, JsonArrayLengthUsesTypedHitsForScanAndTake) {
    auto schema = std::make_shared<Schema>();
    schema->set_primary_field_id(schema->AddDebugField("pk", DataType::INT64));
    const auto id = schema->AddDebugField("json", DataType::JSON);
    layout = std::make_shared<SealedFieldLayout>(
        schema, LoadScope::FromLegacySchema(*schema));
    auto raw = std::make_shared<ChunkedColumnGroup>(
        5,
        1,
        [](OpContext*)
            -> std::unique_ptr<cachinglayer::Translator<GroupChunk>> {
            ADD_FAILURE() << "VOE JSON length opened the binlog";
            return nullptr;
        });
    fields.clear();
    fields[id] = std::make_shared<ProxyChunkColumn>(raw, id, (*schema)[id]);
    proto.set_num_of_rows(5);
    const auto key =
        index::JsonKey("/a~1b", index::JSONType::ARRAY).ToColumnName();
    const uint8_t hits[] = {0x1c};
    const int64_t boundaries[] = {0, 0, 0, 0, 1, 3};
    const storage::VoeFileWriter::Input streams[] = {
        {storage::VoeStream::JsonKey(id.get(), key, false), 5, hits, nullptr},
        {storage::VoeStream::JsonKey(id.get(), key, true),
         6,
         nullptr,
         boundaries}};
    storage::VoeFileWriter::Write(
        GetDefaultArrowFileSystem(), path, nullptr, streams);
    Bind({id.get()});
    const auto& json = columns.at(id);
    auto array = json->BindJsonArray(nullptr, id.get(), "/a~1b");
    ASSERT_TRUE(array && *array);
    EXPECT_EQ((*array)->ReadArrayLengths(nullptr, Range{0, 5}),
              (std::vector<int64_t>{-1, -1, 0, 1, 2}));
    const int32_t take[] = {4, 1, 4, 2};
    EXPECT_EQ((*array)->ReadArrayLengths(nullptr, OffsetView::From(take, 4)),
              (std::vector<int64_t>{2, -1, 2, 0}));
    auto absent = json->BindJsonArray(nullptr, id.get(), "/absent");
    ASSERT_TRUE(absent.has_value());
    EXPECT_FALSE(*absent);
}

TEST_F(VoeColumnTest, ReopenPlansStructOffsetsOnlyForChangedParent) {
    BindArrays();
    ChunkedSegmentSealedImpl segment(
        layout, nullptr, SegcoreConfig::default_config(), proto.segmentid());
    PublishedSegmentState prior;
    prior.fields = layout;
    prior.load_info = std::make_shared<SegmentLoadInfo>(Bind({101, 200}));
    LoadDiffInputState existing;
    existing.fields = layout;
    existing.stored_fields.insert(FieldId(201));
    existing.struct_element_counts["items"] = {4, 3};
    proto.set_manifest_path(R"({"base_path":"s","ver":4})");
    auto rebuilds = [&](const SegmentLoadInfo& target) {
        LoadDiff diff;
        diff.manifest_updated = true;
        const auto plan = segment.TestPrepareLoadActions(
            target, diff, layout, existing, &prior);
        return plan.struct_offsets_to_build.contains("items");
    };
    EXPECT_FALSE(rebuilds(Bind({200}, "new-child")));
    EXPECT_TRUE(rebuilds(Bind({101})));
    path = (dir.get() / "replacement").string();
    EXPECT_TRUE(rebuilds(Bind({101, 200})));
}

TEST_F(VoeColumnTest, BackfilledChildRetainsParentAndOldSnapshot) {
    BindArrays();
    WriteArrays();
    const auto old = columns.at(FieldId(202));
    const auto child = (dir.get() / "child.voe").string();
    const uint8_t valid[] = {0x07};
    const int64_t boundaries[] = {0, 1, 1, 3};
    const storage::VoeFileWriter::Input streams[] = {
        {"validity/202", 3, valid, nullptr},
        {"offsets/202", 4, nullptr, boundaries}};
    storage::VoeFileWriter::Write(
        GetDefaultArrowFileSystem(), child, nullptr, streams);
    proto.set_manifest_path(R"({"base_path":"s","ver":4})");
    Bind({101, 200}, child);
    const auto updated = columns.at(FieldId(202));
    EXPECT_TRUE(updated->SameRoot(*old));
    EXPECT_TRUE(updated->SameRoot(*columns.at(FieldId(201))));
    const VoeColumn::Domain elements{1, 3};
    EXPECT_EQ(updated->ReadArrayLengths(nullptr, Range{0, 4}),
              (std::vector<int64_t>{2, -1, 0, 1}));
    EXPECT_EQ(updated->ReadArrayLengths(nullptr, Range{0, 3}, elements),
              (std::vector<int64_t>{1, 0, 2}));
    EXPECT_EQ(old->ReadArrayLengths(nullptr, Range{0, 3}, elements),
              (std::vector<int64_t>{2, -1, 0}));
    Bind({101}, child);
    const auto legacy = columns.at(FieldId(202));
    EXPECT_FALSE(legacy->ReadStructOffsets(nullptr, 4));
    EXPECT_EQ(legacy->ReadArrayLengths(nullptr, Range{0, 3}, elements),
              (std::vector<int64_t>{1, 0, 2}));
}

TEST_F(VoeColumnTest, ArrayRightBoundaryFailureDiscardsBatch) {
    BindArrays();
    WriteArrays();
    auto& column = columns.at(FieldId(201));
    EXPECT_EQ(column->ReadArrayLengths(nullptr, Range{0, 1}),
              (std::vector<int64_t>{2}));
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    file.seekp(storage::MILVUS_V3_MAGIC_SIZE + 2 * sizeof(int64_t));
    file.put(0);
    file.close();
    ASSERT_TRUE(file);
    EXPECT_FALSE(column->ReadArrayLengths(nullptr, Range{0, 2}));
    EXPECT_FALSE(column->ReadStructOffsets(nullptr, 4));
    EXPECT_TRUE(column->ReadArrayLengths(nullptr, Range{0, 1}));
}

TEST_F(VoeColumnTest, BadArrayBoundsDoNotEscape) {
    BindArrays();
    WriteArrays(1);
    EXPECT_FALSE(
        columns.at(FieldId(202))->ReadArrayLengths(nullptr, Range{0, 4}));
    EXPECT_FALSE(columns.at(FieldId(201))->ReadStructOffsets(nullptr, 4));
}

TEST_F(VoeColumnTest, StructMappingContinuesAcrossWindows) {
    constexpr int64_t rows = (1 << 17) + 2;
    BindArrays(rows);
    std::vector<uint8_t> bits((rows + 7) / 8, 0xff);
    std::vector<int64_t> offsets(rows + 1);
    bits.back() = 2;
    offsets[rows - 2] = offsets[rows - 1] = 3;
    offsets[rows] = 5;
    const storage::VoeFileWriter::Input streams[] = {
        {"validity/200", rows, bits.data(), nullptr},
        {"offsets/200", rows + 1, nullptr, offsets.data()}};
    storage::VoeFileWriter::Write(
        GetDefaultArrowFileSystem(), path, nullptr, streams);
    const auto mapping =
        columns.at(FieldId(201))->ReadStructOffsets(nullptr, rows);
    ASSERT_TRUE(mapping);
    EXPECT_EQ(mapping->GetTotalElementCount(), 5);
    EXPECT_FALSE(mapping->IsRowValid(rows - 2));
    EXPECT_EQ(mapping->ElementIDRangeOfRow(rows - 1), std::make_pair(3, 5));
}

TEST_F(VoeColumnTest, StructMappingChecksNarrowing) {
    BindArrays();
    const int64_t end = int64_t{1} << 33;
    WriteArrays(end);
    const auto& column = columns.at(FieldId(201));
    EXPECT_EQ(column->ReadArrayLengths(nullptr, Range{3, 1}),
              (std::vector<int64_t>{end - 2}));
    EXPECT_FALSE(column->ReadStructOffsets(nullptr, 4));
}

TEST_F(VoeColumnTest, LazySharedDirectoryAndSnapshotMembership) {
    // Bind ran before the file existed. Cancelled first use must not poison
    // a later reader of the same snapshot.
    Write();
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    OpContext cancelled(cancel.getToken());
    EXPECT_THROW(columns.at(a)->ReadValidity(&cancelled, Range{0, 1}),
                 SegcoreError);

    const auto old = columns.at(a);
    std::vector<std::future<std::optional<TargetBitmap>>> reads;
    for (int i = 0; i < 4; ++i) {
        reads.emplace_back(std::async(std::launch::async, [old] {
            return old->ReadValidity(nullptr, Range{6, 5});
        }));
    }
    for (auto& read : reads) {
        auto bits = read.get();
        ASSERT_TRUE(bits);
        ASSERT_EQ(bits->size(), 5);
        for (int i = 0; i < 5; ++i) {
            EXPECT_EQ((*bits)[i], i == 1 || i == 3 || i == 4);
        }
    }

    // A metadata-only revision must keep the directory for the second column.
    std::fstream header(path, std::ios::in | std::ios::out | std::ios::binary);
    header.put('X');
    header.close();
    ASSERT_TRUE(header);
    proto.set_manifest_path(R"({"base_path":"s","ver":4})");
    Bind({a.get(), b.get()});
    const int32_t offsets[] = {9, 0, 9, 8};
    auto bits =
        columns.at(b)->ReadValidity(nullptr, OffsetView::From(offsets, 4));
    ASSERT_TRUE(bits);
    EXPECT_FALSE((*bits)[0]);
    EXPECT_TRUE((*bits)[1]);
    EXPECT_FALSE((*bits)[2]);
    EXPECT_TRUE((*bits)[3]);

    proto.set_manifest_path(R"({"base_path":"s","ver":5})");
    Bind({b.get()});
    EXPECT_FALSE(columns.contains(a));
    EXPECT_TRUE(columns.at(b)->ReadValidity(nullptr, Range{0, 1}));

    proto.set_manifest_path(R"({"base_path":"s","ver":6})");
    path = (dir.get() / "replacement.voe").string();
    Bind({b.get()});
    EXPECT_FALSE(columns.at(b)->ReadValidity(nullptr, Range{0, 1}));
    EXPECT_TRUE(old->ReadValidity(nullptr, Range{0, 11}));
}

TEST_F(VoeColumnTest, DirectoryMemoryFollowsLastSnapshot) {
    Write();
    auto& loaded = cachinglayer::monitor::cache_loaded_bytes(
        cachinglayer::CellDataType::OTHER, cachinglayer::StorageType::MEMORY);
    const auto before = loaded.Value();
    auto old = columns.at(a);
    ASSERT_TRUE(old->ReadValidity(nullptr, Range{0, 1}));
    const auto opened = loaded.Value();
    EXPECT_GT(opened, before);
    proto.set_manifest_path(R"({"base_path":"s","ver":4})");
    Bind({b.get()});
    ASSERT_TRUE(columns.at(b)->ReadValidity(nullptr, Range{0, 1}));
    EXPECT_EQ(loaded.Value(), opened);
    columns.clear();
    EXPECT_EQ(loaded.Value(), opened);
    old.reset();
    EXPECT_EQ(loaded.Value(), before);
}

TEST_F(VoeColumnTest, MissingGroupRecoversOnFileReplacement) {
    const auto old = columns.at(a);
    EXPECT_FALSE(old->ReadValidity(nullptr, Range{0, 1}));
    Write();
    proto.set_manifest_path(R"({"base_path":"s","ver":4})");
    Bind({a.get(), b.get()});
    EXPECT_FALSE(columns.at(b)->ReadValidity(nullptr, Range{0, 1}));

    path = (dir.get() / "replacement.voe").string();
    Write();
    proto.set_manifest_path(R"({"base_path":"s","ver":5})");
    Bind({a.get(), b.get()});
    EXPECT_TRUE(columns.at(b)->ReadValidity(nullptr, Range{0, 1}));
    EXPECT_FALSE(old->ReadValidity(nullptr, Range{0, 1}));
}

TEST_F(VoeColumnTest, LocalDirectoryDoesNotRetainFileDescriptor) {
    Write();
    const auto& column = columns.at(a);
    ASSERT_TRUE(column->ReadValidity(nullptr, Range{0, 1}));
    ASSERT_TRUE(GetDefaultArrowFileSystem()->DeleteFile(path).ok());
    EXPECT_TRUE(column->ReadValidity(nullptr, Range{0, 1}));
    EXPECT_FALSE(column->ReadValidity(nullptr, Range{8, 1}));
}

TEST_F(VoeColumnTest, UnorderedTakeAcrossCellsPreservesDuplicates) {
    Write();
    const int32_t pattern[] = {9, 0, 9, 8, 7, 6};
    std::vector<int32_t> offsets((1 << 17) + 5);
    for (size_t i = 0; i < offsets.size(); ++i) {
        offsets[i] = pattern[i % std::size(pattern)];
    }
    auto bits = columns.at(a)->ReadValidity(
        nullptr, OffsetView::From(offsets.data(), offsets.size()));
    ASSERT_TRUE(bits);
    ASSERT_EQ(bits->size(), offsets.size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        ASSERT_EQ((*bits)[i], offsets[i] != 8 && offsets[i] != 6);
    }
}

TEST_F(VoeColumnTest, EmptyAndInvalidRangesDoNotOpenFile) {
    const auto& col = columns.at(a);
    auto empty = col->ReadValidity(nullptr, Range{11, 0});
    ASSERT_TRUE(empty);
    EXPECT_EQ(empty->size(), 0);
    EXPECT_THROW(col->ReadValidity(nullptr, Range{10, 2}), SegcoreError);
    EXPECT_THROW(col->ReadValidity(nullptr, Range{0, -1}), SegcoreError);
    Write();
    EXPECT_TRUE(col->ReadValidity(nullptr, Range{0, 1}));
}

TEST_F(VoeColumnTest, UnsupportedVersionFallsBackWithValidRanges) {
    auto output = GetDefaultArrowFileSystem()->OpenOutputStream(path);
    ASSERT_TRUE(output.ok());
    storage::IndexEntryDirectStreamWriter entries(
        std::make_shared<storage::RemoteOutputStream>(
            std::move(output).ValueOrDie()));
    entries.WriteEntry("p0", "ab", 2);
    entries.PutMeta("voe_version", 2);
    entries.PutMeta("voe",
                    nlohmann::json{{fmt::format("validity/{}", a.get()),
                                    {{"p0", {0, 11}}}}});
    entries.Finish();
    EXPECT_FALSE(columns.at(a)->ReadValidity(nullptr, Range{0, 11}));
}

TEST_F(VoeColumnTest, InvalidDirectoryFallsBackBeforeJsonPathLookup) {
    auto output = GetDefaultArrowFileSystem()->OpenOutputStream(path);
    ASSERT_TRUE(output.ok());
    storage::IndexEntryDirectStreamWriter entries(
        std::make_shared<storage::RemoteOutputStream>(
            std::move(output).ValueOrDie()));
    entries.WriteEntry("p0", "a", 1);
    entries.PutMeta("voe", 1);
    entries.Finish();
    EXPECT_FALSE(columns.at(a)->BindJsonArray(nullptr, a.get(), "/path"));
}

TEST_F(VoeColumnTest, MissingStreamDoesNotInvalidateOtherFields) {
    Write(3, false);
    EXPECT_FALSE(columns.at(b)->ReadValidity(nullptr, Range{0, 1}));
    EXPECT_TRUE(columns.at(a)->ReadValidity(nullptr, Range{0, 11}));
}

TEST_F(VoeColumnTest, OpenerCancellationDoesNotAffectSharedReader) {
    Write();
    folly::CancellationSource source;
    OpContext ctx(source.getToken());
    ASSERT_TRUE(columns.at(a)->ReadValidity(&ctx, Range{0, 1}));
    source.requestCancellation();
    EXPECT_THROW(columns.at(a)->ReadValidity(&ctx, Range{0, 1}), SegcoreError);
    EXPECT_TRUE(columns.at(a)->ReadValidity(nullptr, Range{8, 3}));
    EXPECT_TRUE(columns.at(b)->ReadValidity(nullptr, Range{0, 11}));
}

TEST_F(VoeColumnTest, AccessDeniedPropagatesAndAllowsRetry) {
    Write();
    namespace fs = std::filesystem;
    const auto original = fs::status(path).permissions();
    fs::permissions(path, fs::perms::none);
    if (GetDefaultArrowFileSystem()->OpenInputFile(path).ok()) {
        fs::permissions(path, original);
        GTEST_SKIP() << "process can bypass local file permissions";
    }
    try {
        columns.at(a)->ReadValidity(nullptr, Range{0, 1});
        ADD_FAILURE() << "access denied must not fall back to binlog";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), StorageError);
    }
    fs::permissions(path, original);
    EXPECT_TRUE(columns.at(a)->ReadValidity(nullptr, Range{0, 1}));
}

TEST_F(VoeColumnTest, LaterCorruptCellDiscardsRangeAndTake) {
    Write();
    auto column = columns.at(a);
    ASSERT_TRUE(column->ReadValidity(nullptr, Range{0, 8}));
    // A hit on p0 must not have loaded p1. Corrupt both payload bytes,
    // then verify p0 is still cached and p1 fails its first CRC check.
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(file);
    file.seekp(storage::MILVUS_V3_MAGIC_SIZE);
    file.put(0).put(0);
    file.close();
    ASSERT_TRUE(file);
    ASSERT_TRUE(column->ReadValidity(nullptr, Range{0, 8}));
    std::vector<int64_t> offsets((1 << 17) + 2, 0);
    offsets[offsets.size() - 2] = 10;
    EXPECT_FALSE(column->ReadValidity(
        nullptr, OffsetView::From(offsets.data(), offsets.size())));
    EXPECT_FALSE(column->ReadValidity(nullptr, Range{7, 2}));
    EXPECT_TRUE(columns.at(b)->ReadValidity(nullptr, Range{0, 11}));
}

TEST_F(VoeColumnTest, IncorrectRowCoverageFallsBackOnlyForAffectedField) {
    Write(2);
    EXPECT_FALSE(columns.at(a)->ReadValidity(nullptr, Range{0, 1}));
    EXPECT_TRUE(columns.at(b)->ReadValidity(nullptr, Range{0, 11}));
}

}  // namespace
}  // namespace milvus::segcore
