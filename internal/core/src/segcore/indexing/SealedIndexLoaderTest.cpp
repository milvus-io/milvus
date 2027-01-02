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

#include <gtest/gtest.h>
#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <barrier>
#include <filesystem>
#include <future>
#include <initializer_list>
#include <limits>
#include <memory>
#include <numeric>
#include <sstream>
#include <string_view>
#include <vector>

#include "common/Consts.h"
#include "folly/ScopeGuard.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/query/IJsonIndexReader.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/BitmapLoadTestHooks.h"
#include "index/test_utils/ScalarTestData.h"
#include "nlohmann/json.hpp"
#include "segcore/Types.h"
#include "segcore/indexing/SealedIndexLoader.h"
#include "storage/FileWriter.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/Util.h"
#include "storage/artifact/Artifact.h"
#include "storage/artifact/FileSink.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::segcore {
namespace {

class SealedIndexLoaderTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        root_ = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "scalar-translator-XXXXXX",
            "scalar translator test");
        auto storage = std::make_shared<milvus_storage::api::Properties>();
        (*storage)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*storage)[PROPERTY_FS_ROOT_PATH] = std::string(root_->Path());
        storage::FieldDataMeta field{1, 2, 3, 101};
        field.field_schema.set_name("profile[values]");
        field.field_schema.set_data_type(proto::schema::DataType::Array);
        field.field_schema.set_element_type(proto::schema::DataType::VarChar);
        context_ =
            storage::FileManagerContext(field,
                                        storage::IndexMeta{3, 101, 1, 1},
                                        storage::CreateChunkManager(storage),
                                        storage::InitArrowFileSystem(storage));
    }

    LoadIndexInfo
    Info() const {
        LoadIndexInfo info{};
        info.collection_id = 1;
        info.partition_id = 2;
        info.segment_id = 3;
        info.field_id = 101;
        info.field_type = DataType::ARRAY;
        info.element_type = DataType::VARCHAR;
        info.index_id = 1;
        info.index_build_id = 1;
        info.index_version = 1;
        info.index_engine_version = 3;
        info.num_rows = 4;
        info.index_params = {{index::INDEX_TYPE, index::HYBRID_INDEX_TYPE},
                             {index::SCALAR_INDEX_ENGINE_VERSION, "3"}};
        info.warmup_policy = "disable";
        return info;
    }

    std::shared_ptr<storage::LocalDirectory> root_;
    storage::FileManagerContext context_;
};

class SealedSortedVersionTest : public SealedIndexLoaderTest,
                                public ::testing::WithParamInterface<int> {};

TEST_P(SealedSortedVersionTest,
       NestedHybridMetadataResolvesStandaloneAndSelectedSortFiles) {
    const std::vector<std::string_view> values{
        "alpha", "beta", "beta", "gamma"};
    const index::ScalarBuildBatch<std::string_view> batch{values, {}};
    const Config params{{"field_type", DataType::ARRAY},
                        {"value_type", DataType::VARCHAR},
                        {"element_type", DataType::VARCHAR},
                        {"nested", true},
                        {"nullable", false},
                        {index::SCALAR_INDEX_ENGINE_VERSION, GetParam()}};
    auto builder = index::BuilderRegistry<
                       index::ScalarBuildInput<std::string_view>>::Instance()
                       .Create(index::families::kSort, params);
    auto artifact = std::move(*builder).Build({std::span(&batch, 1)});
    storage::MemFileManagerImpl manager(context_);
    for (const bool selector : {false, true}) {
        SCOPED_TRACE(selector);
        const auto name = index::PackedScalarIndexFileName(
            selector ? index::ScalarIndexType::HYBRID
                     : index::ScalarIndexType::STLSORT);
        auto writer = manager.CreateIndexEntryWriterUnified(name);
        artifact->Serialize(*writer);
        if (selector)
            writer->PutMeta(
                index::INDEX_TYPE,
                static_cast<uint8_t>(index::ScalarIndexType::STLSORT));
        writer->Finish();
        auto info = Info();
        info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] =
            std::to_string(GetParam());
        info.index_files = {manager.GetRemoteIndexObjectPrefix() + "/" + name};
        info.index_size = writer->GetTotalBytesWritten();
        auto input = manager.OpenInputStream(info.index_files.front());
        auto packed = storage::IndexEntryReader::Open(input, input->Size());
        EXPECT_EQ(packed->IndexMeta().contains(index::INDEX_TYPE), selector);
        for (const bool async : {false, true}) {
            SCOPED_TRACE(async);
            context_.use_async_load = async;
            Config config(info.index_params);
            config["nested"] = true;
            std::unique_ptr<SealedIndexLoader> translator;
            {
                auto construction_info = info;
                folly::CancellationSource cancel;
                OpContext creation(cancel.getToken());
                creation.runtime_load_priority = LoadSchedulingPriority::Low;
                translator =
                    std::make_unique<SealedIndexLoader>(&construction_info,
                                                        tracer::TraceContext{},
                                                        context_,
                                                        config,
                                                        &creation);
                cancel.requestCancellation();
            }
            EXPECT_EQ(translator->Family(), index::families::kSort);
            EXPECT_EQ(translator->ValueType(), DataType::VARCHAR);
            OpContext load;
            auto owner = translator->CreateIndex(&load);
            // Readers share the Index after both construction inputs and the
            // loader are gone, including concurrent first use of the Index.
            // Each request owns its context and reader.
            translator.reset();
            constexpr int kReaders = 8;
            std::barrier start(kReaders);
            std::vector<std::future<void>> queries;
            for (int reader_id = 0; reader_id < kReaders; ++reader_id) {
                queries.push_back(
                    std::async(std::launch::async, [&, reader_id] {
                        start.arrive_and_wait();
                        for (int iteration = 0; iteration < 32; ++iteration) {
                            OpContext query;
                            auto reader = owner->CreateReader(&query);
                            const auto* predicate = dynamic_cast<
                                const index::IScalarPredicateReader<
                                    std::string_view>*>(reader.get());
                            ASSERT_NE(predicate, nullptr);
                            const bool beta = (reader_id + iteration) % 2 == 0;
                            const std::string_view key =
                                beta ? "beta" : "gamma";
                            const auto hits = predicate->In(1, &key);
                            ASSERT_EQ(hits.size(), 4);
                            EXPECT_EQ(hits.count(), beta ? 2 : 1);
                            EXPECT_FALSE(hits[0]);
                            EXPECT_EQ(hits[1], beta);
                            EXPECT_EQ(hits[2], beta);
                            EXPECT_EQ(hits[3], !beta);
                        }
                    }));
            }
            for (auto& query : queries) {
                query.get();
            }

            auto request_reader = owner->CreateReader(&load);
            const auto* reader = request_reader.get();
            ASSERT_NE(reader, nullptr);
            EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
            EXPECT_EQ(reader->Count(), 4);
            const auto* predicate = dynamic_cast<
                const index::IScalarPredicateReader<std::string_view>*>(reader);
            ASSERT_NE(predicate, nullptr);
            const std::string_view key = "beta";
            const auto hits = predicate->In(1, &key);
            ASSERT_EQ(hits.size(), 4);
            EXPECT_FALSE(hits[0]);
            EXPECT_TRUE(hits[1]);
            EXPECT_TRUE(hits[2]);
            EXPECT_FALSE(hits[3]);

            // A later reader also needs no data from the destroyed input.
            request_reader.reset();
            auto later_reader = owner->CreateReader(&load);
            const auto* later_predicate = dynamic_cast<
                const index::IScalarPredicateReader<std::string_view>*>(
                later_reader.get());
            ASSERT_NE(later_predicate, nullptr);
            const auto later_hits = later_predicate->In(1, &key);
            ASSERT_EQ(later_hits.size(), 4);
            EXPECT_EQ(later_hits.count(), 2);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(ScalarEngine,
                         SealedSortedVersionTest,
                         ::testing::Values(3, 6, 7));

// A bit-sliced index has no V1/V2 file: the loader opens it as a packed V3
// file whatever scalar index engine version the load request carries.
TEST_F(SealedIndexLoaderTest, BsiLoadsThePackedFileForEveryEngineVersion) {
    constexpr int64_t lowest = std::numeric_limits<int64_t>::min();
    constexpr int64_t highest = std::numeric_limits<int64_t>::max();
    // Row 2 is NULL; no valid row holds 7.
    const std::vector<int64_t> values{lowest, -1, 7, highest, 0};
    const bool valid[] = {true, true, false, true, true};
    const index::ScalarBuildBatch<int64_t> batch{
        values, ValidityView::FromExpanded(valid)};
    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<int64_t>>::Instance()
            .Create(index::families::kBsi, Config::object());
    auto artifact = std::move(*builder).Build({std::span(&batch, 1)});
    storage::MemFileManagerImpl manager(context_);
    const auto name =
        index::PackedScalarIndexFileName(index::ScalarIndexType::BSI);
    auto writer = manager.CreateIndexEntryWriterUnified(name);
    artifact->Serialize(*writer);
    writer->Finish();

    for (const char* version : {"1", "3"}) {
        for (const bool async : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "version=" << version << ", async=" << async);
            auto info = Info();
            info.field_type = DataType::INT64;
            info.element_type = DataType::NONE;
            info.num_rows = values.size();
            info.index_params = {{index::INDEX_TYPE, index::BSI_INDEX_TYPE},
                                 {index::SCALAR_INDEX_ENGINE_VERSION, version}};
            info.index_files = {manager.GetRemoteIndexObjectPrefix() + "/" +
                                name};
            info.index_size = writer->GetTotalBytesWritten();
            context_.use_async_load = async;
            const Config config(info.index_params);
            SealedIndexLoader translator(
                &info, tracer::TraceContext{}, context_, config);
            EXPECT_EQ(translator.Family(), index::families::kBsi);
            EXPECT_EQ(translator.ValueType(), DataType::INT64);

            OpContext load;
            const auto owner = translator.CreateIndex(&load);
            const auto reader = owner->CreateReader(&load);
            ASSERT_NE(reader, nullptr);
            EXPECT_EQ(reader->CoordDomain(), index::Domain::Row);
            ASSERT_EQ(reader->Count(), 5);
            const auto* predicate =
                dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
                    reader.get());
            const auto* nulls =
                dynamic_cast<const index::INullReader*>(reader.get());
            ASSERT_NE(predicate, nullptr);
            ASSERT_NE(nulls, nullptr);

            const auto expect_rows = [](const TargetBitmap& hits,
                                        std::initializer_list<size_t> rows) {
                ASSERT_EQ(hits.size(), 5);
                for (size_t row = 0; row < hits.size(); ++row) {
                    EXPECT_EQ(
                        hits[row],
                        std::find(rows.begin(), rows.end(), row) != rows.end())
                        << "row " << row;
                }
            };
            expect_rows(predicate->In(1, &lowest), {0});
            expect_rows(predicate->In(1, &highest), {3});
            const int64_t null_only = 7;
            expect_rows(predicate->In(1, &null_only), {});
            expect_rows(predicate->NotIn(1, &lowest), {1, 3, 4});
            expect_rows(
                predicate->Range(highest, index::CompareOp::GreaterEqual), {3});
            expect_rows(predicate->Range(lowest, index::CompareOp::LessEqual),
                        {0});
            expect_rows(predicate->Range(lowest, false, highest, false),
                        {1, 4});
            expect_rows(predicate->Range(lowest, true, highest, true),
                        {0, 1, 3, 4});
            expect_rows(nulls->IsNull(), {2});
            expect_rows(nulls->IsNotNull(), {0, 1, 3, 4});
        }
    }
}

TEST_F(SealedIndexLoaderTest, MarisaCreatesIndexBeforeLoadingRequestStorage) {
    const std::vector<std::string_view> values{
        "alpha", "beta", "beta", "gamma"};
    const index::ScalarBuildBatch<std::string_view> batch{values, {}};
    const Config params{{"field_type", DataType::VARCHAR},
                        {"value_type", DataType::VARCHAR},
                        {"nullable", false}};
    auto builder = index::BuilderRegistry<
                       index::ScalarBuildInput<std::string_view>>::Instance()
                       .Create(index::families::kMarisa, params);
    auto artifact = std::move(*builder).Build({std::span(&batch, 1)});
    storage::MemFileManagerImpl manager(context_);
    const auto name =
        index::PackedScalarIndexFileName(index::ScalarIndexType::MARISA);
    auto writer = manager.CreateIndexEntryWriterUnified(name);
    artifact->Serialize(*writer);
    writer->Finish();
    auto info = Info();
    info.field_type = DataType::VARCHAR;
    info.element_type = DataType::NONE;
    info.index_params[index::INDEX_TYPE] = index::MARISA_TRIE;
    info.index_files = {manager.GetRemoteIndexObjectPrefix() + "/" + name};
    info.index_size = writer->GetTotalBytesWritten();
    for (const bool async : {false, true}) {
        context_.use_async_load = async;
        auto translator = std::make_unique<SealedIndexLoader>(
            &info, tracer::TraceContext{}, context_, Config(info.index_params));
        ASSERT_EQ(translator->Family(), index::families::kMarisa);
        auto index = translator->CreateIndex(nullptr);
        translator.reset();
        EXPECT_EQ(index->Metadata().count, 4);
        OpContext context;
        auto reader = index->CreateReader(&context);
        index.reset();
        const auto* predicate = dynamic_cast<
            const index::IScalarPredicateReader<std::string_view>*>(
            reader.get());
        ASSERT_NE(predicate, nullptr);
        const std::string_view key = "beta";
        const auto hits = predicate->In(1, &key);
        EXPECT_EQ(hits.size(), 4);
        EXPECT_EQ(hits.count(), 2);
        EXPECT_TRUE(hits[1]);
        EXPECT_TRUE(hits[2]);
    }
}

// Only a persisted integer version of 1 proves compatibility, regardless of request parameters.
TEST(JsonProjectionValidityTest, OnlyVersionOneIsCompatible) {
    using namespace index::families;
    struct Case {
        std::string_view requested;
        std::string_view resolved;
    };
    for (const auto& [requested, resolved] : {Case{kInverted, kInverted},
                                              Case{kSort, kSort},
                                              Case{kHybrid, kInverted},
                                              Case{kHybrid, kSort},
                                              Case{kHybrid, kBitmap},
                                              Case{kNgram, kNgram}}) {
        SCOPED_TRACE(::testing::Message() << requested << "/" << resolved);
        const Config params{
            {"field_type", DataType::JSON},
            {JSON_CAST_TYPE, requested == kNgram ? "VARCHAR" : "ARRAY_DOUBLE"},
            {index::JSON_PROJECTION_VALIDITY_VERSION, 1}};
        auto is_incompatible = [&](const nlohmann::json* metadata) {
            return index::HasIncompatibleJsonProjectionValidity(
                requested, resolved, params, metadata, resolved == kBitmap);
        };
        EXPECT_TRUE(is_incompatible(nullptr));
        auto metadata = nlohmann::json::object();
        EXPECT_TRUE(is_incompatible(&metadata));
        auto& version = metadata[index::JSON_PROJECTION_VALIDITY_VERSION];
        version = 1;
        EXPECT_FALSE(is_incompatible(&metadata));
        version = 1u;
        EXPECT_FALSE(is_incompatible(&metadata));
        version = 2;
        EXPECT_TRUE(is_incompatible(&metadata));
        version = std::numeric_limits<uint64_t>::max();
        EXPECT_TRUE(is_incompatible(&metadata));
        for (const auto& invalid :
             nlohmann::json::array({nullptr, true, "1", 1.0, 0, 0u, -1})) {
            version = invalid;
            EXPECT_THROW(is_incompatible(&metadata), SegcoreError);
        }
    }
}

// A missing BITMAP validity entry disqualifies even V1 and must not hide malformed metadata.
TEST(JsonProjectionValidityTest, ArrayBitmapRequiresExplicitValidity) {
    using namespace index::families;
    const Config params{{"field_type", DataType::JSON},
                        {JSON_CAST_TYPE, "ARRAY_DOUBLE"}};
    nlohmann::json metadata{{index::JSON_PROJECTION_VALIDITY_VERSION, 1}};
    EXPECT_TRUE(index::HasIncompatibleJsonProjectionValidity(
        kHybrid, kBitmap, params, &metadata, false));
    metadata[index::JSON_PROJECTION_VALIDITY_VERSION] = "1";
    EXPECT_THROW(index::HasIncompatibleJsonProjectionValidity(
                     kHybrid, kBitmap, params, &metadata, false),
                 SegcoreError);
}

// Scalar JSON predicates and native fields do not require the array lookup marker.
TEST(JsonProjectionValidityTest, UnaffectedProjectionsRemainEligible) {
    using namespace index::families;
    Config params{{"field_type", DataType::JSON}, {JSON_CAST_TYPE, "DOUBLE"}};
    EXPECT_FALSE(index::HasIncompatibleJsonProjectionValidity(
        kInverted, kInverted, params, nullptr, false));
    EXPECT_FALSE(index::HasIncompatibleJsonProjectionValidity(
        kSort, kSort, params, nullptr, false));
    params[JSON_CAST_TYPE] = "VARCHAR";
    EXPECT_FALSE(index::HasIncompatibleJsonProjectionValidity(
        kHybrid, kBitmap, params, nullptr, false));
    params["field_type"] = DataType::ARRAY;
    EXPECT_FALSE(index::HasIncompatibleJsonProjectionValidity(
        kHybrid, kBitmap, params, nullptr, false));
    params["field_type"] = DataType::VARCHAR;
    EXPECT_FALSE(index::HasIncompatibleJsonProjectionValidity(
        kNgram, kNgram, params, nullptr, false));
}

// An intentionally incomplete null sidecar makes the two paths observable:
// trusting the sidecar keeps row 1, while reconstruction removes it. Only
// the test labels this legacy fixture as a newer build.
TEST_F(SealedIndexLoaderTest, JsonScalarValidityUsesOriginalBuildVersion) {
    const auto& backend = index::test::ScalarReaderBackends().Get<double>(
        "JsonProjectedInvertedDouble");
    index::test::ScalarTestData<double> data({1.0, 0.0, 2.0, 0.0});
    data.validity.reset(1);
    data.validity.reset(3);
    const index::test::ScalarTestInput<double> input(data);
    auto artifact = backend.Build(
        input.View(),
        {.row_count = 4,
         .values = {{"non_exist_offsets", std::vector<size_t>{3}}}});
    auto files = index::test::SerializeV3(*artifact);
    auto& offsets = files.entries.at(index::INDEX_NULL_OFFSET);
    ASSERT_EQ(offsets.size(), 2 * sizeof(size_t));
    offsets.erase(offsets.begin(), offsets.begin() + sizeof(size_t));

    storage::MemFileManagerImpl manager(context_);
    const auto name =
        index::PackedScalarIndexFileName(index::ScalarIndexType::INVERTED);
    auto writer = manager.CreateIndexEntryWriterUnified(name);
    for (const auto& [key, bytes] : files.entries) {
        writer->WriteEntry(key, bytes.data(), bytes.size());
    }
    for (const auto& [key, value] : files.metadata) {
        writer->PutMeta(key, value);
    }
    writer->Finish();

    auto info = Info();
    info.field_type = DataType::JSON;
    info.element_type = DataType::NONE;
    info.index_files = {manager.GetRemoteIndexObjectPrefix() + "/" + name};
    info.index_size = writer->GetTotalBytesWritten();
    info.index_params = {{index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
                         {JSON_PATH, "/a"},
                         {JSON_CAST_TYPE, "DOUBLE"}};
    struct Case {
        int build;
        int param;
        bool trust;
    };
    for (bool async : {false, true}) {
        SCOPED_TRACE(async);
        context_.use_async_load = async;
        for (const auto tc : {Case{0, 6, false},
                              Case{3, 3, false},
                              Case{4, 4, false},
                              Case{5, 5, true},
                              Case{6, 6, true},
                              Case{7, 7, true},
                              Case{8, 8, false},
                              Case{6, 5, false}}) {
            SCOPED_TRACE(::testing::Message()
                         << "build=" << tc.build << " param=" << tc.param);
            info.scalar_index_build_version = tc.build;
            info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] =
                std::to_string(tc.param);
            SealedIndexLoader loader(&info,
                                     tracer::TraceContext{},
                                     context_,
                                     Config(info.index_params));
            auto owner = loader.CreateIndex(nullptr);
            auto reader = owner->CreateReader(nullptr);
            auto* json =
                dynamic_cast<const index::IJsonIndexReader*>(reader.get());
            ASSERT_NE(json, nullptr);
            EXPECT_EQ(json->Exists("/a").count(), 3);
            auto scalar =
                json->Resolve("/a", JsonCastType::FromString("DOUBLE"));
            auto* nulls = dynamic_cast<const index::INullReader*>(scalar.get());
            ASSERT_NE(nulls, nullptr);
            auto valid = nulls->IsNotNull();
            EXPECT_EQ(valid.count(), tc.trust ? 3 : 2);
            EXPECT_EQ(valid[1], tc.trust);
            EXPECT_FALSE(valid[3]);
        }
    }
}

TEST_F(SealedIndexLoaderTest, BitmapWriterKeepsReservationAcrossEviction) {
    using index::test::last_bitmap_slot;
    using index::test::last_frozen_writer_capacity;
    using storage::FileWriter;
    const auto mode = FileWriter::GetMode();
    const auto original = FileWriter::GetBufferSize();
    auto restore = folly::makeGuard([&] {
        FileWriter::Configure(mode, original);
        last_bitmap_slot.reset();
        last_frozen_writer_capacity = 0;
    });
    std::vector<int64_t> values(DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND + 1);
    std::iota(values.begin(), values.end(), 0);
    const index::ScalarBuildBatch<int64_t> batch{values, {}};
    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<int64_t>>::Instance()
            .Create(index::families::kBitmap, Config::object());
    auto artifact = std::move(*builder).Build({std::span(&batch, 1)});

    for (const bool packed : {false, true}) {
        auto info = Info();
        info.field_type = DataType::INT64;
        info.element_type = DataType::NONE;
        info.num_rows = values.size();
        info.enable_mmap = true;
        info.mmap_dir_path = root_->Path();
        info.index_params = {
            {index::INDEX_TYPE, index::BITMAP_INDEX_TYPE},
            {index::SCALAR_INDEX_ENGINE_VERSION, packed ? "3" : "2"}};
        if (packed) {
            storage::MemFileManagerImpl manager(context_);
            const auto name = index::PackedScalarIndexFileName(
                index::ScalarIndexType::BITMAP);
            auto writer = manager.CreateIndexEntryWriterUnified(name);
            artifact->Serialize(*writer);
            writer->Finish();
            info.index_files = {manager.GetRemoteIndexObjectPrefix() + "/" +
                                name};
            info.index_size = writer->GetTotalBytesWritten();
        } else {
            storage::V1DiskSink sink(context_);
            artifact->Serialize(sink);
            const auto stats = sink.Finish();
            for (const auto& file : stats.Files()) {
                info.index_files.push_back(file.file_name);
                info.index_size += file.file_size;
            }
        }
        for (const bool async : {true, false}) {
            if (!packed && !async)
                continue;
            SCOPED_TRACE(::testing::Message()
                         << "packed=" << packed << " async=" << async);
            context_.use_async_load = async;
            constexpr size_t reserved = 8192;
            FileWriter::Configure(mode, reserved);
            SealedIndexLoader loader(&info,
                                     tracer::TraceContext{},
                                     context_,
                                     Config(info.index_params));
            FileWriter::Configure(mode, 16384);
            last_frozen_writer_capacity = 0;
            auto owner = loader.CreateIndex(nullptr);
            auto slot = last_bitmap_slot.lock();
            ASSERT_NE(slot, nullptr);
            ASSERT_FALSE(slot->IsCached(0));
            EXPECT_EQ(last_frozen_writer_capacity.load(), 0);

            owner->CreateReader(nullptr)->Prefetch();
            EXPECT_EQ(last_frozen_writer_capacity.exchange(0), reserved);
            ASSERT_TRUE(slot->ManualEvictAll());
            FileWriter::Configure(mode, 32768);
            owner->CreateReader(nullptr)->Prefetch();
            EXPECT_EQ(last_frozen_writer_capacity.load(), reserved);
        }
    }
}

TEST_F(SealedIndexLoaderTest, PackedScalarLoadRequiresActualFileMetadata) {
    for (const auto type : {DataType::INT16,
                            DataType::INT32,
                            DataType::INT64,
                            DataType::VARCHAR}) {
        SCOPED_TRACE(static_cast<int>(type));
        auto info = Info();
        info.field_type = type;
        info.element_type = DataType::NONE;
        info.index_size = 1024;
        info.load_resource_request =
            LoadResourceRequest{2048, 512, 1024, 128, true};
        Config config(info.index_params);
        try {
            SealedIndexLoader translator(
                &info, tracer::TraceContext{}, context_, config);
            FAIL() << "an explicit resource estimate cannot replace packed "
                      "file metadata";
        } catch (const SegcoreError& error) {
            EXPECT_NE(std::string(error.what()).find("one V3 file"),
                      std::string::npos);
        }
    }
}

TEST_F(SealedIndexLoaderTest,
       SkipsLegacyStructSubFieldIndexesAndAcceptsCompatibleOnes) {
    const std::vector<std::string_view> values{
        "alpha", "beta", "beta", "gamma"};
    const index::ScalarBuildBatch<std::string_view> batch{values, {}};
    storage::MemFileManagerImpl manager(context_);

    auto write_v3 = [&](const std::string& file_name,
                        const storage::Artifact& artifact,
                        std::optional<index::ScalarIndexType> hybrid_selector,
                        bool strip_is_nested,
                        std::optional<bool> override_is_nested = std::nullopt) {
        index::test::TestArtifactData data = index::test::SerializeV3(artifact);
        if (strip_is_nested) {
            data.metadata.erase("is_nested");
        }
        if (override_is_nested.has_value()) {
            data.metadata["is_nested"] = *override_is_nested;
        }
        if (hybrid_selector.has_value()) {
            data.metadata[index::INDEX_TYPE] =
                static_cast<uint8_t>(*hybrid_selector);
        }
        auto writer = manager.CreateIndexEntryWriterUnified(file_name);
        for (const auto& [entry_name, bytes] : data.entries) {
            writer->WriteEntry(entry_name, bytes.data(), bytes.size());
        }
        for (const auto& [key, val] : data.metadata) {
            writer->PutMeta(key, val);
        }
        writer->Finish();
        return std::pair<std::string, int64_t>{
            manager.GetRemoteIndexObjectPrefix() + "/" + file_name,
            static_cast<int64_t>(writer->GetTotalBytesWritten())};
    };

    auto build_artifact = [&](const std::string& family, bool nested) {
        const Config params{{index::FIELD_ID, int64_t{101}},
                            {"field_type", DataType::ARRAY},
                            {"value_type", DataType::VARCHAR},
                            {"element_type", DataType::VARCHAR},
                            {"nested", nested},
                            {"nullable", false}};
        auto builder =
            index::BuilderRegistry<
                index::ScalarBuildInput<std::string_view>>::Instance()
                .Create(family, params);
        return std::move(*builder).Build({std::span(&batch, 1)});
    };

    // 1. Legacy V3 HYBRID->BITMAP, BITMAP, SORT, and INVERTED (v3) without
    // is_nested on StructArray sub-field must be skipped cleanly.
    struct LegacyCase {
        std::string name;
        std::string index_type;
        std::string build_family;
        std::optional<index::ScalarIndexType> hybrid_selector;
        int scalar_version;
        bool strip_is_nested;
        bool expect_skipped;
    };
    const std::vector<LegacyCase> cases = {
        {"LegacyBitmap",
         index::BITMAP_INDEX_TYPE,
         index::families::kBitmap,
         std::nullopt,
         3,
         true,
         true},
        {"LegacyHybridBitmap",
         index::HYBRID_INDEX_TYPE,
         index::families::kBitmap,
         index::ScalarIndexType::BITMAP,
         3,
         true,
         true},
        {"LegacySort",
         index::ASCENDING_SORT,
         index::families::kSort,
         std::nullopt,
         3,
         true,
         true},
        {"LegacyInvertedV3",
         index::INVERTED_INDEX_TYPE,
         index::families::kInverted,
         std::nullopt,
         3,
         true,
         false},
        {"LegacyInvertedV4",
         index::INVERTED_INDEX_TYPE,
         index::families::kInverted,
         std::nullopt,
         4,
         true,
         false},
        {"NewInvertedV3WithMeta",
         index::INVERTED_INDEX_TYPE,
         index::families::kInverted,
         std::nullopt,
         3,
         false,
         false},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.name);
        auto artifact = build_artifact(tc.build_family, true);
        const auto [remote_file, bytes] = write_v3(
            tc.name + ".v3", *artifact, tc.hybrid_selector, tc.strip_is_nested);
        auto info = Info();
        info.index_files = {remote_file};
        info.index_size = bytes;
        info.index_params[index::INDEX_TYPE] = tc.index_type;
        info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] =
            std::to_string(tc.scalar_version);
        Config config(info.index_params);
        config["nested"] = true;
        SealedIndexLoader loader(
            &info, tracer::TraceContext{}, context_, config);
        EXPECT_EQ(loader.IsSkipped(), tc.expect_skipped);
        auto index = loader.CreateIndex(nullptr);
        if (tc.expect_skipped) {
            EXPECT_EQ(index, nullptr);
            EXPECT_FALSE(loader.Caps().predicate);
            EXPECT_FALSE(loader.Caps().pattern_match);
            EXPECT_FALSE(loader.Caps().nested);
        } else {
            ASSERT_NE(index, nullptr);
            auto reader = index->CreateReader(nullptr);
            ASSERT_NE(reader, nullptr);
            EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
        }
    }

    // 2. Ordinary (non-struct) scalar/ARRAY without is_nested remains usable
    // as Row.
    {
        const Config scalar_params{{"field_type", DataType::VARCHAR},
                                   {"value_type", DataType::VARCHAR},
                                   {"nested", false},
                                   {"nullable", false}};
        auto builder =
            index::BuilderRegistry<
                index::ScalarBuildInput<std::string_view>>::Instance()
                .Create(index::families::kBitmap, scalar_params);
        auto artifact = std::move(*builder).Build({std::span(&batch, 1)});
        const auto [remote_file, bytes] =
            write_v3("OrdinaryScalarBitmap.v3",
                     *artifact,
                     index::ScalarIndexType::BITMAP,
                     true);
        auto info = Info();
        info.field_type = DataType::VARCHAR;
        info.element_type = DataType::NONE;
        info.index_files = {remote_file};
        info.index_size = bytes;
        Config config(info.index_params);
        config["nested"] = false;
        SealedIndexLoader loader(
            &info, tracer::TraceContext{}, context_, config);
        EXPECT_FALSE(loader.IsSkipped());
        auto index = loader.CreateIndex(nullptr);
        ASSERT_NE(index, nullptr);
        auto reader = index->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->CoordDomain(), index::Domain::Row);
    }

    // 3. V3 INVERTED with explicit is_nested=false (written by 2.6 stepping-stone)
    // must be skipped even at scalar_version=3.
    {
        auto artifact = build_artifact(index::families::kInverted, true);
        const auto [remote_file, bytes] = write_v3("SteppingStoneInvertedV3.v3",
                                                   *artifact,
                                                   std::nullopt,
                                                   false,
                                                   false);
        auto info = Info();
        info.index_files = {remote_file};
        info.index_size = bytes;
        info.index_params[index::INDEX_TYPE] = index::INVERTED_INDEX_TYPE;
        info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
        Config config(info.index_params);
        config["nested"] = true;
        SealedIndexLoader loader(
            &info, tracer::TraceContext{}, context_, config);
        EXPECT_TRUE(loader.IsSkipped());
        EXPECT_EQ(loader.CreateIndex(nullptr), nullptr);
    }

    // 4. Any index marked legacy_row_domain=true skips before any S3/disk I/O.
    for (const auto& index_type : {index::BITMAP_INDEX_TYPE,
                                   index::ASCENDING_SORT,
                                   index::INVERTED_INDEX_TYPE,
                                   index::HYBRID_INDEX_TYPE}) {
        SCOPED_TRACE(index_type);
        auto info = Info();
        info.index_files = {"nonexistent/should_not_open_s3.v3"};
        info.index_size = 0;
        info.index_params[index::INDEX_TYPE] = index_type;
        info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] = "3";
        info.index_params[index::LEGACY_ROW_DOMAIN_KEY] = "true";
        Config config(info.index_params);
        config["nested"] = true;
        SealedIndexLoader loader(
            &info, tracer::TraceContext{}, context_, config);
        EXPECT_TRUE(loader.IsSkipped());
        EXPECT_EQ(loader.CreateIndex(nullptr), nullptr);
    }
}

TEST_F(SealedIndexLoaderTest,
       SkipsLegacyV1V2StructSubFieldIndexesAndAcceptsCompatibleOnes) {
    const std::vector<std::string_view> values{
        "alpha", "beta", "beta", "gamma"};
    const index::ScalarBuildBatch<std::string_view> batch{values, {}};

    auto build_artifact = [&](const std::string& family, bool nested) {
        const Config params{{index::FIELD_ID, int64_t{101}},
                            {"field_type", DataType::ARRAY},
                            {"value_type", DataType::VARCHAR},
                            {"element_type", DataType::VARCHAR},
                            {"nested", nested},
                            {"nullable", false}};
        auto builder =
            index::BuilderRegistry<
                index::ScalarBuildInput<std::string_view>>::Instance()
                .Create(family, params);
        return std::move(*builder).Build({std::span(&batch, 1)});
    };

    enum class MetaMode {
        Keep,
        EraseBitmapMeta,
        StripBitmapNested,
        JsonBitmapNested,
        EraseSortNested,
    };

    struct LegacyV1V2Case {
        std::string name;
        std::string index_type;
        std::string build_family;
        int scalar_version;
        MetaMode meta_mode;
        bool expect_skipped;
    };

    const std::vector<LegacyV1V2Case> cases = {
        {"LegacyV2BitmapMissingMeta",
         index::BITMAP_INDEX_TYPE,
         index::families::kBitmap,
         2,
         MetaMode::EraseBitmapMeta,
         true},
        {"LegacyV2BitmapWithoutNestedFlag",
         index::BITMAP_INDEX_TYPE,
         index::families::kBitmap,
         2,
         MetaMode::StripBitmapNested,
         true},
        {"LegacyV2BitmapYamlNested",
         index::BITMAP_INDEX_TYPE,
         index::families::kBitmap,
         2,
         MetaMode::Keep,
         false},
        {"LegacyV2BitmapJsonNested",
         index::BITMAP_INDEX_TYPE,
         index::families::kBitmap,
         2,
         MetaMode::JsonBitmapNested,
         false},
        {"LegacyV2SortWithoutNestedFlag",
         index::ASCENDING_SORT,
         index::families::kSort,
         2,
         MetaMode::EraseSortNested,
         true},
        {"LegacyV2SortWithNestedFlag",
         index::ASCENDING_SORT,
         index::families::kSort,
         2,
         MetaMode::Keep,
         false},
        {"LegacyV2InvertedV2",
         index::INVERTED_INDEX_TYPE,
         index::families::kInverted,
         2,
         MetaMode::Keep,
         true},
    };

    int64_t next_build_id = 100;
    for (const auto& tc : cases) {
        auto artifact = build_artifact(tc.build_family, true);
        index::test::TestArtifactData data =
            index::test::SerializeV1V2(*artifact);
        switch (tc.meta_mode) {
            case MetaMode::Keep:
                break;
            case MetaMode::EraseBitmapMeta:
                data.entries.erase(std::string(index::BITMAP_INDEX_META));
                break;
            case MetaMode::StripBitmapNested: {
                const auto& encoded =
                    data.entries.at(std::string(index::BITMAP_INDEX_META));
                const std::string text(encoded.begin(), encoded.end());
                auto yaml = YAML::Load(text);
                yaml.remove("is_nested_index");
                std::stringstream stream;
                stream << yaml;
                const auto updated = stream.str();
                data.entries[std::string(index::BITMAP_INDEX_META)] =
                    std::vector<uint8_t>(updated.begin(), updated.end());
                break;
            }
            case MetaMode::JsonBitmapNested: {
                const auto& encoded =
                    data.entries.at(std::string(index::BITMAP_INDEX_META));
                const std::string text(encoded.begin(), encoded.end());
                const auto yaml = YAML::Load(text);
                const nlohmann::json json{
                    {index::BITMAP_INDEX_LENGTH,
                     yaml[index::BITMAP_INDEX_LENGTH].as<size_t>()},
                    {index::BITMAP_INDEX_NUM_ROWS,
                     yaml[index::BITMAP_INDEX_NUM_ROWS].as<size_t>()},
                    {"is_nested_index", true},
                };
                const auto updated = json.dump();
                data.entries[std::string(index::BITMAP_INDEX_META)] =
                    std::vector<uint8_t>(updated.begin(), updated.end());
                break;
            }
            case MetaMode::EraseSortNested:
                data.entries.erase("is_nested_index");
                break;
        }

        for (const bool async : {false, true}) {
            SCOPED_TRACE(tc.name + (async ? "_async" : "_sync"));
            auto case_context = context_;
            case_context.indexMeta.build_id = next_build_id++;
            case_context.use_async_load = async;
            storage::V1DiskSink sink(case_context);
            for (const auto& [entry_name, bytes] : data.entries) {
                sink.WriteEntry(entry_name, bytes.data(), bytes.size());
            }
            const auto stats = sink.Finish();
            std::vector<std::string> remote_files;
            int64_t total_bytes = 0;
            for (const auto& file : stats.Files()) {
                remote_files.push_back(file.file_name);
                total_bytes += static_cast<int64_t>(file.file_size);
            }

            auto info = Info();
            info.index_build_id = case_context.indexMeta.build_id;
            info.index_engine_version = tc.scalar_version;
            info.index_files = std::move(remote_files);
            info.index_size = total_bytes;
            info.index_params[index::INDEX_TYPE] = tc.index_type;
            info.index_params[index::SCALAR_INDEX_ENGINE_VERSION] =
                std::to_string(tc.scalar_version);
            Config config(info.index_params);
            config["nested"] = true;
            SealedIndexLoader loader(
                &info, tracer::TraceContext{}, case_context, config);
            EXPECT_EQ(loader.IsSkipped(), tc.expect_skipped);
            auto index = loader.CreateIndex(nullptr);
            if (tc.expect_skipped) {
                EXPECT_EQ(index, nullptr);
                EXPECT_FALSE(loader.Caps().predicate);
                EXPECT_FALSE(loader.Caps().pattern_match);
                EXPECT_FALSE(loader.Caps().nested);
            } else {
                ASSERT_NE(index, nullptr);
                auto reader = index->CreateReader(nullptr);
                ASSERT_NE(reader, nullptr);
                EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
            }
        }
    }
}

}  // namespace
}  // namespace milvus::segcore
