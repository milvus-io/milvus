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

#include "index/test_utils/AvocetTestBackends.h"
#include "index/test_utils/IndexCacheTestUtils.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <latch>
#include <thread>
#include "config/ConfigKnowhere.h"
#include "folly/ScopeGuard.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "knowhere/thread_pool.h"
#include <memory>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "common/Array.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/PackedIndexLoad.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/scalar/inverted/InvertedIndexBuilder.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "indexbuilder/BuildSession.h"
#include "indexbuilder/index_c.h"
#include "segcore/segment_c.h"
#include <cstdlib>
#include "indexbuilder/IndexBuildCapiAdapter.h"
#include "knowhere/version.h"
#include "segcore/indexing/TextMatchIndexLoader.h"
#include "storage/InsertData.h"
#include "storage/LocalChunkManager.h"
#include "storage/PayloadReader.h"
#include "storage/Util.h"
#include "milvus-storage/properties.h"
#include "storage/artifact/LocalDirectory.h"
#include "test_utils/Constants.h"
#include "test_utils/ManifestTestUtil.h"

namespace milvus::indexbuilder {
namespace {

namespace schemapb = milvus::proto::schema;

class BuildSessionTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        remote_ = storage::LocalDirectory::CreateOwned(
            TestRemotePath, "build_session_XXXXXX", "build session test");
    }

    proto::indexcgo::BuildIndexInfo
    BuildInfo(schemapb::DataType field_type,
              const char* index_type,
              int64_t row_count,
              int32_t engine_version) const {
        proto::indexcgo::BuildIndexInfo info;
        info.set_collectionid(1);
        info.set_partitionid(2);
        info.set_segmentid(3);
        info.set_buildid(1000);
        info.set_index_version(1);
        info.set_num_rows(row_count);
        info.set_current_scalar_index_version(engine_version);
        auto* schema = info.mutable_field_schema();
        schema->set_fieldid(101);
        schema->set_name("values");
        schema->set_data_type(field_type);
        auto* param = info.add_index_params();
        param->set_key(index::INDEX_TYPE);
        param->set_value(index_type);
        auto* config = info.mutable_storage_config();
        config->set_storage_type("local");
        config->set_root_path(remote_->Path());
        return info;
    }

    std::string
    InsertPath() const {
        // BuildSession orders V1 binlogs by their numeric basename.
        return remote_->Path() + "/insert/1";
    }

    void
    WriteInsert(const storage::FileManagerContext& context,
                const FieldDataPtr& data) const {
        auto payload = std::make_shared<storage::PayloadReader>(data);
        storage::InsertData insert(payload);
        insert.SetFieldDataMeta(context.fieldDataMeta);
        insert.SetTimestamps(0, 100);
        auto bytes = insert.Serialize(storage::StorageType::Remote);
        context.chunkManagerPtr->Write(
            InsertPath(), bytes.data(), bytes.size());
    }

    std::vector<std::string>
    RemoteEntries() const {
        std::vector<std::string> entries;
        for (const auto& entry :
             std::filesystem::recursive_directory_iterator(remote_->Path())) {
            entries.push_back(entry.path().string());
        }
        std::sort(entries.begin(), entries.end());
        return entries;
    }

    void
    ExpectSkippedPublication(BuildSession& session) const {
        const auto before = RemoteEntries();
        ASSERT_NO_THROW(session.BuildFromSource());
        EXPECT_EQ(RemoteEntries(), before);
        // SkippedEmpty remains publishable without creating an output sink or
        // writer, including a repeated publication of the retained outcome.
        for (int attempt = 0; attempt < 2; ++attempt) {
            const auto stats = session.Publish();
            EXPECT_EQ(stats.MemSize(), 0);
            EXPECT_TRUE(stats.Files().empty());
            EXPECT_FALSE(stats.IsEncrypted().has_value());
            const auto wire_stats = AdaptArtifactStats(stats);
            EXPECT_EQ(wire_stats.mem_size(), 0);
            EXPECT_EQ(wire_stats.serialized_index_infos_size(), 0);
            EXPECT_EQ(RemoteEntries(), before);
        }
    }

    std::shared_ptr<storage::LocalDirectory> remote_;
};

TEST_F(BuildSessionTest, NativeEncryptionPolicyUsesBuildVersionAndFamily) {
    struct Case {
        schemapb::DataType type;
        const char* index_type;
        BuildPurpose purpose;
        bool native;
    };
    const Case cases[] = {
        {schemapb::Int64, "INVERTED", BuildPurpose::ScalarIndex, true},
        {schemapb::VarChar, "NGRAM", BuildPurpose::ScalarIndex, true},
        {schemapb::Text, "INVERTED", BuildPurpose::TextIndex, true},
        {schemapb::JSON, "INVERTED", BuildPurpose::ScalarIndex, true},
        {schemapb::Int64, "HYBRID", BuildPurpose::ScalarIndex, true},
        {schemapb::Int64, "BITMAP", BuildPurpose::ScalarIndex, false},
        {schemapb::Int64, "STL_SORT", BuildPurpose::ScalarIndex, false},
    };
    for (const auto& item : cases) {
        for (const auto version : {0, 3, 5, 6}) {
            SCOPED_TRACE(std::string(item.index_type) + "/" +
                         std::to_string(static_cast<int>(item.type)) + "/" +
                         std::to_string(version));
            auto info = BuildInfo(item.type, item.index_type, 1, version);
            if (item.purpose == BuildPurpose::TextIndex) {
                auto* analyzer = info.mutable_field_schema()->add_type_params();
                analyzer->set_key("enable_analyzer");
                analyzer->set_value("true");
            }
            if (item.type == schemapb::JSON) {
                auto* cast = info.add_index_params();
                cast->set_key(JSON_CAST_TYPE);
                cast->set_value("VARCHAR");
                auto* path = info.add_index_params();
                path->set_key(JSON_PATH);
                path->set_value("/values");
            }
            const auto prepared = AdaptBuildIndexInfo(info, item.purpose);
            EXPECT_EQ(
                prepared.request.output.encrypted_slice_bytes,
                item.native && version == 6 ? 1024 * 1024 : 16 * 1024 * 1024);
        }
    }
}

TEST_F(BuildSessionTest, ScalarAndTextManifestInputsKeepTalonConfiguration) {
    for (const uint32_t stages : {uint32_t{0}, uint32_t{1}, UINT32_MAX}) {
        for (auto purpose :
             {BuildPurpose::ScalarIndex, BuildPurpose::TextIndex}) {
            for (bool external_enabled : {false, true}) {
                const bool text = purpose == BuildPurpose::TextIndex;
                auto info = BuildInfo(text ? schemapb::DataType::Text
                                           : schemapb::DataType::VarChar,
                                      "INVERTED",
                                      1,
                                      3);
                if (text) {
                    auto* analyzer =
                        info.mutable_field_schema()->add_type_params();
                    analyzer->set_key("enable_analyzer");
                    analyzer->set_value("true");
                } else {
                    auto* max_length =
                        info.mutable_field_schema()->add_type_params();
                    max_length->set_key("max_length");
                    max_length->set_value("256");
                }
                info.set_manifest("manifest-for-configuration");
                auto* config = info.mutable_storage_config();
                config->set_use_crc32c_checksum(true);
                config->set_max_connections(37);
                config->set_request_timeout_ms(17000);
                config->set_ssl_tls_min_version("1.3");
                config->set_talon_mode(2);
                config->set_talon_enabled_stages(stages);
                config->set_talon_small_read_threshold(123);
                config->set_talon_coordinator("coordinator:1234");
                config->set_talon_namespace("request-namespace");
                config->set_talon_block_size(456);
                config->set_talon_max_idle_per_addr(7);
                config->set_talon_enable_for_external_table(external_enabled);
                auto prepared = AdaptBuildIndexInfo(info, purpose);
                EXPECT_EQ(prepared.request.value_type,
                          text ? DataType::TEXT : DataType::VARCHAR);
                const auto props =
                    prepared.file_manager_context.loon_ffi_properties;
                ASSERT_NE(props, nullptr);
                EXPECT_EQ(prepared.file_manager_context.chunkManagerPtr
                              ->GetRootPath(),
                          config->root_path());
                milvus_storage::ArrowFileSystemConfig fs_config;
                ASSERT_TRUE(milvus_storage::ArrowFileSystemConfig::
                                create_file_system_config(props, fs_config)
                                    .ok());
                EXPECT_EQ(fs_config.root_path, "/");
                EXPECT_TRUE(fs_config.use_crc32c_checksum);
                EXPECT_EQ(fs_config.max_connections, 37);
                EXPECT_EQ(fs_config.request_timeout_ms, 17000);
                EXPECT_EQ(fs_config.tls_min_version, "1.3");
                for (const auto& [key, value] :
                     std::vector<std::pair<const char*, uint32_t>>{
                         {PROPERTY_FS_TALON_SMALL_READ_THRESHOLD, 123},
                         {PROPERTY_FS_TALON_BLOCK_SIZE, 456},
                         {PROPERTY_FS_TALON_MAX_IDLE_PER_ADDR, 7},
                         {PROPERTY_FS_TALON_MODE, 0}}) {
                    auto actual =
                        milvus_storage::api::GetValue<uint32_t>(props, key);
                    ASSERT_TRUE(actual.ok()) << key;
                    EXPECT_EQ(*actual, value) << key;
                }
                auto coordinator = milvus_storage::api::GetValue<std::string>(
                    props, PROPERTY_FS_TALON_COORDINATOR);
                ASSERT_TRUE(coordinator.ok());
                EXPECT_EQ(*coordinator, "coordinator:1234");
                EXPECT_EQ(std::get<std::string>(
                              props->at(PROPERTY_FS_TALON_NAMESPACE)),
                          "request-namespace");
                auto external = milvus_storage::api::GetValue<std::string>(
                    props, "milvus.talon.external_mode");
                ASSERT_TRUE(external.ok());
                EXPECT_EQ(*external,
                          external_enabled && stages != 1 ? "2" : "0");
                EXPECT_FALSE(
                    std::get<bool>(props->at(PROPERTY_FS_TALON_OPEN_ONLY)));
            }
        }
    }
}

TEST_F(BuildSessionTest, ResidentVectorsBuildAfterLoading) {
    constexpr int64_t rows = 8;
    constexpr int64_t dim = 4;
    auto info = BuildInfo(schemapb::DataType::FloatVector,
                          knowhere::IndexEnum::INDEX_FAISS_IDMAP,
                          rows,
                          3);
    info.set_dim(dim);
    info.set_current_index_version(
        knowhere::Version::GetCurrentVersion().VersionNumber());
    auto* metric = info.add_index_params();
    metric->set_key(index::METRIC_TYPE);
    metric->set_value("L2");
    info.add_insert_files(InsertPath());
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::VectorIndex);
    prepared.request.staging_parent = remote_->Path();
    auto data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim);
    std::vector<float> values(rows * dim, 1.0F);
    data->FillFieldData(values.data(), rows);
    WriteInsert(prepared.file_manager_context, data);
    BuildSession session(prepared.request, prepared.file_manager_context);
    session.LoadData();
    ASSERT_NO_THROW(session.Build());
    EXPECT_FALSE(session.Publish().Files().empty());
}

TEST_F(BuildSessionTest, AllNullVectorsReleasePreparedAllocation) {
    constexpr int64_t rows = 8;
    constexpr int64_t dim = 4;
    for (const auto* type : {
             knowhere::IndexEnum::INDEX_HNSW,
#ifdef BUILD_DISK_ANN
             knowhere::IndexEnum::INDEX_DISKANN,
#endif
         }) {
        auto info = BuildInfo(schemapb::DataType::FloatVector, type, rows, 3);
        info.set_dim(dim);
        info.set_current_index_version(
            knowhere::Version::GetCurrentVersion().VersionNumber());
        info.mutable_field_schema()->set_nullable(true);
        auto* metric = info.add_index_params();
        metric->set_key(index::METRIC_TYPE);
        metric->set_value("L2");
        info.add_insert_files(InsertPath());
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::VectorIndex);
        prepared.request.staging_parent = remote_->Path();
        auto data = storage::CreateFieldData(
            DataType::VECTOR_FLOAT, DataType::NONE, true, dim);
        std::vector<float> values(rows * dim);
        const std::vector<uint8_t> validity((rows + 7) / 8, 0);
        data->FillFieldData(values.data(), validity.data(), rows, 0);
        WriteInsert(prepared.file_manager_context, data);
        BuildSession session(prepared.request, prepared.file_manager_context);
        session.LoadData();
        ASSERT_NO_THROW(session.Build());
        // All-null input still publishes its row-validity metadata.
        EXPECT_FALSE(session.Publish().Files().empty());
    }
}

TEST_F(BuildSessionTest, EmptyVectorSourceSkipsPersistence) {
    for (const auto* type : {
             knowhere::IndexEnum::INDEX_HNSW,
#ifdef BUILD_DISK_ANN
             knowhere::IndexEnum::INDEX_DISKANN,
#endif
         }) {
        SCOPED_TRACE(type);
        auto info = BuildInfo(schemapb::DataType::FloatVector, type, 0, 3);
        info.set_dim(4);
        info.set_current_index_version(
            knowhere::Version::GetCurrentVersion().VersionNumber());
        auto* metric = info.add_index_params();
        metric->set_key(index::METRIC_TYPE);
        metric->set_value("L2");
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::VectorIndex);
        prepared.request.staging_parent = remote_->Path();
        BuildSession session(prepared.request, prepared.file_manager_context);
        ASSERT_NO_FATAL_FAILURE(ExpectSkippedPublication(session));
    }
}

TEST_F(BuildSessionTest, TextFieldUsesTextFamilyAndSchemaAnalyzer) {
    const std::vector<std::string> texts = {
        "alpha-beta gamma", "alpha beta", "delta"};
    for (const auto* tokenizer : {"standard", "whitespace"}) {
        SCOPED_TRACE(tokenizer);
        const auto analyzer =
            std::string(R"({"tokenizer":")") + tokenizer + R"("})";
        auto info = BuildInfo(schemapb::DataType::Text,
                              index::INVERTED_INDEX_TYPE,
                              texts.size(),
                              3);
        auto* schema = info.mutable_field_schema();
        schema->set_name("text");
        auto* enable = schema->add_type_params();
        enable->set_key("enable_analyzer");
        enable->set_value("true");
        auto* schema_analyzer = schema->add_type_params();
        schema_analyzer->set_key("analyzer_params");
        schema_analyzer->set_value(analyzer);
        // The field schema owns analyzer configuration, even if an incoming
        // index-parameter bag contains a different tokenizer.
        auto* bag_analyzer = info.add_index_params();
        bag_analyzer->set_key("analyzer_params");
        bag_analyzer->set_value(R"({"tokenizer":"standard"})");
        info.set_analyzer_extra_info("{}");
        info.add_insert_files(InsertPath());

        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::TextIndex);
        ASSERT_EQ(prepared.request.family, index::families::kText);
        EXPECT_EQ(prepared.request.value_type, DataType::TEXT);
        EXPECT_EQ(prepared.request.params.at("is_text_match"), true);
        EXPECT_EQ(prepared.request.params.at("analyzer_name"),
                  "milvus_tokenizer");
        EXPECT_EQ(prepared.request.params.at("analyzer_params"), analyzer);
        EXPECT_EQ(prepared.request.params.at("analyzer_extra_info"), "{}");
        EXPECT_EQ(prepared.request.output.generation, storage::Generation::V3);
        EXPECT_EQ(prepared.request.output.storage_namespace,
                  storage::ArtifactStorageNamespace::TextLog);

        auto data =
            storage::CreateFieldData(DataType::TEXT, DataType::NONE, false);
        data->FillFieldData(texts.data(), texts.size());
        WriteInsert(prepared.file_manager_context, data);

        storage::LoadOptions options;
        options.params = prepared.request.params;
        const auto packed_name = prepared.request.output.packed_file_name;
        BuildSession session(std::move(prepared.request),
                             prepared.file_manager_context);
        ASSERT_NO_THROW(session.BuildFromSource());
        const auto stats = session.Publish();
        ASSERT_EQ(stats.Files().size(), 1);
        EXPECT_EQ(stats.IsEncrypted(), std::optional<bool>{false});
        EXPECT_EQ(AdaptArtifactStats(stats).encryption_state(),
                  milvus::proto::index::INDEX_ENCRYPTION_PLAIN);
        EXPECT_GT(stats.MemSize(), 0);
        EXPECT_EQ(stats.Files()[0].file_name, packed_name);
        EXPECT_EQ(stats.Files()[0].file_size, stats.MemSize());

        auto loader =
            index::LoaderRegistry::Instance().Lookup(index::families::kText);
        ASSERT_TRUE(static_cast<bool>(loader));
        auto reader =
            loader
                .Load({index::IndexFiles{
                           prepared.file_manager_context,
                           {stats.Files()[0].file_name},
                           index::PackedIndexStorageConfig{
                               storage::ArtifactStorageNamespace::TextLog}},
                       options,
                       milvus::index::test::TestIndexCacheConfig()})
                ->CreateReader(nullptr);
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->ValueType(), DataType::TEXT);
        EXPECT_EQ(reader->Count(), texts.size());
        const auto* text =
            dynamic_cast<const index::ITextMatchReader*>(reader.get());
        ASSERT_NE(text, nullptr);
        const auto alpha = text->MatchQuery("alpha", 1);
        ASSERT_EQ(alpha.size(), texts.size());
        EXPECT_EQ(alpha[0], std::string(tokenizer) == "standard");
        EXPECT_TRUE(alpha[1]);
        EXPECT_FALSE(alpha[2]);
        const auto compound = text->MatchQuery("alpha-beta", 1);
        ASSERT_EQ(compound.size(), texts.size());
        EXPECT_TRUE(compound[0]);
        EXPECT_EQ(compound[1], std::string(tokenizer) == "standard");
        EXPECT_FALSE(compound[2]);
    }
}

TEST_F(BuildSessionTest, StructTextRoundTripsElementDocuments) {
    const std::vector<std::vector<std::string>> values{
        {"new", "york"}, {}, {"new york", "new york", "other"}};
    auto info = BuildInfo(schemapb::DataType::Array,
                          index::INVERTED_INDEX_TYPE,
                          values.size(),
                          3);
    auto* schema = info.mutable_field_schema();
    schema->set_name("reviews[body]");
    schema->set_element_type(schemapb::DataType::VarChar);
    for (const char* key :
         {"enable_analyzer", "enable_match", "__array_text_match__"}) {
        auto* parameter = schema->add_type_params();
        parameter->set_key(key);
        parameter->set_value("true");
    }
    info.add_insert_files(InsertPath());
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::TextIndex);
    ASSERT_EQ(prepared.request.family, index::families::kText);
    auto data = std::make_shared<FieldData<Array>>(DataType::ARRAY, false);
    std::vector<Array> rows;
    for (const auto& row : values) {
        ScalarFieldProto array;
        auto* strings = array.mutable_string_data();
        for (const auto& value : row) {
            strings->add_data(value);
        }
        rows.emplace_back(array);
    }
    data->FillFieldData(rows.data(), rows.size());
    WriteInsert(prepared.file_manager_context, data);
    BuildSession session(std::move(prepared.request),
                         prepared.file_manager_context);
    session.BuildFromSource();
    const auto stats = session.Publish();
    ASSERT_EQ(stats.Files().size(), 1);
    const auto& artifact = stats.Files().front();
    segcore::TextMatchIndexLoadInfo load_info{false,
                                              info.segmentid(),
                                              schema->fieldid(),
                                              "{}",
                                              artifact.file_size,
                                              info.num_rows(),
                                              "disable",
                                              ""};
    segcore::TextMatchIndexLoader loader(
        load_info,
        prepared.file_manager_context,
        {{index::INDEX_FILES, std::vector<std::string>{artifact.file_name}},
         {INDEX_NUM_ROWS_KEY, info.num_rows()}});
    auto reader = loader.CreateIndex(nullptr)->CreateReader(nullptr);
    ASSERT_EQ(reader->Count(), 5);
    EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
    EXPECT_TRUE(reader->Caps().nested);
    const auto& text = dynamic_cast<const index::ITextMatchReader&>(*reader);
    const auto hits = text.PhraseMatchQuery("new york", 50);
    ASSERT_EQ(hits.size(), 5);
    EXPECT_EQ(hits.count(), 2);
    EXPECT_TRUE(hits[2]);
    EXPECT_TRUE(hits[3]);
}

TEST_F(BuildSessionTest, MissingStructTextBuildsOrdinaryIndexFromShape) {
    for (const bool manifest : {false, true}) {
        for (const bool has_sibling : {false, true}) {
            SCOPED_TRACE(manifest);
            SCOPED_TRACE(has_sibling);
            auto info = BuildInfo(
                schemapb::DataType::Array, index::INVERTED_INDEX_TYPE, 4, 3);
            auto* text_param = info.add_index_params();
            text_param->set_key("is_text_match");
            text_param->set_value("true");
            auto* field = info.mutable_field_schema();
            field->set_name("reviews[body]");
            field->set_element_type(schemapb::DataType::VarChar);
            field->set_nullable(true);
            // An entirely absent nullable struct does not require its original
            // children to support nullable elements or native-list storage.
            field->set_element_nullable(has_sibling);
            for (const auto* key :
                 {"enable_analyzer", "enable_match", "__array_text_match__"}) {
                auto* param = field->add_type_params();
                param->set_key(key);
                param->set_value("true");
            }
            auto* source = info.mutable_struct_text_source();
            schemapb::FieldSchema sibling;
            sibling.set_fieldid(102);
            sibling.set_name("reviews[score]");
            sibling.set_data_type(schemapb::DataType::Array);
            sibling.set_element_type(schemapb::DataType::Int32);
            sibling.set_nullable(true);
            if (has_sibling) {
                *source->mutable_sibling_field_schema() = sibling;
                source->add_sibling_insert_files(InsertPath());
            }
            arrow::BinaryBuilder sibling_builder;
            std::vector<Array> sibling_rows;
            for (const int length : {2, 0, -1, 1}) {
                ScalarFieldProto row;
                row.mutable_int_data()->mutable_data()->Resize(
                    std::max(0, length), 7);
                sibling_rows.emplace_back(row);
                ASSERT_TRUE((length < 0 ? sibling_builder.AppendNull()
                                        : sibling_builder.Append(
                                              row.SerializeAsString()))
                                .ok());
            }
            if (manifest) {
                auto physical_schema = std::make_shared<Schema>();
                physical_schema->AddField(FieldMeta(FieldName("id"),
                                                    FieldId(100),
                                                    DataType::INT64,
                                                    false,
                                                    std::nullopt));
                if (has_sibling) {
                    physical_schema->AddField(FieldMeta::ParseFrom(sibling));
                }
                arrow::Int64Builder ids;
                ASSERT_TRUE(ids.AppendValues({0, 1, 2, 3}).ok());
                auto id_column = ids.Finish().ValueOrDie();
                auto sibling_column = sibling_builder.Finish().ValueOrDie();
                arrow::ArrayVector columns;
                for (const auto id : physical_schema->get_field_ids()) {
                    columns.push_back(id == FieldId(100) ? id_column
                                                         : sibling_column);
                }
                auto batch = arrow::RecordBatch::Make(
                    physical_schema->ConvertToLoonArrowSchema(),
                    4,
                    std::move(columns));
                const auto path =
                    remote_->Path() + "/source-" + std::to_string(has_sibling);
                const auto version = test::WriteRecordBatchesToV3(
                    physical_schema,
                    path,
                    {batch},
                    test::GenerateColumnGroupPattern(physical_schema));
                info.set_storage_version(STORAGE_V3);
                info.set_manifest(nlohmann::json{
                    {"base_path", path},
                    {"ver", version}}.dump());
            }
            auto prepared =
                AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
            if (!manifest && has_sibling) {
                auto context = prepared.file_manager_context;
                context.fieldDataMeta.field_id = sibling.fieldid();
                context.fieldDataMeta.field_schema = sibling;
                auto data =
                    std::make_shared<FieldData<Array>>(DataType::ARRAY, true);
                const uint8_t validity = 0x0b;
                data->FillFieldData(sibling_rows.data(), &validity, 4, 0);
                WriteInsert(context, data);
            }
            BuildSession session(std::move(prepared.request),
                                 prepared.file_manager_context);
            ASSERT_NO_THROW(session.BuildFromSource());
            const auto stats = session.Publish();
            ASSERT_EQ(stats.Files().size(), 1);
            const auto& artifact = stats.Files().front();
            segcore::TextMatchIndexLoadInfo load_info{false,
                                                      info.segmentid(),
                                                      field->fieldid(),
                                                      "{}",
                                                      artifact.file_size,
                                                      info.num_rows(),
                                                      "disable",
                                                      ""};
            segcore::TextMatchIndexLoader loader(
                load_info,
                prepared.file_manager_context,
                {{index::INDEX_FILES,
                  std::vector<std::string>{artifact.file_name}},
                 {INDEX_NUM_ROWS_KEY, info.num_rows()}});
            auto reader = loader.CreateIndex(nullptr)->CreateReader(nullptr);
            const auto documents = has_sibling ? 3 : 0;
            ASSERT_EQ(reader->Count(), documents);
            EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
            const auto& text =
                dynamic_cast<const index::ITextMatchReader&>(*reader);
            EXPECT_TRUE(text.MatchQuery("missing", 1).none());
            const auto& nulls =
                dynamic_cast<const index::INullReader&>(*reader);
            EXPECT_EQ(nulls.IsNull().count(), documents);
            EXPECT_TRUE(nulls.IsNotNull().none());

            if (has_sibling) {
                // A partial sibling cannot establish a full segment's shape.
                info.set_num_rows(5);
                auto incomplete =
                    AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
                BuildSession invalid(std::move(incomplete.request),
                                     incomplete.file_manager_context);
                EXPECT_THROW(invalid.BuildFromSource(), SegcoreError);
                if (!manifest) {
                    info.set_num_rows(4);
                    info.mutable_struct_text_source()->set_sibling_insert_files(
                        0, remote_->Path() + "/missing/9");
                    auto unreadable =
                        AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
                    BuildSession failed(std::move(unreadable.request),
                                        unreadable.file_manager_context);
                    EXPECT_THROW(failed.BuildFromSource(), SegcoreError);
                }
            }
        }
    }
}

TEST_F(BuildSessionTest, StructTextRejectsUnknownMissingRowPositions) {
    auto info =
        BuildInfo(schemapb::DataType::Array, index::INVERTED_INDEX_TYPE, 4, 3);
    auto* schema = info.mutable_field_schema();
    schema->set_name("reviews[body]");
    schema->set_element_type(schemapb::DataType::VarChar);
    schema->set_nullable(true);
    // Even a configured fallback must not hide a partially present target.
    info.mutable_struct_text_source();
    for (const auto* key :
         {"enable_analyzer", "enable_match", "__array_text_match__"}) {
        auto* param = schema->add_type_params();
        param->set_key(key);
        param->set_value("true");
    }
    info.add_insert_files(InsertPath());
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::TextIndex);
    std::vector<Array> rows;
    for (const auto* value : {"first", "last"}) {
        ScalarFieldProto array;
        array.mutable_string_data()->add_data(value);
        rows.emplace_back(array);
    }
    auto data = std::make_shared<FieldData<Array>>(DataType::ARRAY, true);
    const uint8_t valid = 0b11;
    data->FillFieldData(rows.data(), &valid, rows.size(), 0);
    WriteInsert(prepared.file_manager_context, data);
    BuildSession session(std::move(prepared.request),
                         prepared.file_manager_context);
    try {
        session.BuildFromSource();
        FAIL() << "partial struct text input must not be prefix padded";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
}

TEST_F(BuildSessionTest, MissingStructTextUsesNullableVectorArraySiblingShape) {
    auto info =
        BuildInfo(schemapb::DataType::Array, index::INVERTED_INDEX_TYPE, 5, 3);
    auto* text_param = info.add_index_params();
    text_param->set_key("is_text_match");
    text_param->set_value("true");
    auto* field = info.mutable_field_schema();
    field->set_name("reviews[body]");
    field->set_element_type(schemapb::DataType::VarChar);
    field->set_nullable(true);
    field->set_element_nullable(true);
    for (const auto* key :
         {"enable_analyzer", "enable_match", "__array_text_match__"}) {
        auto* param = field->add_type_params();
        param->set_key(key);
        param->set_value("true");
    }

    schemapb::FieldSchema sibling;
    sibling.set_fieldid(102);
    sibling.set_name("reviews[vec]");
    sibling.set_data_type(schemapb::DataType::ArrayOfVector);
    sibling.set_element_type(schemapb::DataType::FloatVector);
    sibling.set_nullable(true);
    auto* dim_param = sibling.add_type_params();
    dim_param->set_key(knowhere::meta::DIM);
    dim_param->set_value("2");

    auto* source = info.mutable_struct_text_source();
    *source->mutable_sibling_field_schema() = sibling;
    source->add_sibling_insert_files(InsertPath());

    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
    auto context = prepared.file_manager_context;
    context.fieldDataMeta.field_id = sibling.fieldid();
    context.fieldDataMeta.field_schema = sibling;
    context.indexMeta.dim = 2;

    // 5 logical rows: [2 elements, null, 0 elements, null, 3 elements].
    // FieldData<VectorArray> stores only valid rows compactly.
    std::vector<VectorArray> valid_rows;
    for (const int len : {2, 0, 3}) {
        std::unique_ptr<char[]> bytes;
        if (len > 0) {
            const size_t nbytes = static_cast<size_t>(len) * 2 * sizeof(float);
            bytes = std::make_unique<char[]>(nbytes);
            std::memset(bytes.get(), 0, nbytes);
        }
        valid_rows.emplace_back(
            std::move(bytes), len, 2, DataType::VECTOR_FLOAT);
    }
    auto data = std::make_shared<FieldData<VectorArray>>(
        2, DataType::VECTOR_FLOAT, true);
    const uint8_t validity = 0x15;  // bits 0, 2, 4 set
    data->FillFieldData(valid_rows.data(), &validity, 5, 0);
    WriteInsert(context, data);

    BuildSession session(std::move(prepared.request),
                         prepared.file_manager_context);
    ASSERT_NO_THROW(session.BuildFromSource());
    const auto stats = session.Publish();
    ASSERT_EQ(stats.Files().size(), 1);
    const auto& artifact = stats.Files().front();
    segcore::TextMatchIndexLoadInfo load_info{false,
                                              info.segmentid(),
                                              field->fieldid(),
                                              "{}",
                                              artifact.file_size,
                                              info.num_rows(),
                                              "disable",
                                              ""};
    segcore::TextMatchIndexLoader loader(
        load_info,
        prepared.file_manager_context,
        {{index::INDEX_FILES, std::vector<std::string>{artifact.file_name}},
         {INDEX_NUM_ROWS_KEY, info.num_rows()}});
    auto reader = loader.CreateIndex(nullptr)->CreateReader(nullptr);
    ASSERT_EQ(reader->Count(), 5);
    EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
    const auto& nulls = dynamic_cast<const index::INullReader&>(*reader);
    EXPECT_EQ(nulls.IsNull().count(), 5);
    EXPECT_TRUE(nulls.IsNotNull().none());
}

TEST_F(BuildSessionTest, MissingStructTextManifestCandidateSiblings) {
    enum class Mode {
        PrimaryPresent,
        FallbackSecondCandidate,
        WholeStructAbsent
    };
    for (const auto mode : {Mode::PrimaryPresent,
                            Mode::FallbackSecondCandidate,
                            Mode::WholeStructAbsent}) {
        SCOPED_TRACE(static_cast<int>(mode));
        auto info = BuildInfo(
            schemapb::DataType::Array, index::INVERTED_INDEX_TYPE, 4, 3);
        auto* text_param = info.add_index_params();
        text_param->set_key("is_text_match");
        text_param->set_value("true");
        auto* field = info.mutable_field_schema();
        field->set_name("reviews[body]");
        field->set_element_type(schemapb::DataType::VarChar);
        field->set_nullable(true);
        field->set_element_nullable(true);
        for (const auto* key :
             {"enable_analyzer", "enable_match", "__array_text_match__"}) {
            auto* param = field->add_type_params();
            param->set_key(key);
            param->set_value("true");
        }

        schemapb::FieldSchema first_candidate;
        first_candidate.set_fieldid(102);
        first_candidate.set_name("reviews[tag]");
        first_candidate.set_data_type(schemapb::DataType::Array);
        first_candidate.set_element_type(schemapb::DataType::Int32);
        first_candidate.set_nullable(true);
        first_candidate.set_element_nullable(true);

        schemapb::FieldSchema second_candidate;
        second_candidate.set_fieldid(103);
        second_candidate.set_name("reviews[score]");
        second_candidate.set_data_type(schemapb::DataType::Array);
        second_candidate.set_element_type(schemapb::DataType::Int32);
        second_candidate.set_nullable(true);

        auto* source = info.mutable_struct_text_source();
        *source->add_candidate_sibling_schemas() = first_candidate;
        *source->add_candidate_sibling_schemas() = second_candidate;

        auto physical_schema = std::make_shared<Schema>();
        physical_schema->AddField(FieldMeta(FieldName("id"),
                                            FieldId(100),
                                            DataType::INT64,
                                            false,
                                            std::nullopt));
        arrow::Int64Builder ids;
        ASSERT_TRUE(ids.AppendValues({0, 1, 2, 3}).ok());
        auto id_column = ids.Finish().ValueOrDie();
        arrow::ArrayVector columns{id_column};

        if (mode == Mode::PrimaryPresent) {
            physical_schema->AddField(FieldMeta::ParseFrom(*field));
            auto str_builder = std::make_shared<arrow::StringBuilder>();
            arrow::ListBuilder list_builder(
                arrow::default_memory_pool(),
                str_builder,
                GetArrowDataType(FieldMeta::ParseFrom(*field)));
            ASSERT_TRUE(list_builder.Append().ok());
            ASSERT_TRUE(str_builder->Append("hello").ok());
            ASSERT_TRUE(str_builder->AppendNull().ok());
            ASSERT_TRUE(list_builder.AppendNull().ok());
            ASSERT_TRUE(list_builder.Append().ok());
            ASSERT_TRUE(str_builder->Append("world").ok());
            ASSERT_TRUE(list_builder.Append().ok());
            columns.push_back(list_builder.Finish().ValueOrDie());
        } else if (mode == Mode::FallbackSecondCandidate) {
            physical_schema->AddField(FieldMeta::ParseFrom(second_candidate));
            arrow::BinaryBuilder sibling_builder;
            for (const int length : {2, 0, -1, 1}) {
                ScalarFieldProto row;
                row.mutable_int_data()->mutable_data()->Resize(
                    std::max(0, length), 7);
                ASSERT_TRUE((length < 0 ? sibling_builder.AppendNull()
                                        : sibling_builder.Append(
                                              row.SerializeAsString()))
                                .ok());
            }
            columns.push_back(sibling_builder.Finish().ValueOrDie());
        }

        auto batch = arrow::RecordBatch::Make(
            physical_schema->ConvertToLoonArrowSchema(), 4, std::move(columns));
        const auto path = remote_->Path() + "/candidate-" +
                          std::to_string(static_cast<int>(mode));
        const auto version = test::WriteRecordBatchesToV3(
            physical_schema,
            path,
            {batch},
            test::GenerateColumnGroupPattern(physical_schema));
        info.set_storage_version(STORAGE_V3);
        info.set_manifest(
            nlohmann::json{{"base_path", path}, {"ver", version}}.dump());

        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        BuildSession session(std::move(prepared.request),
                             prepared.file_manager_context);
        ASSERT_NO_THROW(session.BuildFromSource());
        const auto stats = session.Publish();
        ASSERT_EQ(stats.Files().size(), 1);
        const auto& artifact = stats.Files().front();
        segcore::TextMatchIndexLoadInfo load_info{false,
                                                  info.segmentid(),
                                                  field->fieldid(),
                                                  "{}",
                                                  artifact.file_size,
                                                  info.num_rows(),
                                                  "disable",
                                                  ""};
        segcore::TextMatchIndexLoader loader(
            load_info,
            prepared.file_manager_context,
            {{index::INDEX_FILES, std::vector<std::string>{artifact.file_name}},
             {INDEX_NUM_ROWS_KEY, info.num_rows()}});
        auto reader = loader.CreateIndex(nullptr)->CreateReader(nullptr);
        EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
        const auto& text =
            dynamic_cast<const index::ITextMatchReader&>(*reader);
        const auto& nulls = dynamic_cast<const index::INullReader&>(*reader);
        if (mode == Mode::PrimaryPresent) {
            ASSERT_EQ(reader->Count(), 3);
            EXPECT_EQ(text.MatchQuery("hello", 1).count(), 1);
            EXPECT_EQ(text.MatchQuery("world", 1).count(), 1);
            EXPECT_EQ(nulls.IsNull().count(), 1);
        } else if (mode == Mode::FallbackSecondCandidate) {
            ASSERT_EQ(reader->Count(), 3);
            EXPECT_EQ(nulls.IsNull().count(), 3);
            EXPECT_TRUE(nulls.IsNotNull().none());
        } else {
            ASSERT_EQ(reader->Count(), 0);
            EXPECT_TRUE(nulls.IsNull().none());
        }
    }
}

TEST_F(BuildSessionTest,
       StreamingStructTextMultipleBatchesPreserveCoordinates) {
    auto info =
        BuildInfo(schemapb::DataType::Array, index::INVERTED_INDEX_TYPE, 3, 3);
    auto* text_param = info.add_index_params();
    text_param->set_key("is_text_match");
    text_param->set_value("true");
    auto* schema = info.mutable_field_schema();
    schema->set_name("reviews[body]");
    schema->set_element_type(schemapb::DataType::VarChar);
    schema->set_nullable(true);
    schema->set_element_nullable(true);
    for (const auto* key :
         {"enable_analyzer", "enable_match", "__array_text_match__"}) {
        auto* param = schema->add_type_params();
        param->set_key(key);
        param->set_value("true");
    }
    const std::string path1 = remote_->Path() + "/insert/1";
    const std::string path2 = remote_->Path() + "/insert/2";
    info.add_insert_files(path1);
    info.add_insert_files(path2);
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::TextIndex);

    const auto write_at =
        [&](const std::string& path,
            const std::vector<
                std::optional<std::vector<std::optional<std::string>>>>& rows) {
            auto str_builder = std::make_shared<arrow::StringBuilder>();
            arrow::ListBuilder list_builder(
                arrow::default_memory_pool(),
                str_builder,
                GetArrowDataType(FieldMeta::ParseFrom(*schema)));
            for (const auto& row : rows) {
                if (!row.has_value()) {
                    ASSERT_TRUE(list_builder.AppendNull().ok());
                    continue;
                }
                ASSERT_TRUE(list_builder.Append().ok());
                for (const auto& elem : *row) {
                    if (!elem.has_value()) {
                        ASSERT_TRUE(str_builder->AppendNull().ok());
                    } else {
                        ASSERT_TRUE(str_builder->Append(*elem).ok());
                    }
                }
            }
            auto data = storage::CreateFieldData(
                DataType::ARRAY,
                DataType::VARCHAR,
                true,
                1,
                static_cast<int64_t>(rows.size()),
                FieldMeta::ParseFrom(*schema).get_array_type_schema());
            data->FillFieldData(list_builder.Finish().ValueOrDie());
            auto payload = std::make_shared<storage::PayloadReader>(data);
            storage::InsertData insert(payload);
            insert.SetFieldDataMeta(
                prepared.file_manager_context.fieldDataMeta);
            insert.SetTimestamps(0, 100);
            auto bytes = insert.Serialize(storage::StorageType::Remote);
            prepared.file_manager_context.chunkManagerPtr->Write(
                path, bytes.data(), bytes.size());
        };

    write_at(path1,
             {std::vector<std::optional<std::string>>{"alpha", std::nullopt}});
    write_at(path2,
             {std::nullopt, std::vector<std::optional<std::string>>{"beta"}});

    BuildSession session(std::move(prepared.request),
                         prepared.file_manager_context);
    ASSERT_NO_THROW(session.BuildFromSource());
    const auto stats = session.Publish();
    ASSERT_EQ(stats.Files().size(), 1);
    const auto& artifact = stats.Files().front();
    segcore::TextMatchIndexLoadInfo load_info{false,
                                              info.segmentid(),
                                              schema->fieldid(),
                                              "{}",
                                              artifact.file_size,
                                              info.num_rows(),
                                              "disable",
                                              ""};
    segcore::TextMatchIndexLoader loader(
        load_info,
        prepared.file_manager_context,
        {{index::INDEX_FILES, std::vector<std::string>{artifact.file_name}},
         {INDEX_NUM_ROWS_KEY, info.num_rows()}});
    auto reader = loader.CreateIndex(nullptr)->CreateReader(nullptr);
    ASSERT_EQ(reader->Count(), 3);
    const auto& text = dynamic_cast<const index::ITextMatchReader&>(*reader);
    const auto& nulls = dynamic_cast<const index::INullReader&>(*reader);
    const auto alpha_hits = text.MatchQuery("alpha", 1);
    const auto beta_hits = text.MatchQuery("beta", 1);
    EXPECT_TRUE(alpha_hits[0]);
    EXPECT_FALSE(alpha_hits[1]);
    EXPECT_FALSE(alpha_hits[2]);
    EXPECT_FALSE(beta_hits[0]);
    EXPECT_FALSE(beta_hits[1]);
    EXPECT_TRUE(beta_hits[2]);
    const auto null_bits = nulls.IsNull();
    EXPECT_FALSE(null_bits[0]);
    EXPECT_TRUE(null_bits[1]);
    EXPECT_FALSE(null_bits[2]);
}

TEST_F(BuildSessionTest, EmptyNestedSourceSkipsPersistence) {
    constexpr int64_t row_count = 8;
    for (const auto* index_type :
         {index::ASCENDING_SORT, index::BITMAP_INDEX_TYPE}) {
        for (const auto element_type :
             {schemapb::DataType::Int32, schemapb::DataType::String}) {
            for (const auto engine_version : {1, 3}) {
                SCOPED_TRACE(::testing::Message()
                             << "index=" << index_type << ", element="
                             << element_type << ", version=" << engine_version);
                auto info = BuildInfo(schemapb::DataType::Array,
                                      index_type,
                                      row_count,
                                      engine_version);
                auto* schema = info.mutable_field_schema();
                schema->set_name("profile[values]");
                schema->set_element_type(element_type);
                info.add_insert_files(InsertPath());
                auto prepared =
                    AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
                EXPECT_EQ(prepared.request.value_type,
                          static_cast<DataType>(element_type));
                EXPECT_EQ(prepared.request.params.at("nested"), true);
                EXPECT_EQ(prepared.request.output.generation,
                          engine_version == 1 ? storage::Generation::V1V2
                                              : storage::Generation::V3);

                std::vector<Array> arrays;
                arrays.reserve(row_count);
                for (int64_t row = 0; row < row_count; ++row) {
                    schemapb::ScalarField scalar;
                    // An empty array must still carry its element type through
                    // the binlog payload and nested materializer.
                    if (element_type == schemapb::DataType::String) {
                        scalar.mutable_string_data();
                    } else {
                        scalar.mutable_int_data();
                    }
                    arrays.emplace_back(scalar);
                }
                auto data = storage::CreateFieldData(
                    DataType::ARRAY,
                    static_cast<DataType>(element_type),
                    false);
                data->FillFieldData(arrays.data(), arrays.size());
                WriteInsert(prepared.file_manager_context, data);

                BuildSession session(std::move(prepared.request),
                                     std::move(prepared.file_manager_context));
                ASSERT_NO_FATAL_FAILURE(ExpectSkippedPublication(session));
            }
        }
    }
}

TEST_F(BuildSessionTest, EmptyScalarSourceSkipsPersistence) {
    for (const auto* index_type :
         {index::ASCENDING_SORT, index::BITMAP_INDEX_TYPE}) {
        for (const auto engine_version : {1, 3}) {
            SCOPED_TRACE(::testing::Message()
                         << "index=" << index_type
                         << ", version=" << engine_version);
            auto info = BuildInfo(
                schemapb::DataType::Int32, index_type, 0, engine_version);
            // Direct raw-input builds were retired. An empty V1 source feeds
            // the same real scalar builder with a complete zero-row input.
            auto prepared =
                AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
            ASSERT_TRUE(std::holds_alternative<V1BinlogBuildSource>(
                prepared.request.source));
            EXPECT_TRUE(std::get<V1BinlogBuildSource>(prepared.request.source)
                            .files.empty());
            BuildSession session(std::move(prepared.request),
                                 std::move(prepared.file_manager_context));
            ASSERT_NO_FATAL_FAILURE(ExpectSkippedPublication(session));
        }
    }
}

// Cancel only after a real builder finishes, to exercise the session's result boundary.
class CancelAfterNativeBuild final
    : public index::IArtifactBuilder<
          index::ScalarBuildInput<std::string_view>> {
 public:
    CancelAfterNativeBuild(std::shared_ptr<folly::CancellationSource> source,
                           bool empty)
        : source_(std::move(source)), empty_(empty) {
    }
    storage::ArtifactPtr
        Build(const index::ScalarBuildInput<std::string_view>& input) &&
        override {
        EXPECT_NE(input.op_context, nullptr);
        if (input.op_context)
            EXPECT_EQ(input.op_context->build_id, 1000);
        auto artifact = index::InvertedIndexBuilder<std::string_view>(
                            {.field_name = "values",
                             .field_type = DataType::VARCHAR,
                             .value_type = DataType::VARCHAR,
                             .scalar_version = 6})
                            .Build(input);
        source_->requestCancellation();
        if (empty_)
            ThrowInfo(DataIsEmpty, "injected empty result after cancellation");
        return artifact;
    }

 private:
    std::shared_ptr<folly::CancellationSource> source_;
    const bool empty_;
};

TEST_F(BuildSessionTest, CancelledResultCannotBecomeArtifactOrSkippedEmpty) {
    for (const bool empty : {false, true}) {
        SCOPED_TRACE(empty);
        auto source = std::make_shared<folly::CancellationSource>();
        const std::string family =
            empty ? "test_cancel_empty" : "test_cancel_artifact";
        index::BuilderRegistry<
            index::ScalarBuildInput<std::string_view>>::Instance()
            .Register(family, [source, empty](const index::BuildParams&) {
                return std::make_unique<CancelAfterNativeBuild>(source, empty);
            });
        auto info = BuildInfo(
            schemapb::DataType::VarChar, index::INVERTED_INDEX_TYPE, 2, 6);
        info.add_insert_files(InsertPath());
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        prepared.request.family = family;
        auto data =
            storage::CreateFieldData(DataType::VARCHAR, DataType::NONE, false);
        const std::string values[] = {"alpha", "beta"};
        data->FillFieldData(values, 2);
        WriteInsert(prepared.file_manager_context, data);
        BuildSession session(prepared.request, prepared.file_manager_context);
        session.LoadData();
        const auto before = RemoteEntries();
        try {
            session.Build(source->getToken());
            ADD_FAILURE() << "cancelled result was retained";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        EXPECT_THROW(session.Publish(), SegcoreError);
        EXPECT_EQ(RemoteEntries(), before);
    }
}

// Exercise source decoding and the real native builders, including JSON projection.
class NativeBuildSessionCancellationTest
    : public BuildSessionTest,
      public testing::WithParamInterface<std::tuple<const char*, int>> {
 protected:
    PreparedBuild
    Prepare(size_t rows, const std::string& staging) {
        const auto [mode, family] = GetParam();
        const bool json = family == 4 || family == 5 || family == 7;
        const bool array = family == 6;
        const bool ngram = family == 2 || family == 5;
        const auto type = json          ? schemapb::DataType::JSON
                          : array       ? schemapb::DataType::Array
                          : family == 1 ? schemapb::DataType::Text
                                        : schemapb::DataType::VarChar;
        auto info = BuildInfo(
            type,
            ngram ? index::NGRAM_INDEX_TYPE : index::INVERTED_INDEX_TYPE,
            rows,
            6);
        const auto param = [&](const std::string& key,
                               const std::string& value) {
            auto* p = info.add_index_params();
            p->set_key(key);
            p->set_value(value);
        };
        param(index::AVOCET_BUILD_MODE, mode);
        if (ngram) {
            param(index::MIN_GRAM, "2");
            param(index::MAX_GRAM, "3");
        }
        if (json) {
            param(JSON_PATH, "/v");
            param(JSON_CAST_TYPE, family == 7 ? "ARRAY_VARCHAR" : "VARCHAR");
        }
        if (array)
            info.mutable_field_schema()->set_element_type(
                schemapb::DataType::VarChar);
        if (family == 1) {
            auto* p = info.mutable_field_schema()->add_type_params();
            p->set_key("enable_analyzer");
            p->set_value("true");
        }
        if (rows)
            info.add_insert_files(InsertPath());
        auto prepared = AdaptBuildIndexInfo(
            info,
            family == 1 ? BuildPurpose::TextIndex : BuildPurpose::ScalarIndex);
        prepared.request.staging_parent = staging;
        prepared.request.params["local_dir"] = staging;
        if (rows) {
            auto data = storage::CreateFieldData(
                static_cast<DataType>(type),
                array ? DataType::VARCHAR : DataType::NONE,
                false);
            if (json) {
                std::vector<Json> values;
                values.reserve(rows);
                for (size_t row = 0; row < rows; ++row)
                    values.emplace_back(std::string_view(
                        family == 7 ? R"({"v":["alpha","beta"]})"
                        : row % 2   ? R"({"v":"alpha"})"
                                    : R"({"v":"beta"})"));
                data->FillFieldData(values.data(), rows);
            } else if (array) {
                schemapb::ScalarField values;
                values.mutable_string_data()->add_data("alpha");
                values.mutable_string_data()->add_data("beta");
                std::vector<Array> arrays(rows, Array(values));
                data->FillFieldData(arrays.data(), rows);
            } else {
                std::vector<std::string> values;
                values.reserve(rows);
                for (size_t row = 0; row < rows; ++row)
                    values.push_back(row % 2 ? "alpha" : "beta");
                data->FillFieldData(values.data(), rows);
            }
            WriteInsert(prepared.file_manager_context, data);
        }
        return prepared;
    }

    void
    RunLoadPrecancel(bool through_c_api);

    void
    RunLoadCancellation(bool through_c_api);

    void
    RunPrecancel(bool through_c_api);

    void
    RunCancellationAndRetry(bool through_c_api);

    // Decode the actual C status without changing its native error code.
    static void
    RequireCapiSuccess(CStatus status) {
        auto release = folly::makeGuard([&] {
            if (status.error_code != Success)
                std::free(const_cast<char*>(status.error_msg));
        });
        if (status.error_code != Success) {
            throw SegcoreError(static_cast<ErrorCode>(status.error_code),
                               status.error_msg ? status.error_msg
                                                : "missing C status message");
        }
    }

    // Cancellation poisons this one-shot session and must not publish or retain staging.
    void
    ExpectCancelled(BuildSession& session,
                    auto&& build,
                    const std::vector<std::string>& remote,
                    const std::string& staging) {
        try {
            build();
            ADD_FAILURE() << "cancelled build returned successfully";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        EXPECT_THROW(session.Publish(), SegcoreError);
        EXPECT_THROW(session.Build(), SegcoreError);
        EXPECT_EQ(RemoteEntries(), remote);
        EXPECT_TRUE(std::filesystem::is_empty(staging));
    }
};

// Observe real binlog I/O and optionally hold its destination until released.
class LoadDataChunkManager : public storage::LocalChunkManager {
 public:
    using LocalChunkManager::LocalChunkManager;
    uint64_t
    Size(const std::string& path) override {
        ++sizes;
        return LocalChunkManager::Size(path);
    }
    uint64_t
    Read(const std::string& path, void* output, uint64_t bytes) override {
        ++reads;
        if (on_read)
            on_read();
        return LocalChunkManager::Read(path, output, bytes);
    }
    std::atomic<size_t> sizes{0}, reads{0};
    std::function<void()> on_read;
};

void
NativeBuildSessionCancellationTest::RunLoadPrecancel(bool through_c_api) {
    auto staging = storage::LocalDirectory::CreateOwned(
        "/tmp", "load-cancel-XXXXXX", "load cancellation");
    for (const size_t rows : {0, 16}) {
        SCOPED_TRACE(rows);
        auto prepared = Prepare(rows, staging->Path());
        auto chunks = std::make_shared<LoadDataChunkManager>(remote_->Path());
        prepared.file_manager_context.chunkManagerPtr = chunks;
        BuildSession session(prepared.request, prepared.file_manager_context);
        folly::CancellationSource cancel;
        cancel.requestCancellation();
        auto source = NewLoadCancellationSource();
        auto release_source =
            folly::makeGuard([&] { ReleaseLoadCancellationSource(source); });
        CancelLoadCancellationSource(source);
        ExpectCancelled(
            session,
            [&] {
                if (through_c_api)
                    RequireCapiSuccess(
                        LoadIndexDataWithCancellation(&session, source));
                else
                    session.LoadData(cancel.getToken());
            },
            RemoteEntries(),
            staging->Path());
        EXPECT_EQ(chunks->sizes, 0);
        EXPECT_EQ(chunks->reads, 0);
        EXPECT_THROW(session.TryReserveBuild(), SegcoreError);
        EXPECT_THROW(session.LoadData(), SegcoreError);
    }
}

void
NativeBuildSessionCancellationTest::RunLoadCancellation(bool through_c_api) {
    auto staging = storage::LocalDirectory::CreateOwned(
        "/tmp", "load-cancel-XXXXXX", "load cancellation");
    auto prepared = Prepare(16, staging->Path());
    auto chunks = std::make_shared<LoadDataChunkManager>(remote_->Path());
    prepared.file_manager_context.chunkManagerPtr = chunks;
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::latch release{1};
    chunks->on_read = [&] {
        entered.set_value();
        release.wait();
    };
    BuildSession session(prepared.request, prepared.file_manager_context);
    folly::CancellationSource cancel;
    auto source = NewLoadCancellationSource();
    auto release_source =
        folly::makeGuard([&] { ReleaseLoadCancellationSource(source); });
    const auto before = RemoteEntries();
    auto pending = std::async(std::launch::async, [&] {
        if (through_c_api)
            RequireCapiSuccess(LoadIndexDataWithCancellation(&session, source));
        else
            session.LoadData(cancel.getToken());
    });
    auto drain = folly::makeGuard([&] {
        release.count_down();
        pending.wait();
    });
    ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    cancel.requestCancellation();
    CancelLoadCancellationSource(source);
    EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    drain.dismiss();
    release.count_down();
    ExpectCancelled(
        session, [&] { pending.get(); }, before, staging->Path());
    EXPECT_THROW(session.TryReserveBuild(), SegcoreError);
    EXPECT_THROW(session.LoadData(), SegcoreError);
    EXPECT_EQ(chunks->reads, 1);

    chunks->on_read = {};
    BuildSession retry(prepared.request, prepared.file_manager_context);
    if (through_c_api)
        ASSERT_NO_THROW(
            RequireCapiSuccess(LoadIndexDataWithCancellation(&retry, nullptr)));
    else
        ASSERT_NO_THROW(retry.LoadData());
    ASSERT_NO_THROW(retry.Build());
    const auto stats = retry.Publish();
    EXPECT_EQ(stats.Files().size(), 1);
    EXPECT_GT(stats.MemSize(), 0);
    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
}

void
NativeBuildSessionCancellationTest::RunPrecancel(bool through_c_api) {
    auto staging = storage::LocalDirectory::CreateOwned(
        "/tmp", "session-cancel-XXXXXX", "cancel staging");
    for (const size_t rows : {0, 16}) {
        SCOPED_TRACE(rows);
        auto prepared = Prepare(rows, staging->Path());
        BuildSession session(prepared.request, prepared.file_manager_context);
        session.LoadData();
        const auto before = RemoteEntries();
        folly::CancellationSource cancel;
        cancel.requestCancellation();
        auto c_source = NewLoadCancellationSource();
        auto release =
            folly::makeGuard([&] { ReleaseLoadCancellationSource(c_source); });
        CancelLoadCancellationSource(c_source);
        ExpectCancelled(
            session,
            [&] {
                if (through_c_api)
                    RequireCapiSuccess(
                        BuildIndexWithCancellation(&session, c_source));
                else
                    session.Build(cancel.getToken());
            },
            before,
            staging->Path());
    }
}

void
NativeBuildSessionCancellationTest::RunCancellationAndRetry(
    bool through_c_api) {
    auto staging = storage::LocalDirectory::CreateOwned(
        "/tmp", "session-cancel-XXXXXX", "cancel staging");
    auto prepared = Prepare(40000, staging->Path());
    BuildSession session(prepared.request, prepared.file_manager_context);
    session.LoadData();
    const auto before = RemoteEntries();
    const auto previous = knowhere::ThreadPool::GetGlobalBuildThreadPoolSize();
    auto restore = folly::makeGuard([&] {
        config::KnowhereInitBuildThreadPool(std::max<size_t>(1, previous));
    });
    config::KnowhereInitBuildThreadPool(4);
    auto pool = knowhere::ThreadPool::GetGlobalBuildThreadPool();
    folly::CancellationSource cancel;
    auto c_source = NewLoadCancellationSource();
    auto release_source =
        folly::makeGuard([&] { ReleaseLoadCancellationSource(c_source); });
    std::latch entered(4), release(1), exited(4);
    auto unblock = folly::makeGuard([&] { release.count_down(); });
    for (size_t i = 0; i < 4; ++i)
        pool->GetPool().add([&] {
            entered.count_down();
            release.wait();
            exited.count_down();
        });
    entered.wait();
    auto pending = std::async(std::launch::async, [&] {
        if (through_c_api)
            RequireCapiSuccess(BuildIndexWithCancellation(&session, c_source));
        else
            session.Build(cancel.getToken());
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (pool->GetPool().getTaskQueueSize() == 0 &&
           pending.wait_for(std::chrono::milliseconds(0)) !=
               std::future_status::ready &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const bool queued = pool->GetPool().getTaskQueueSize() != 0;
    cancel.requestCancellation();
    CancelLoadCancellationSource(c_source);
    if (queued)
        EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
    unblock.dismiss();
    release.count_down();
    exited.wait();
    ExpectCancelled(
        session, [&] { pending.get(); }, before, staging->Path());
    EXPECT_TRUE(queued) << "session never submitted sorting work";

    BuildSession retry(prepared.request, prepared.file_manager_context);
    retry.LoadData();
    folly::CancellationSource active;
    auto fresh_source = NewLoadCancellationSource();
    auto release_fresh =
        folly::makeGuard([&] { ReleaseLoadCancellationSource(fresh_source); });
    if (through_c_api)
        ASSERT_NO_THROW(RequireCapiSuccess(
            BuildIndexWithCancellation(&retry, fresh_source)));
    else
        ASSERT_NO_THROW(retry.Build(active.getToken()));
    const auto stats = retry.Publish();
    ASSERT_EQ(stats.Files().size(), 1);
    EXPECT_GT(stats.MemSize(), 0);
    storage::LoadOptions options;
    options.params = prepared.request.params;
    auto source =
        index::InspectPackedIndexFile({stats.Files()[0].file_name},
                                      prepared.file_manager_context,
                                      prepared.request.output.storage_namespace,
                                      nullptr,
                                      6);
    options.params = index::AnnotateJsonProjectionCompleteness(
        std::move(options.params), source.Directory(), source.Metadata());
    auto reader = index::LoaderRegistry::Instance()
                      .Lookup(prepared.request.family)
                      .Load({index::OpenedIndexSource{std::move(source)},
                             options,
                             index::test::TestIndexCacheConfig()})
                      ->CreateReader(nullptr);
    EXPECT_EQ(reader->Count(), 40000);
    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
}

TEST_P(NativeBuildSessionCancellationTest, LoadPrecancelDoesNotReadInput) {
    RunLoadPrecancel(false);
}
TEST_P(NativeBuildSessionCancellationTest, LoadCancellationDrainsAndRebuilds) {
    RunLoadCancellation(false);
}
TEST_P(NativeBuildSessionCancellationTest, CapiLoadPrecancelDoesNotReadInput) {
    RunLoadPrecancel(true);
}
TEST_P(NativeBuildSessionCancellationTest,
       CapiLoadCancellationDrainsAndRebuilds) {
    RunLoadCancellation(true);
}

TEST_P(NativeBuildSessionCancellationTest,
       PrecancelCannotPublishEvenEmptyInput) {
    RunPrecancel(false);
}
TEST_P(NativeBuildSessionCancellationTest,
       CancelDuringFinishThenRebuildAndPublish) {
    RunCancellationAndRetry(false);
}
TEST_P(NativeBuildSessionCancellationTest,
       CapiPrecancelCannotPublishEvenEmptyInput) {
    RunPrecancel(true);
}
TEST_P(NativeBuildSessionCancellationTest,
       CapiCancelDuringFinishThenRebuildAndPublish) {
    RunCancellationAndRetry(true);
}

TEST_F(BuildSessionTest, CapiCancellationPreservesInvalidStateErrors) {
    auto source = NewLoadCancellationSource();
    auto release =
        folly::makeGuard([&] { ReleaseLoadCancellationSource(source); });
    CancelLoadCancellationSource(source);
    auto prepared = AdaptBuildIndexInfo(
        BuildInfo(
            schemapb::DataType::VarChar, index::INVERTED_INDEX_TYPE, 0, 6),
        BuildPurpose::ScalarIndex);
    BuildSession session(prepared.request, prepared.file_manager_context);
    for (auto handle :
         {static_cast<CIndex>(nullptr), static_cast<CIndex>(&session)}) {
        auto status = BuildIndexWithCancellation(handle, source);
        auto free_status = folly::makeGuard([&] {
            if (status.error_code != Success)
                std::free(const_cast<char*>(status.error_msg));
        });
        EXPECT_EQ(status.error_code, UnexpectedError);
        ASSERT_NE(status.error_msg, nullptr);
        EXPECT_NE(
            std::string(status.error_msg)
                .find(handle ? "requires prepared input" : "handle was null"),
            std::string::npos);
    }
    session.LoadData();
    auto status = BuildIndexWithCancellation(&session, nullptr);
    auto free_status = folly::makeGuard([&] {
        if (status.error_code != Success)
            std::free(const_cast<char*>(status.error_msg));
    });
    EXPECT_EQ(status.error_code, Success);
}

TEST_F(BuildSessionTest, CapiLoadKeepsLegacyEntryAndStateValidation) {
    auto check = [](CStatus status, ErrorCode expected) {
        auto release = folly::makeGuard([&] {
            if (status.error_code != Success)
                std::free(const_cast<char*>(status.error_msg));
        });
        EXPECT_EQ(status.error_code, expected);
    };
    check(LoadIndexDataWithCancellation(nullptr, nullptr), UnexpectedError);
    auto prepared = AdaptBuildIndexInfo(
        BuildInfo(
            schemapb::DataType::VarChar, index::INVERTED_INDEX_TYPE, 0, 6),
        BuildPurpose::ScalarIndex);
    for (const bool legacy : {false, true}) {
        SCOPED_TRACE(legacy);
        BuildSession session(prepared.request, prepared.file_manager_context);
        check(legacy ? LoadIndexData(&session)
                     : LoadIndexDataWithCancellation(&session, nullptr),
              Success);
        check(LoadIndexDataWithCancellation(&session, nullptr),
              UnexpectedError);
        check(BuildIndex(&session), Success);
    }
}

INSTANTIATE_TEST_SUITE_P(
    ModesAndFamilies,
    NativeBuildSessionCancellationTest,
    testing::Combine(
        ::testing::ValuesIn(milvus::index::test::AvocetTestBackendIds()),
        testing::Values(0, 1, 2, 4, 5, 6, 7)));

}  // namespace
}  // namespace milvus::indexbuilder
