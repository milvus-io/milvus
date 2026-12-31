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

#include <arrow/api.h>
#include <arrow/record_batch.h>
#include <nlohmann/json.hpp>
#include <parquet/properties.h>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <exception>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "index/IndexStats.h"
#include "index/Meta.h"
#include "index/ScalarIndexSort.h"
#include "index/StringIndexMarisa.h"
#include "index/VectorDiskIndex.h"
#include "index/VectorMemIndex.h"
#include "indexbuilder/IndexCreatorBase.h"
#include "indexbuilder/IndexFactory.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/expected.h"
#include "knowhere/version.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/packed/writer.h"
#include "segcore/Collection.h"
#include "storage/BinlogReader.h"
#include "storage/ChunkManager.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/FileManager.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/TmpPath.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::storage;

class StorageV2IndexRawDataTest : public ::testing::Test {
    void
    SetUp() override {
        auto storage_config = gen_local_storage_config(path_);
        fs_ = storage::InitArrowFileSystem(storage_config);
        cm_ = storage::CreateChunkManager(storage_config);
    }

 protected:
    storage::ChunkManagerPtr cm_;
    milvus_storage::ArrowFileSystemPtr fs_;
    std::string path_ = TestLocalPath;
    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t index_build_id = 4001;
    int64_t index_version = 4001;
};

TEST_F(StorageV2IndexRawDataTest,
       MilvusTableManifestBindingControlsIndexReads) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(
        FieldName("first"), FieldId(101), DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("second"),
                     FieldId(103),
                     DataType::INT64,
                     false,
                     std::nullopt);
    arrow::Int64Builder first_builder;
    arrow::Int64Builder second_builder;
    ASSERT_TRUE(first_builder.AppendValues({11, 12}).ok());
    ASSERT_TRUE(second_builder.AppendValues({31, 32}).ok());
    auto first = first_builder.Finish().ValueOrDie();
    auto second = second_builder.Finish().ValueOrDie();
    auto batch = arrow::RecordBatch::Make(
        schema->ConvertToLoonArrowSchema(), 2, {first, second});
    auto source_path = path_ + "/mapping_index_source";
    auto target_path = path_ + "/mapping_index_target";
    std::filesystem::remove_all(source_path);
    std::filesystem::remove_all(target_path);
    auto version = milvus::test::WriteRecordBatchesToV3(
        schema, source_path, {batch}, "101|103");
    auto properties = LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    auto source = GetLoonManifest(
        nlohmann::json({{"base_path", source_path}, {"ver", version}}).dump(),
        properties);
    auto groups = source->columnGroups();
    for (auto& group : groups) {
        group = std::make_shared<milvus_storage::api::ColumnGroup>(*group);
        for (auto& file : group->files) {
            file.properties["milvus_table.field_id_mapping"] =
                R"({"101":"103","103":"101"})";
        }
    }
    auto transaction = milvus_storage::api::transaction::Transaction::Open(
                           GetDefaultArrowFileSystem(), target_path)
                           .ValueOrDie();
    transaction->AppendFiles(groups);
    auto target_version = transaction->Commit().ValueOrDie();
    auto target_manifest =
        nlohmann::json({{"base_path", target_path}, {"ver", target_version}})
            .dump();
    auto meta = gen_field_meta(collection_id,
                               partition_id,
                               segment_id,
                               101,
                               DataType::INT64,
                               DataType::NONE,
                               false);
    meta.field_schema.set_external_field("second");
    std::vector<int64_t> values;
    IterateFieldDataFromManifest(
        target_manifest,
        properties,
        meta,
        DataType::INT64,
        1,
        DataType::NONE,
        StorageColumnMapping{"101", "101", true},
        [&](FieldDataPtr data) {
            auto begin = static_cast<const int64_t*>(data->Data());
            values.insert(values.end(), begin, begin + data->get_num_rows());
        });
    EXPECT_EQ(values, (std::vector<int64_t>{31, 32}));
    std::filesystem::remove_all(source_path);
    std::filesystem::remove_all(target_path);
}

TEST_F(StorageV2IndexRawDataTest, MissingMappedFieldCannotBuildDefaultIndex) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldName("existing"),
                     FieldId(101),
                     DataType::INT64,
                     false,
                     std::nullopt);
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues({11, 12}).ok());
    auto batch = arrow::RecordBatch::Make(
        schema->ConvertToLoonArrowSchema(), 2, {builder.Finish().ValueOrDie()});
    auto source_path = path_ + "/missing_index_source";
    auto target_path = path_ + "/missing_index_target";
    std::filesystem::remove_all(source_path);
    std::filesystem::remove_all(target_path);
    auto version = milvus::test::WriteRecordBatchesToV3(
        schema, source_path, {batch}, "101");
    auto properties = LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    const auto legacy_manifest =
        nlohmann::json({{"base_path", source_path}, {"ver", version}}).dump();
    auto groups = GetLoonManifest(legacy_manifest, properties)->columnGroups();
    for (auto& group : groups) {
        group = std::make_shared<milvus_storage::api::ColumnGroup>(*group);
        for (auto& file : group->files) {
            file.properties["milvus_table.field_id_mapping"] =
                R"({"103":"101"})";
        }
    }
    auto transaction = milvus_storage::api::transaction::Transaction::Open(
                           GetDefaultArrowFileSystem(), target_path)
                           .ValueOrDie();
    transaction->AppendFiles(groups);
    const auto target_version = transaction->Commit().ValueOrDie();
    const auto mapped_manifest =
        nlohmann::json({{"base_path", target_path}, {"ver", target_version}})
            .dump();

    for (const auto& manifest : {legacy_manifest, mapped_manifest}) {
        for (bool has_default : {false, true}) {
            SCOPED_TRACE(manifest);
            SCOPED_TRACE(has_default);
            auto meta = gen_field_meta(collection_id,
                                       partition_id,
                                       segment_id,
                                       105,
                                       DataType::INT64,
                                       DataType::NONE,
                                       true);
            meta.field_schema.set_external_field("extra");
            if (has_default) {
                meta.field_schema.mutable_default_value()->set_long_data(7);
            }
            try {
                IterateFieldDataFromManifest(
                    manifest,
                    properties,
                    meta,
                    DataType::INT64,
                    1,
                    DataType::NONE,
                    StorageColumnMapping{"105", "105", true},
                    [&](FieldDataPtr) {});
                ADD_FAILURE() << "an unrefreshed mapped field must not build a "
                                 "NULL/default index";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::FieldNotLoaded);
                EXPECT_NE(
                    std::string(error.what()).find("RefreshExternalCollection"),
                    std::string::npos);
            }
            // Normal internal manifests (without milvus_table.field_id_mapping)
            // remain eligible for schema-evolution defaults, while explicitly
            // mapped milvus-table manifests must never synthesize defaults even
            // when the caller omits external column metadata.
            meta.field_schema.clear_external_field();
            if (manifest == legacy_manifest) {
                size_t visited = 0;
                EXPECT_NO_THROW(IterateFieldDataFromManifest(
                    manifest,
                    properties,
                    meta,
                    DataType::INT64,
                    1,
                    DataType::NONE,
                    StorageColumnMapping{"105", "105", false},
                    [&](FieldDataPtr data) {
                        visited += data->get_num_rows();
                    }));
                EXPECT_EQ(visited, 0);
            } else {
                try {
                    IterateFieldDataFromManifest(
                        manifest,
                        properties,
                        meta,
                        DataType::INT64,
                        1,
                        DataType::NONE,
                        StorageColumnMapping{"105", "105", false},
                        [&](FieldDataPtr) {});
                    ADD_FAILURE() << "an unmapped field on a mapped "
                                     "milvus-table manifest must not build a "
                                     "NULL/default index";
                } catch (const SegcoreError& error) {
                    EXPECT_EQ(error.get_error_code(),
                              ErrorCode::FieldNotLoaded);
                }
            }
        }
    }
    std::filesystem::remove_all(source_path);
    std::filesystem::remove_all(target_path);
}

TEST_F(StorageV2IndexRawDataTest, TestGetRawData) {
    GTEST_SKIP() << "TODO: fix ut logic after behavior change";
    auto schema = gen_all_data_types_schema();
    schema->get_field_id(FieldName("embeddings"));

    int64_t per_batch = 1000;
    int64_t n_batch = 3;
    int64_t dim = 128;
    // Write data to storage v2
    auto paths =
        std::vector<std::string>{path_ + "/0/19530", path_ + "/1/19531"};
    ASSERT_TRUE(fs_->CreateDir(path_ + "/0").ok());
    ASSERT_TRUE(fs_->CreateDir(path_ + "/1").ok());
    auto column_groups = std::vector<std::vector<int>>{
        {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}, {15}};
    auto writer_memory = 16 * 1024 * 1024;
    auto storage_config = milvus_storage::StorageConfig();
    auto arrow_schema = schema->ConvertToArrowSchema();
    auto result = milvus_storage::PackedRecordBatchWriter::Make(
        fs_,
        paths,
        arrow_schema,
        storage_config,
        column_groups,
        writer_memory,
        ::parquet::default_writer_properties());
    EXPECT_TRUE(result.ok());
    auto writer = result.ValueOrDie();
    for (int64_t i = 0; i < n_batch; i++) {
        auto dataset = DataGen(schema, per_batch);
        auto record_batch =
            ConvertToArrowRecordBatch(dataset, dim, arrow_schema);

        EXPECT_TRUE(writer->Write(record_batch).ok());
    }
    EXPECT_TRUE(writer->Close().ok());

    {
        // test memory file manager
        auto int64_field = schema->get_field_id(FieldName("int64"));

        milvus::Config config;
        config["index_type"] = milvus::index::INVERTED_INDEX_TYPE;
        config[SEGMENT_INSERT_FILES_KEY] =
            std::vector<std::vector<std::string>>{{paths[0]}, {paths[1]}};
        config[STORAGE_VERSION_KEY] = STORAGE_V2;
        config[DATA_TYPE_KEY] = milvus::DataType::INT64;
        config[DIM_KEY] = 0;

        auto field_meta = gen_field_meta(collection_id,
                                         partition_id,
                                         segment_id,
                                         int64_field.get(),
                                         milvus::DataType::INT64,
                                         milvus::DataType::NONE,
                                         false);
        auto index_meta = gen_index_meta(
            segment_id, int64_field.get(), index_build_id, index_version);
        storage::FileManagerContext ctx(field_meta, index_meta, cm_, fs_);

        auto index = indexbuilder::IndexFactory::GetInstance().CreateIndex(
            milvus::DataType::INT64, config, ctx);
        index->Build();

        auto create_index_result = index->Upload();
        auto memSize = create_index_result->GetMemSize();
        auto serializedSize = create_index_result->GetSerializedSize();
        ASSERT_GT(memSize, 0);
        ASSERT_GT(serializedSize, 0);
        auto index_files = create_index_result->GetIndexFiles();
    }

    {
        // test disk file manager
        auto float_field = schema->get_field_id(FieldName("float"));

        milvus::Config config;
        config["index_type"] = milvus::index::INVERTED_INDEX_TYPE;
        config[SEGMENT_INSERT_FILES_KEY] =
            std::vector<std::vector<std::string>>{{paths[0]}, {paths[1]}};
        config[STORAGE_VERSION_KEY] = STORAGE_V2;
        config[DATA_TYPE_KEY] = milvus::DataType::FLOAT;
        config[DIM_KEY] = 0;

        IndexMeta index_meta = {segment_id,
                                float_field.get(),
                                index_build_id,
                                index_version,
                                "opt_fields",
                                "field_name",
                                milvus::DataType::VECTOR_FLOAT,
                                1};
        FieldDataMeta field_data_meta = {
            collection_id, partition_id, segment_id, float_field.get()};
        auto file_manager =
            std::make_shared<milvus::storage::DiskFileManagerImpl>(
                storage::FileManagerContext(
                    field_data_meta, index_meta, cm_, fs_));
        auto res = file_manager->CacheRawDataToDisk<float>(config);
        ASSERT_EQ(res.path,
                  file_manager->GetLocalRawDataObjectPrefix() + "raw_data");
    }

    {
        // test scalar index sort
        auto int32_field = schema->get_field_id(FieldName("int32"));
        milvus::Config config;
        config["index_type"] = milvus::index::INVERTED_INDEX_TYPE;
        config[SEGMENT_INSERT_FILES_KEY] =
            std::vector<std::vector<std::string>>{{paths[0]}, {paths[1]}};
        config[STORAGE_VERSION_KEY] = STORAGE_V2;
        config[DATA_TYPE_KEY] = milvus::DataType::INT32;
        config[DIM_KEY] = 0;

        IndexMeta index_meta = {segment_id,
                                int32_field.get(),
                                index_build_id,
                                index_version,
                                "opt_fields",
                                "int32",
                                milvus::DataType::INT32,
                                0};
        FieldDataMeta field_data_meta = {
            collection_id, partition_id, segment_id, int32_field.get()};
        auto ctx =
            storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_);

        auto int32_index = milvus::index::CreateScalarIndexSort<int32_t>(ctx);
        int32_index->Build(config);
    }

    {
        // test string index marisa
        auto varchar_field = schema->get_field_id(FieldName("varchar"));

        milvus::Config config;
        config["index_type"] = milvus::index::INVERTED_INDEX_TYPE;
        config[SEGMENT_INSERT_FILES_KEY] =
            std::vector<std::vector<std::string>>{{paths[0]}, {paths[1]}};
        config[STORAGE_VERSION_KEY] = STORAGE_V2;
        config[DATA_TYPE_KEY] = milvus::DataType::VARCHAR;
        config[DIM_KEY] = 0;

        IndexMeta index_meta = {segment_id,
                                varchar_field.get(),
                                index_build_id,
                                index_version,
                                "opt_fields",
                                "varchar",
                                milvus::DataType::VARCHAR,
                                0};
        FieldDataMeta field_data_meta = {
            collection_id, partition_id, segment_id, varchar_field.get()};
        auto ctx =
            storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_);

        auto string_index =
            std::make_unique<milvus::index::StringIndexMarisa>(ctx);
        string_index->Build(config);
    }

    {
        // test vector disk ann index
        auto vec_field = schema->get_field_id(FieldName("embeddings"));
        auto index_type = knowhere::IndexEnum::INDEX_DISKANN;

        milvus::Config config;
        config["index_type"] = index_type;
        config[SEGMENT_INSERT_FILES_KEY] =
            std::vector<std::vector<std::string>>{{paths[0]}, {paths[1]}};
        config[STORAGE_VERSION_KEY] = STORAGE_V2;
        config[DATA_TYPE_KEY] = milvus::DataType::VECTOR_FLOAT;
        config[DIM_KEY] = 0;
        config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = std::to_string(2);
        auto metric_type = knowhere::metric::L2;

        IndexMeta index_meta = {segment_id,
                                vec_field.get(),
                                index_build_id,
                                index_version,
                                "opt_fields",
                                "embeddings",
                                milvus::DataType::VECTOR_FLOAT,
                                0};
        FieldDataMeta field_data_meta = {
            collection_id, partition_id, segment_id, vec_field.get()};
        auto ctx =
            storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_);

        try {
            auto vec_index =
                std::make_unique<milvus::index::VectorDiskAnnIndex<float>>(
                    milvus::DataType::NONE, index_type, metric_type, 6, ctx);
            vec_index->Build(config);
        } catch (const std::exception& e) {
            std::cout << "Exception: " << e.what() << std::endl;
        }
    }
}
// End-to-end coverage for the raw-data spill used by disk index build:
// manifest -> CacheRawDataToDisk -> local file, asserting the on-disk
// header and payload against the source data. The pre-existing
// TestGetRawData above is skipped, which left this path — the one that
// downloads and writes tens of GB per build — without any effective test.
// A regression that changed this path's file-creation semantics shipped
// unnoticed because of that gap; this case reproduces it in one run.
class CacheRawDataToDiskTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        auto storage_config = gen_local_storage_config(path_);
        fs_ = storage::InitArrowFileSystem(storage_config);
        cm_ = storage::CreateChunkManager(storage_config);
    }

    storage::ChunkManagerPtr cm_;
    milvus_storage::ArrowFileSystemPtr fs_;
    std::string path_ = TestLocalPath;
    int64_t collection_id = 1;
    int64_t partition_id = 2;
    int64_t segment_id = 3;
    int64_t index_build_id = 4101;
    int64_t index_version = 4101;
};

TEST_F(CacheRawDataToDiskTest, ManifestRoundTripHeaderAndPayload) {
    constexpr int64_t kDim = 16;
    constexpr int64_t kPerBatch = 500;
    constexpr int64_t kNumBatch = 3;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto vec_fid =
        schema->AddDebugField("vec", DataType::VECTOR_FLOAT, kDim, "L2");
    schema->set_primary_field_id(pk_fid);

    std::string base_path = "cache_raw_data_e2e_seg";
    milvus::test::V3SegmentTestData data(
        schema, kNumBatch, kPerBatch, kDim, path_, base_path);
    const int64_t total_rows = data.TotalRows();

    auto field_meta = gen_field_meta(collection_id,
                                     partition_id,
                                     segment_id,
                                     vec_fid.get(),
                                     DataType::VECTOR_FLOAT,
                                     DataType::NONE,
                                     false);
    auto index_meta = gen_index_meta(
        segment_id, vec_fid.get(), index_build_id, index_version);
    storage::FileManagerContext ctx(field_meta, index_meta, cm_, fs_);
    ctx.set_loon_ffi_properties(
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties());

    milvus::Config config;
    config[STORAGE_VERSION_KEY] = STORAGE_V3;
    config[SEGMENT_MANIFEST_KEY] = data.ManifestPathJson();
    config[DATA_TYPE_KEY] = DataType::VECTOR_FLOAT;
    config[ELEMENT_TYPE_KEY] = DataType::NONE;
    config[DIM_KEY] = kDim;
    config[INDEX_NUM_ROWS_KEY] = total_rows;
    config[SEGMENT_INSERT_FILES_KEY] =
        std::vector<std::vector<std::string>>{{}};

    auto file_manager =
        std::make_shared<milvus::storage::DiskFileManagerImpl>(ctx);
    auto cached_data = file_manager->CacheRawDataToDisk<float>(config);
    const auto& local_path = cached_data.path;
    ASSERT_EQ(local_path,
              file_manager->GetLocalRawDataObjectPrefix() + "raw_data");

    // The file must exist and be exactly header + payload; a wrong size
    // means the header reservation or the tail handling is broken.
    ASSERT_TRUE(std::filesystem::exists(local_path)) << local_path;
    const int64_t expected_size =
        2 * sizeof(uint32_t) + total_rows * kDim * sizeof(float);
    EXPECT_EQ(std::filesystem::file_size(local_path),
              static_cast<uintmax_t>(expected_size));

    std::ifstream in(local_path, std::ios::binary);
    ASSERT_TRUE(in.is_open());
    uint32_t got_rows = 0, got_dim = 0;
    in.read(reinterpret_cast<char*>(&got_rows), sizeof(got_rows));
    in.read(reinterpret_cast<char*>(&got_dim), sizeof(got_dim));
    EXPECT_EQ(got_rows, static_cast<uint32_t>(total_rows));
    EXPECT_EQ(got_dim, static_cast<uint32_t>(kDim));
    EXPECT_EQ(cached_data.rows, got_rows);
    EXPECT_EQ(cached_data.dim, got_dim);

    // Payload must be finite and fully written; a short read here would
    // mean the tail of the last batch never reached the file.
    std::vector<float> payload(total_rows * kDim);
    in.read(reinterpret_cast<char*>(payload.data()),
            payload.size() * sizeof(float));
    EXPECT_EQ(in.gcount(),
              static_cast<std::streamsize>(payload.size() * sizeof(float)));
    for (size_t i = 0; i < payload.size(); ++i) {
        ASSERT_TRUE(std::isfinite(payload[i])) << "row-major offset " << i;
    }
}

TEST_F(StorageV2IndexRawDataTest, BuildDenseIndexWithoutManifest) {
    constexpr int64_t dim = 16;
    constexpr int64_t rows = 100;
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto vector = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->set_primary_field_id(pk);
    auto arrow_schema = schema->ConvertToArrowSchema();
    milvus::test::TmpPath temp_path;
    auto group_path = temp_path.get() / "0";
    ASSERT_TRUE(fs_->CreateDir(group_path.string(), true).ok());
    // Both indexes must preserve the same supplied order across files.
    std::vector<std::string> paths{(group_path / "10").string(),
                                   (group_path / "2").string()};
    std::vector<std::vector<int>> column_groups{{0, 1}};
    auto storage_config = milvus_storage::StorageConfig();
    auto data = DataGen(schema, rows);
    auto batch = ConvertToArrowRecordBatch(data, dim, arrow_schema);
    for (size_t i = 0; i < paths.size(); ++i) {
        std::vector<std::string> files{paths[i]};
        auto writer = milvus_storage::PackedRecordBatchWriter::Make(
                          fs_,
                          files,
                          arrow_schema,
                          storage_config,
                          column_groups,
                          16 * 1024 * 1024,
                          ::parquet::default_writer_properties())
                          .ValueOrDie();
        ASSERT_TRUE(writer->Write(batch->Slice(i * (rows / 2), rows / 2)).ok());
        ASSERT_TRUE(writer->Close().ok());
    }
    auto field_meta = gen_field_meta(collection_id,
                                     partition_id,
                                     segment_id,
                                     vector.get(),
                                     DataType::VECTOR_FLOAT,
                                     DataType::NONE,
                                     false);
    auto index_meta =
        gen_index_meta(segment_id, vector.get(), index_build_id, index_version);
    storage::FileManagerContext context(field_meta, index_meta, cm_, fs_);
    struct PreparedDenseIndex : index::VectorMemIndex<float> {
        using VectorMemIndex::VectorMemIndex;
        const DatasetPtr&
        PreparedDataset() const {
            return build_input_->dataset;
        }
    };
    PreparedDenseIndex index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        true,
        context);
    Config config{{STORAGE_VERSION_KEY, STORAGE_V2},
                  {SEGMENT_MANIFEST_KEY, ""},
                  {SEGMENT_INSERT_FILES_KEY,
                   std::vector<std::vector<std::string>>{paths}},
                  {DATA_TYPE_KEY, DataType::VECTOR_FLOAT},
                  {ELEMENT_TYPE_KEY, DataType::NONE},
                  {DIM_KEY, dim},
                  {INDEX_NUM_ROWS_KEY, rows},
                  {knowhere::meta::METRIC_TYPE, knowhere::metric::L2}};
    ASSERT_NO_THROW(index.Prepare(config));
    const auto& dataset = index.PreparedDataset();
    const auto* values = dataset->GetTensor();
    ASSERT_NE(values, nullptr);
    const auto vectors = data.get_col<float>(vector);
    ASSERT_EQ(dataset->GetRows(), rows);
    ASSERT_EQ(dataset->GetDim(), dim);
    for (int64_t i = 0; i < rows * dim; ++i) {
        ASSERT_EQ(static_cast<const float*>(values)[i], vectors[i]);
    }
    auto owned = dataset->TakeBuildTensor();
    ASSERT_NE(owned, nullptr);
    EXPECT_EQ(owned.get(), values);
    EXPECT_EQ(dataset->GetTensor(), nullptr);
    dataset->SetTensor(std::move(owned));
    ASSERT_NO_THROW(index.Build(config));
    EXPECT_EQ(index.Count(), rows);

    storage::FileManagerContext pk_context(
        gen_field_meta(
            collection_id, partition_id, segment_id, pk.get(), DataType::INT64),
        gen_index_meta(segment_id, pk.get(), index_build_id + 1, index_version),
        cm_,
        fs_);
    auto pk_index = milvus::index::CreateScalarIndexSort<int64_t>(pk_context);
    Config pk_config{{STORAGE_VERSION_KEY, STORAGE_V2},
                     {SEGMENT_INSERT_FILES_KEY,
                      std::vector<std::vector<std::string>>{paths}},
                     {DATA_TYPE_KEY, DataType::INT64},
                     {ELEMENT_TYPE_KEY, DataType::NONE},
                     {INDEX_NUM_ROWS_KEY, rows}};
    pk_index->Build(pk_config);
    const auto keys = data.get_col<int64_t>(pk);
    for (int64_t i = 0; i < rows; ++i) {
        ASSERT_EQ(pk_index->Reverse_Lookup(i), keys[i]);
    }
}
