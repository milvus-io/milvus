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
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <exception>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "filemanager/InputStream.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "index/IndexTypeAdapter.h"
#include "indexbuilder/BuildSession.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/expected.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/packed/writer.h"
#include "segcore/Collection.h"
#include "storage/BinlogReader.h"
#include "storage/ChunkManager.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/FileManager.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/ManifestTestUtil.h"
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
    auto outcome = VisitFieldDataFromManifest(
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
            return VisitControl::Continue;
        });
    EXPECT_EQ(outcome, VisitOutcome::Exhausted);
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
            auto index_meta =
                gen_index_meta(segment_id, 105, index_build_id, index_version);
            storage::FileManagerContext context(meta, index_meta, cm_, fs_);
            context.set_loon_ffi_properties(properties);
            context.set_storage_column_mapping(
                105, StorageColumnMapping{"105", "105", true});
            index::IndexTypeAdapterRequest adapter;
            adapter.index_type = index::ASCENDING_SORT;
            adapter.field_type = DataType::INT64;
            adapter.params = Config::object();
            auto adapted = index::AdaptIndexType(adapter);
            indexbuilder::BuildRequest request;
            request.family = std::move(adapted.family);
            request.params = std::move(adapted.params);
            request.value_type = adapted.value_type;
            request.field_id = FieldId(105);
            request.source = indexbuilder::ManifestBuildSource{manifest};
            request.expected_rows = 2;
            request.staging_parent = path_;
            indexbuilder::BuildSession session(request, context);
            try {
                session.BuildFromSource();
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
            context.fieldDataMeta.field_schema.clear_external_field();
            context.set_storage_column_mapping(
                105, StorageColumnMapping{"105", "105", false});
            indexbuilder::BuildSession internal_session(request, context);
            if (manifest == legacy_manifest) {
                EXPECT_NO_THROW(internal_session.BuildFromSource());
            } else {
                try {
                    internal_session.BuildFromSource();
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

    auto make_build_request = [&](FieldId field_id,
                                  DataType field_type,
                                  const std::string& index_type,
                                  const Config& params,
                                  IndexVersion engine_version = 0) {
        index::IndexTypeAdapterRequest adapter;
        adapter.index_type = index_type;
        adapter.field_type = field_type;
        adapter.index_engine_version = engine_version;
        adapter.params = params;
        auto adapted = index::AdaptIndexType(adapter);

        indexbuilder::BuildRequest request;
        request.family = std::move(adapted.family);
        request.params = std::move(adapted.params);
        request.value_type = adapted.value_type;
        request.field_id = field_id;
        request.source =
            indexbuilder::StorageV2BuildSource{{{paths[0]}, {paths[1]}}};
        request.expected_rows = per_batch * n_batch;
        request.staging_parent = path_;
        return request;
    };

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

        indexbuilder::BuildSession session(
            make_build_request(int64_field,
                               DataType::INT64,
                               index::INVERTED_INDEX_TYPE,
                               config),
            ctx);
        session.BuildFromSource();
        const auto stats = session.Publish();
        int64_t serialized_size = 0;
        for (const auto& file : stats.Files()) {
            serialized_size += file.file_size;
        }
        ASSERT_GT(stats.MemSize(), 0);
        ASSERT_GT(serialized_size, 0);
        ASSERT_FALSE(stats.Files().empty());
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
        ASSERT_EQ(res,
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
        auto field_data_meta = gen_field_meta(collection_id,
                                              partition_id,
                                              segment_id,
                                              int32_field.get(),
                                              DataType::INT32,
                                              DataType::NONE,
                                              true);
        auto ctx =
            storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_);

        indexbuilder::BuildSession session(
            make_build_request(
                int32_field, DataType::INT32, index::ASCENDING_SORT, config),
            ctx);
        session.BuildFromSource();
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
        auto field_data_meta = gen_field_meta(collection_id,
                                              partition_id,
                                              segment_id,
                                              varchar_field.get(),
                                              DataType::VARCHAR,
                                              DataType::NONE,
                                              true);
        auto ctx =
            storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_);

        indexbuilder::BuildSession session(
            make_build_request(
                varchar_field, DataType::VARCHAR, index::MARISA_TRIE, config),
            ctx);
        session.BuildFromSource();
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
        config[DIM_KEY] = dim;
        config[index::METRIC_TYPE] = knowhere::metric::L2;
        config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = std::to_string(2);

        IndexMeta index_meta = {segment_id,
                                vec_field.get(),
                                index_build_id,
                                index_version,
                                "opt_fields",
                                "embeddings",
                                milvus::DataType::VECTOR_FLOAT,
                                dim};
        auto field_data_meta = gen_field_meta(collection_id,
                                              partition_id,
                                              segment_id,
                                              vec_field.get(),
                                              DataType::VECTOR_FLOAT,
                                              DataType::NONE,
                                              false);
        auto ctx =
            storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_);

        try {
            indexbuilder::BuildSession session(
                make_build_request(
                    vec_field, DataType::VECTOR_FLOAT, index_type, config, 6),
                ctx);
            session.BuildFromSource();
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
    ctx.indexMeta.dim = kDim;
    std::vector<uint8_t> resident;
    auto read_rows = ReadFieldDataFromManifestInto(
        data.ManifestPathJson(), ctx, total_rows, [&] {
            resident.resize(total_rows * kDim * sizeof(float));
            return resident.data();
        });
    ASSERT_TRUE(read_rows.has_value());
    EXPECT_EQ(*read_rows, total_rows);

    {
        folly::CancellationSource cancel_source;
        std::vector<uint8_t> canceled_buf;
        try {
            (void)ReadFieldDataFromManifestInto(
                data.ManifestPathJson(),
                ctx,
                total_rows,
                [&] {
                    canceled_buf.resize(total_rows * kDim * sizeof(float));
                    cancel_source.requestCancellation();
                    return canceled_buf.data();
                },
                cancel_source.getToken());
            FAIL() << "Expected ReadFieldDataFromManifestInto to throw on "
                      "cancellation";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), FollyCancel);
        }
    }

    std::vector<uint8_t> visited;
    auto outcome = VisitFieldDataFromManifest(
        data.ManifestPathJson(),
        ctx.loon_ffi_properties,
        field_meta,
        DataType::VECTOR_FLOAT,
        kDim,
        DataType::NONE,
        std::nullopt,
        [&](FieldDataPtr field_data) {
            const auto* begin = static_cast<const uint8_t*>(field_data->Data());
            visited.insert(
                visited.end(),
                begin,
                begin + field_data->get_num_rows() * kDim * sizeof(float));
            return VisitControl::Continue;
        });
    EXPECT_EQ(outcome, VisitOutcome::Exhausted);
    EXPECT_EQ(visited, resident);

    // Compare contiguous range reads with the full decoded column, including
    // a boundary crossing, a truncated tail and an offset past the last row.
    auto check_range = [&](size_t offset, size_t count, size_t expected) {
        auto batches = GetFieldDatasFromManifest(data.ManifestPathJson(),
                                                 ctx.loon_ffi_properties,
                                                 field_meta,
                                                 DataType::VECTOR_FLOAT,
                                                 kDim,
                                                 DataType::NONE,
                                                 count,
                                                 offset);
        constexpr size_t stride = kDim * sizeof(float);
        size_t rows = 0;
        for (const auto& batch : batches) {
            const auto n = static_cast<size_t>(batch->get_num_rows());
            ASSERT_LE(rows + n, expected);
            EXPECT_EQ(std::memcmp(batch->Data(),
                                  resident.data() + (offset + rows) * stride,
                                  n * stride),
                      0);
            rows += n;
        }
        EXPECT_EQ(rows, expected);
    };
    check_range(kPerBatch - 1, kPerBatch + 2, kPerBatch + 2);
    check_range(kPerBatch, kPerBatch, kPerBatch);
    check_range(total_rows - 1, 2, 1);
    check_range(total_rows, 1, 0);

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
    auto local_path = file_manager->CacheRawDataToDisk<float>(config);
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
    ASSERT_EQ(resident.size(), payload.size() * sizeof(float));
    EXPECT_EQ(std::memcmp(resident.data(), payload.data(), resident.size()), 0);
}

// The storage-v2 pagination parameters (num_rows / offset) are assembled by
// Milvus-internal index-build code, never by the API caller, so a malformed
// value must surface as UnexpectedError (System) rather than InvalidParameter
// (Input). The message is asserted as well: the sibling data-type checks in
// the same function are also UnexpectedError, so the code alone would not
// prove which check fired.
TEST_F(CacheRawDataToDiskTest, PaginationParamsAreInternalNotInput) {
    auto field_meta = gen_field_meta(collection_id,
                                     partition_id,
                                     segment_id,
                                     /*field_id=*/101,
                                     DataType::VECTOR_FLOAT,
                                     DataType::NONE,
                                     false);
    auto index_meta =
        gen_index_meta(segment_id, 101, index_build_id, index_version);
    storage::FileManagerContext ctx(field_meta, index_meta, cm_, fs_);
    auto file_manager =
        std::make_shared<milvus::storage::MemFileManagerImpl>(ctx);

    auto expect_internal = [&](const milvus::Config& config,
                               const std::string& needle) {
        try {
            file_manager->CacheRawDataToMemory(config);
            FAIL() << "expected SegcoreError for " << needle;
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::UnexpectedError);
            EXPECT_NE(std::string(error.what()).find(needle), std::string::npos)
                << error.what();
        }
    };

    milvus::Config base;
    base[STORAGE_VERSION_KEY] = STORAGE_V3;
    base[DATA_TYPE_KEY] = DataType::VECTOR_FLOAT;
    base[ELEMENT_TYPE_KEY] = DataType::NONE;

    {
        auto config = base;
        config[NUM_ROWS_KEY] = int64_t(-1);
        expect_internal(config, "num_rows must be non-negative");
    }
    {
        auto config = base;
        config[OFFSET_KEY] = int64_t(-1);
        expect_internal(config, "offset must be non-negative");
    }
    {
        auto config = base;
        config[OFFSET_KEY] = int64_t(5);
        config[NUM_ROWS_KEY] = int64_t(0);
        expect_internal(config, "requires a positive num_rows");
    }
}
