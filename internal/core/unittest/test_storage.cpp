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

#include <arrow/array/builder_primitive.h>
#include <arrow/io/type_fwd.h>
#include <arrow/scalar.h>
#include <arrow/util/byte_size.h>
#include <arrow/util/thread_pool.h>
#include <boost/filesystem/path.hpp>
#include <gtest/gtest.h>
#include <parquet/arrow/reader.h>
#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <thread>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <future>
#include <iosfwd>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <folly/ScopeGuard.h>

#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/TypesArrow.h"
#include "common/common_type_c.h"
#include "common/type_c.h"
#include "gtest/gtest.h"
#include "storage/BinlogReader.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/Utils.h"
#include "test_utils/ManifestTestUtil.h"
#include "segcore/packed_writer_c.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/KeyRetriever.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/RecordBatchSize.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "milvus-storage/format/parquet/parquet_format.h"
#include "milvus-storage/thread_pool.h"
#include "storage/loon_ffi/external_spec_c.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "storage/storage_c.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"

using namespace std;
using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::storage;

string bucketName = "a-bucket";

void
FreeErrorStatus(CStatus& status) {
    if (status.error_msg != nullptr && status.error_msg[0] != '\0') {
        free(const_cast<char*>(status.error_msg));
        status.error_msg = nullptr;
    }
}

CStorageConfig
get_azure_storage_config() {
    auto endpoint = "core.windows.net";
    auto accessKey = "devstoreaccount1";
    auto accessValue =
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
        "K1SZFPTOtr/KBHBeksoGMGw==";

    return CStorageConfig{endpoint,
                          bucketName.c_str(),
                          accessKey,
                          accessValue,
                          TestRemotePath.c_str(),
                          "remote",
                          "azure",
                          "",
                          "error",
                          "",
                          false,
                          "",
                          false,
                          false,
                          30000,
                          "",
                          false,
                          100};
}

TEST(StorageRuntimeDeathTest, ConfiguresBothPoolsAndPreservesFailure) {
    // Rust runtime configuration is process-wide and cannot be reset.
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    ASSERT_EXIT(
        {
            const auto invalid = InitStorageRuntime(0, 3);
            if (invalid.error_code != milvus::ConfigInvalid) {
                std::_Exit(1);
            }
            std::free(const_cast<char*>(invalid.error_msg));

            const auto status = InitStorageRuntime(2, 3);
            if (status.error_code != 0 ||
                arrow::GetCpuThreadPoolCapacity() != 2 ||
                arrow::io::GetIOThreadPoolCapacity() != 3) {
                std::_Exit(2);
            }

            const auto repeated = InitStorageRuntime(4, 5);
            const bool preserved =
                repeated.error_code == milvus::UnexpectedError &&
                std::string(repeated.error_msg)
                        .find("already been configured") != std::string::npos;
            std::free(const_cast<char*>(repeated.error_msg));
            if (!preserved || arrow::GetCpuThreadPoolCapacity() != 2 ||
                arrow::io::GetIOThreadPoolCapacity() != 3) {
                std::_Exit(3);
            }
            std::_Exit(0);
        },
        ::testing::ExitedWithCode(0),
        "");
}

class StorageTest : public testing::Test {
 public:
    StorageTest() {
    }
    ~StorageTest() {
    }
    virtual void
    SetUp() {
    }
};

TEST_F(StorageTest, InitLocalChunkManagerSingleton) {
    auto status = InitLocalChunkManagerSingleton("tmp");
    EXPECT_EQ(status.error_code, Success);
}

// A binlog whose first four bytes are not the magic number is not the format this
// reader parses, and no attempt will change the bytes. It must surface as
// DataFormatBroken so the index scheduler stops re-dispatching the task.
// BinlogReader::Read copies the four header bytes verbatim with no byte-order
// conversion, so a parquet object ("P" "A" "R" "1" = 50 41 52 31) reads back on a
// little-endian host as 0x31524150 = 827474256 -- the exact value seen in
// production when a v2 parquet object sits behind v1 meta.
TEST_F(StorageTest, ReadMediumTypeRejectsForeignMagicNumber) {
    auto make_reader = [](int32_t magic) {
        std::shared_ptr<uint8_t[]> buf(new uint8_t[sizeof(int32_t)]);
        std::memcpy(buf.get(), &magic, sizeof(int32_t));
        return std::make_shared<milvus::storage::BinlogReader>(
            buf, static_cast<int64_t>(sizeof(int32_t)));
    };

    try {
        milvus::storage::ReadMediumType(make_reader(0x31524150));
        FAIL() << "expected ReadMediumType to reject a foreign magic number";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::DataFormatBroken);
    }

    // The valid magic number still parses.
    EXPECT_NO_THROW(milvus::storage::ReadMediumType(
        make_reader(milvus::storage::MAGIC_NUM)));
}

// Inspect the persisted schema as well as decoded values: self-consistent
// test batches must not hide a layout that differs from the Loon schema.
TEST_F(StorageTest, StorageV3WriterPreservesNullableVectorAndTextLayout) {
    const auto test_dir =
        "/tmp/storage_v3_schema_" +
        std::to_string(
            std::chrono::system_clock::now().time_since_epoch().count());
    auto cleanup =
        folly::makeGuard([&]() { std::filesystem::remove_all(test_dir); });
    auto schema = std::make_shared<Schema>();
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);
    auto vector_id = schema->AddDebugField(
        "vector", DataType::VECTOR_FLOAT, 2, knowhere::metric::L2, true);
    auto text_id = schema->AddDebugField("text", DataType::TEXT, true);
    auto loon_schema = schema->ConvertToLoonArrowSchema();
    const std::vector<float> vector = {1.0f, 2.0f};
    arrow::Int64Builder pk_builder;
    arrow::BinaryBuilder vector_builder;
    arrow::StringBuilder text_builder;
    ASSERT_TRUE(pk_builder.AppendValues({10, 11}).ok());
    ASSERT_TRUE(vector_builder
                    .Append(reinterpret_cast<const uint8_t*>(vector.data()),
                            vector.size() * sizeof(float))
                    .ok());
    ASSERT_TRUE(vector_builder.AppendNull().ok());
    ASSERT_TRUE(text_builder.Append("inline text").ok());
    ASSERT_TRUE(text_builder.AppendNull().ok());
    auto batch = arrow::RecordBatch::Make(loon_schema,
                                          2,
                                          {pk_builder.Finish().ValueOrDie(),
                                           vector_builder.Finish().ValueOrDie(),
                                           text_builder.Finish().ValueOrDie()});
    // A manually assembled schema can have the right binary type while
    // losing the nullable vector's dimension metadata. Reject that input.
    auto incomplete_fields = loon_schema->fields();
    auto vector_index =
        loon_schema->GetFieldIndex(std::to_string(vector_id.get()));
    incomplete_fields[vector_index] =
        incomplete_fields[vector_index]->WithMetadata(nullptr);
    auto incomplete_batch = arrow::RecordBatch::Make(
        arrow::schema(incomplete_fields), batch->num_rows(), batch->columns());
    EXPECT_THROW(milvus::test::WriteRecordBatchesToV3(
                     schema, test_dir + "/incomplete", {incomplete_batch}),
                 milvus::SegcoreError);
    const auto segment_path = test_dir + "/partition/segment";
    const auto version = milvus::test::WriteRecordBatchesToV3(
        schema, segment_path, {batch->Slice(0, 1), batch->Slice(1, 1)});
    const auto manifest_json =
        nlohmann::json({{"base_path", segment_path}, {"ver", version}}).dump();
    auto properties = LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    auto manifest = GetLoonManifest(manifest_json, properties);
    ASSERT_EQ(manifest->columnGroups().size(), 1);
    const auto& files = manifest->columnGroups().front()->files;
    ASSERT_EQ(files.size(), 1);
    auto file = GetDefaultArrowFileSystem()->OpenInputFile(files.front().path);
    ASSERT_TRUE(file.ok()) << file.status().ToString();
    std::unique_ptr<parquet::arrow::FileReader> reader;
    auto status = parquet::arrow::OpenFile(
        file.ValueOrDie(), arrow::default_memory_pool(), &reader);
    ASSERT_TRUE(status.ok()) << status.ToString();
    std::shared_ptr<arrow::Table> table;
    ASSERT_TRUE(reader->ReadTable(&table).ok());
    const auto vector_name = std::to_string(vector_id.get());
    auto vector_field = table->schema()->GetFieldByName(vector_name);
    ASSERT_NE(vector_field, nullptr);
    EXPECT_EQ(vector_field->type()->id(), arrow::Type::BINARY);
    EXPECT_TRUE(
        table->GetColumnByName(vector_name)
            ->Equals(arrow::ChunkedArray(batch->GetColumnByName(vector_name))));
    EXPECT_EQ(table->schema()
                  ->GetFieldByName(std::to_string(text_id.get()))
                  ->type()
                  ->id(),
              arrow::Type::BINARY);
    auto text_meta = gen_field_meta(
        1, 2, 3, text_id.get(), DataType::TEXT, DataType::NONE, true);
    auto texts =
        GetTextFieldDatasFromManifest(manifest_json, properties, text_meta);
    ASSERT_EQ(texts.size(), 1);
    ASSERT_EQ(texts.front()->get_num_rows(), 2);
    ASSERT_TRUE(texts.front()->is_valid(0));
    EXPECT_FALSE(texts.front()->is_valid(1));
    EXPECT_EQ(*static_cast<const std::string*>(texts.front()->RawValue(0)),
              "inline text");
}

TEST_F(StorageTest, TextFieldDataFromManifestResolvesLobRefs) {
    std::string test_dir =
        "/tmp/text_manifest_reader_" +
        std::to_string(
            std::chrono::system_clock::now().time_since_epoch().count());
    std::filesystem::create_directories(test_dir);
    auto cleanup = [&]() {
        if (std::filesystem::exists(test_dir)) {
            std::filesystem::remove_all(test_dir);
        }
    };

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto text_fid = schema->AddDebugField("text", DataType::TEXT, true);
    schema->set_primary_field_id(pk_fid);

    constexpr int N = 3;
    std::vector<int64_t> pks = {100, 101, 102};
    std::vector<std::string> texts = {
        "inline text for text match",
        "",
        std::string(70 * 1024, 'x') + " searchable-tail-token"};
    bool text_valid[N] = {true, false, true};

    arrow::Int64Builder pk_builder;
    arrow::StringBuilder text_builder;
    ASSERT_TRUE(pk_builder.AppendValues(pks).ok());
    for (int i = 0; i < N; ++i) {
        ASSERT_TRUE((text_valid[i] ? text_builder.Append(texts[i])
                                   : text_builder.AppendNull())
                        .ok());
    }
    auto batch = arrow::RecordBatch::Make(
        schema->ConvertToLoonArrowSchema(),
        N,
        {pk_builder.Finish().ValueOrDie(), text_builder.Finish().ValueOrDie()});
    const std::string segment_path =
        test_dir + "/collection/partition/segment_text_lob";
    auto version =
        milvus::test::WriteRecordBatchesToV3(schema, segment_path, {batch});
    const auto manifest_json =
        nlohmann::json({{"base_path", segment_path}, {"ver", version}}).dump();

    auto properties = LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    ASSERT_NE(properties, nullptr);
    auto manifest = GetLoonManifest(manifest_json, properties);
    const auto lob_files = manifest->getLobFilesForField(text_fid.get());
    ASSERT_EQ(lob_files.size(), 1);
    EXPECT_EQ(lob_files.front().valid_rows, 1);
    auto field_meta = gen_field_meta(
        1, 2, 3, text_fid.get(), DataType::TEXT, DataType::NONE, true);
    auto raw_datas = GetFieldDatasFromManifest(manifest_json,
                                               properties,
                                               field_meta,
                                               DataType::TEXT,
                                               0,
                                               DataType::NONE);
    ASSERT_EQ(raw_datas.size(), 1);
    ASSERT_TRUE(raw_datas[0]->is_valid(0));
    EXPECT_FALSE(raw_datas[0]->is_valid(1));
    ASSERT_TRUE(raw_datas[0]->is_valid(2));
    EXPECT_NE(*static_cast<const std::string*>(raw_datas[0]->RawValue(0)),
              texts[0]);
    EXPECT_NE(*static_cast<const std::string*>(raw_datas[0]->RawValue(2)),
              texts[2]);

    auto text_datas =
        GetTextFieldDatasFromManifest(manifest_json, properties, field_meta);
    ASSERT_EQ(text_datas.size(), 1);
    ASSERT_TRUE(text_datas[0]->is_valid(0));
    EXPECT_FALSE(text_datas[0]->is_valid(1));
    ASSERT_TRUE(text_datas[0]->is_valid(2));
    EXPECT_EQ(*static_cast<const std::string*>(text_datas[0]->RawValue(0)),
              texts[0]);
    EXPECT_EQ(*static_cast<const std::string*>(text_datas[0]->RawValue(2)),
              texts[2]);

    // The streaming variant must deliver the same batches, in order, on the
    // calling thread — GetFieldDatasFromManifest is a thin wrapper over it,
    // but assert the contract directly too (decode runs on a thread pool;
    // ordering and delivery-thread guarantees are what callers rely on).
    std::vector<FieldDataPtr> streamed;
    auto caller_tid = std::this_thread::get_id();
    IterateFieldDataFromManifest(manifest_json,
                                 properties,
                                 field_meta,
                                 DataType::TEXT,
                                 0,
                                 DataType::NONE,
                                 std::nullopt,
                                 [&](FieldDataPtr fd) {
                                     EXPECT_EQ(std::this_thread::get_id(),
                                               caller_tid);
                                     streamed.push_back(std::move(fd));
                                 });
    ASSERT_EQ(streamed.size(), raw_datas.size());
    for (size_t i = 0; i < streamed.size(); ++i) {
        ASSERT_EQ(streamed[i]->get_num_rows(), raw_datas[i]->get_num_rows());
        for (int64_t r = 0; r < streamed[i]->get_num_rows(); ++r) {
            ASSERT_EQ(streamed[i]->is_valid(r), raw_datas[i]->is_valid(r));
        }
    }

    // A throwing consumer must still leave no decode task running: for index
    // build the consumer writes to local disk and can fail mid-stream, and
    // the tasks live on a shared pool, so one outliving this frame would run
    // against a destroyed stack scope. The drain guard covers this exit path
    // (previously only ReadNext failures drained).
    EXPECT_THROW(
        {
            IterateFieldDataFromManifest(
                manifest_json,
                properties,
                field_meta,
                DataType::TEXT,
                0,
                DataType::NONE,
                std::nullopt,
                [](FieldDataPtr) {
                    throw std::runtime_error("consumer failed");
                });
        },
        std::runtime_error);

    cleanup();
}

// milvus-storage splits a parquet row group into record-batch slices according
// to reader.record_batch_max_rows. Those slices share backing buffers, so the
// in-flight byte budget must charge each referenced range rather than the
// entire row-group buffer once per slice.
TEST_F(StorageTest, RecordBatchSizeAccountsForReferencedSlice) {
    constexpr int64_t kSliceRows = 8192;
    constexpr int64_t kTotalRows = kSliceRows * 2;

    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.Reserve(kTotalRows).ok());
    for (int64_t i = 0; i < kTotalRows; ++i) {
        ASSERT_TRUE(builder.Append(i).ok());
    }
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());

    auto batch = arrow::RecordBatch::Make(
        arrow::schema({arrow::field("value", arrow::int64())}),
        kTotalRows,
        {values});
    auto first = batch->Slice(0, kSliceRows);
    auto second = batch->Slice(kSliceRows, kSliceRows);

    // Demonstrate the regression condition: TotalBufferSize charges both
    // slices for the full shared buffers, while the slice-aware estimates
    // partition the backing bytes between the two equal, byte-aligned slices.
    auto backing_bytes = arrow::util::TotalBufferSize(*batch);
    EXPECT_EQ(arrow::util::TotalBufferSize(*first), backing_bytes);
    EXPECT_EQ(arrow::util::TotalBufferSize(*second), backing_bytes);

    auto first_bytes = EstimateRecordBatchBytes(*first);
    auto second_bytes = EstimateRecordBatchBytes(*second);
    EXPECT_LT(first_bytes, backing_bytes);
    EXPECT_EQ(first_bytes, second_bytes);
    EXPECT_EQ(first_bytes + second_bytes, backing_bytes);
}

// Arrow's byte-range visitor has no overload for the view layouts, so
// ReferencedBufferSize fails outright for a batch containing one — and the
// external (vortex schemaless) reader produces exactly those, on the
// pre-normalization batch the in-flight budget is charged from. Falling back
// to the row count there would charge a multi-MB batch as a few thousand
// bytes and disable byte backpressure; the estimate must stay in bytes.
TEST_F(StorageTest, RecordBatchSizeHandlesArrowViewTypes) {
    constexpr int64_t kRows = 4096;
    const std::string value(256, 'x');

    arrow::StringViewBuilder builder;
    ASSERT_TRUE(builder.Reserve(kRows).ok());
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_TRUE(builder.Append(value).ok());
    }
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());

    auto batch = arrow::RecordBatch::Make(
        arrow::schema({arrow::field("value", arrow::utf8_view())}),
        kRows,
        {values});

    // Precondition: this is the layout arrow cannot walk. If a future arrow
    // bump adds the overload, this assertion flips and the fallback below
    // stops being the code under test — fail loudly rather than silently.
    EXPECT_FALSE(arrow::util::ReferencedBufferSize(*batch).ok())
        << "arrow now supports view types; revisit the fallback";

    auto estimated = EstimateRecordBatchBytes(*batch);
    EXPECT_EQ(estimated, arrow::util::TotalBufferSize(*batch));
    // The real payload is ~1MB; the row count would have been 4096.
    EXPECT_GT(estimated, kRows * 10)
        << "view-typed batch must not be charged its row count";
}

// A manifest column group whose only field was dropped from the segment
// schema before recovery is a legal leftover of drop semantics: reloading
// the growing segment must skip that group instead of failing the whole
// load with milvus-storage "No needed columns found in column group".
TEST_F(StorageTest, LoadGrowingSegmentSkipsDroppedFieldColumnGroup) {
    std::string test_dir =
        "/tmp/load_skip_dropped_group_" +
        std::to_string(
            std::chrono::system_clock::now().time_since_epoch().count());
    std::filesystem::create_directories(test_dir);
    auto cleanup = [&]() {
        if (std::filesystem::exists(test_dir)) {
            std::filesystem::remove_all(test_dir);
        }
    };

    // Reduced schema: what remains after field 101 is dropped.
    milvus::proto::schema::CollectionSchema reduced_proto;
    reduced_proto.set_name("load_skip_dropped_group");
    auto* row_id_field = reduced_proto.add_fields();
    row_id_field->set_fieldid(0);
    row_id_field->set_name("RowID");
    row_id_field->set_data_type(milvus::proto::schema::DataType::Int64);
    auto* ts_field = reduced_proto.add_fields();
    ts_field->set_fieldid(1);
    ts_field->set_name("Timestamp");
    ts_field->set_data_type(milvus::proto::schema::DataType::Int64);
    auto* pk_field = reduced_proto.add_fields();
    pk_field->set_fieldid(100);
    pk_field->set_name("pk");
    pk_field->set_data_type(milvus::proto::schema::DataType::Int64);
    pk_field->set_is_primary_key(true);

    // Full schema at flush time still carries field 101.
    auto full_proto = reduced_proto;
    auto* extra_field = full_proto.add_fields();
    extra_field->set_fieldid(101);
    extra_field->set_name("extra");
    extra_field->set_data_type(milvus::proto::schema::DataType::Int64);

    auto full_schema = Schema::ParseFrom(full_proto);
    constexpr int N = 3;
    std::vector<int64_t> row_ids = {0, 1, 2};
    std::vector<Timestamp> timestamps = {10, 11, 12};
    std::vector<int64_t> pks = {100, 101, 102};
    std::vector<int64_t> extras = {200, 201, 202};

    arrow::Int64Builder row_builder, timestamp_builder, pk_builder,
        extra_builder;
    ASSERT_TRUE(row_builder.AppendValues(row_ids).ok());
    for (auto timestamp : timestamps) {
        ASSERT_TRUE(timestamp_builder.Append(timestamp).ok());
    }
    ASSERT_TRUE(pk_builder.AppendValues(pks).ok());
    ASSERT_TRUE(extra_builder.AppendValues(extras).ok());
    auto batch =
        arrow::RecordBatch::Make(full_schema->ConvertToLoonArrowSchema(),
                                 N,
                                 {row_builder.Finish().ValueOrDie(),
                                  timestamp_builder.Finish().ValueOrDie(),
                                  pk_builder.Finish().ValueOrDie(),
                                  extra_builder.Finish().ValueOrDie()});
    const std::string segment_path =
        test_dir + "/collection/partition/segment_lg";
    // Keep the dropped field in its own column group to exercise load skipping.
    auto version = milvus::test::WriteRecordBatchesToV3(
        full_schema, segment_path, {batch}, "0|1|100,101");
    const auto manifest_json =
        nlohmann::json({{"base_path", segment_path}, {"ver", version}}).dump();

    // Guard against a vacuous pass: the split pattern must have produced a
    // column group holding field 101 exclusively, or the load below would
    // succeed via projection without exercising the skip branch.
    auto properties = LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    ASSERT_NE(properties, nullptr);
    auto manifest = GetLoonManifest(manifest_json, properties);
    ASSERT_EQ(manifest->columnGroups().size(), 2u);
    bool has_exclusive_101_group = false;
    for (const auto& cg : manifest->columnGroups()) {
        if (cg->columns.size() == 1 && cg->columns[0] == "101") {
            has_exclusive_101_group = true;
        }
    }
    ASSERT_TRUE(has_exclusive_101_group)
        << "expected a column group holding field 101 exclusively";

    // Reload the manifest under the reduced schema (field 101 dropped).
    auto reduced_schema = Schema::ParseFrom(reduced_proto);
    auto reloaded = CreateGrowingSegment(reduced_schema, empty_index_meta);
    ASSERT_NE(reloaded, nullptr);

    milvus::proto::segcore::SegmentLoadInfo load_info;
    load_info.set_segmentid(1);
    load_info.set_num_of_rows(N);
    load_info.set_manifest_path(manifest_json);
    reloaded->SetLoadInfo(load_info);

    milvus::tracer::TraceContext trace_ctx;
    ASSERT_NO_THROW(reloaded->Load(trace_ctx, nullptr));
    EXPECT_EQ(reloaded->get_row_count(), N);
    EXPECT_TRUE(reloaded->HasFieldData(FieldId(100)));
    EXPECT_FALSE(reloaded->HasFieldData(FieldId(101)));

    cleanup();
}

TEST_F(StorageTest, GetLocalUsedSize) {
    int64_t size = 0;
    auto lcm = LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    EXPECT_EQ(lcm->GetRootPath(), TestLocalPath);
    string test_dir =
        lcm->GetRootPath() + "tmp" +
        // add random number to avoid dir conflict
        std::to_string(
            std::chrono::system_clock::now().time_since_epoch().count());
    string test_file = test_dir + "/test.txt";

    auto status = GetLocalUsedSize(test_dir.c_str(), &size);
    EXPECT_EQ(status.error_code, Success);
    EXPECT_EQ(size, 0);
    lcm->CreateDir(test_dir);
    lcm->CreateFile(test_file);
    uint8_t data[5] = {0x17, 0x32, 0x45, 0x34, 0x23};
    lcm->Write(test_file, data, sizeof(data));
    status = GetLocalUsedSize(test_dir.c_str(), &size);
    EXPECT_EQ(status.error_code, Success);
    EXPECT_EQ(size, 5);
    lcm->RemoveDir(test_dir);
}

TEST_F(StorageTest, InitRemoteChunkManagerSingleton) {
    CStorageConfig storageConfig = get_azure_storage_config();
    auto status = InitRemoteChunkManagerSingleton(storageConfig);
    EXPECT_STREQ(status.error_msg, "");
    EXPECT_EQ(status.error_code, Success);
    auto rcm =
        RemoteChunkManagerSingleton::GetInstance().GetRemoteChunkManager();
    EXPECT_EQ(rcm->GetRootPath(), TestRemotePath);
}

TEST_F(StorageTest, CleanRemoteChunkManagerSingleton) {
    CleanRemoteChunkManagerSingleton();
}

TEST_F(StorageTest, InitExternalIopsConfig) {
    auto& singleton = LoonFFIPropertiesSingleton::GetInstance();
    const auto old_config = singleton.GetExternalIopsConfig();

    auto status = InitExternalIopsConfig(0, old_config.max_rate);
    EXPECT_EQ(status.error_code, ConfigInvalid);
    FreeErrorStatus(status);

    status = InitExternalIopsConfig(3000, 0);
    EXPECT_EQ(status.error_code, Success) << status.error_msg;
    const auto config = singleton.GetExternalIopsConfig();
    EXPECT_EQ(config.initial_rate, 3000);
    EXPECT_EQ(config.max_rate, 0);

    status =
        InitExternalIopsConfig(old_config.initial_rate, old_config.max_rate);
    EXPECT_EQ(status.error_code, Success) << status.error_msg;
}

TEST(StorageConfig, PackedWriterPreservesChecksum) {
    CStorageConfig config{};
    config.storage_type = "remote";
    config.address = "http://127.0.0.1:9000";
    config.access_key_id = "minioadmin";
    config.access_key_value = "minioadmin";
    config.region = "us-east-1";
    const auto bucket_name =
        "writer-checksum-" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count());
    config.bucket_name = bucket_name.c_str();
    for (const bool enabled : {false, true}) {
        config.use_crc32c_checksum = enabled;
        const auto c_config = config;
        const auto properties =
            MakeInternalPropertiesFromStorageConfig(c_config);
        milvus_storage::ArrowFileSystemConfig expected;
        ASSERT_TRUE(
            milvus_storage::ArrowFileSystemConfig::create_file_system_config(
                properties, expected)
                .ok());

        // Filesystem creation precedes schema import. An invalid schema stops
        // the writer before any object-store IO, while its cached config remains observable.
        ArrowSchema schema{};
        char path[] = "unused.parquet";
        char* paths[] = {path};
        CPackedWriter writer = nullptr;
        auto status = NewPackedWriterWithStorageConfig(&schema,
                                                       1024,
                                                       paths,
                                                       1,
                                                       5 * 1024 * 1024,
                                                       nullptr,
                                                       c_config,
                                                       &writer,
                                                       nullptr);
        EXPECT_NE(status.error_code, Success);
        FreeErrorStatus(status);
        EXPECT_EQ(writer, nullptr);

        const auto suffix = "#" + expected.GetCacheKey();
        const auto entries =
            milvus_storage::FilesystemCache::getInstance().list();
        EXPECT_TRUE(std::any_of(
            entries.begin(),
            entries.end(),
            [&](const auto& entry) { return entry.first.ends_with(suffix); }))
            << "writer did not use the requested checksum setting: " << enabled;
    }
}

TEST(StorageTalonConfig, StageMaskTestsRequestedBits) {
    EXPECT_TRUE(TalonStageEnabled(0, kTalonStageLoadOpen));
    // The mask produced by the Go "manifest" config must select this stage.
    EXPECT_TRUE(TalonStageEnabled(2, kTalonStageManifest));
    EXPECT_FALSE(TalonStageEnabled(1, kTalonStageManifest));
    EXPECT_TRUE(TalonStageEnabled(kTalonStagesAll, kTalonStageLoadOpen));
    EXPECT_TRUE(TalonStageEnabled(kTalonStageLoadOpen, kTalonStageLoadOpen));
    EXPECT_FALSE(TalonStageEnabled(1U << 1, kTalonStageLoadOpen));
    EXPECT_TRUE(TalonStageEnabled(kTalonStageLoadOpen | (1U << 1),
                                  kTalonStageLoadOpen));
    EXPECT_FALSE(TalonStageEnabled(0, 0));
    EXPECT_FALSE(TalonStageEnabled(kTalonStagesAll, 0));
}

TEST(StorageTalonConfig, OrdinaryFilesystemUsesConfiguredStages) {
    CStorageConfig config{};
    config.storage_type = "remote";
    config.address = "http://127.0.0.1:9000";
    config.bucket_name = "a-bucket";
    config.access_key_id = "minioadmin";
    config.access_key_value = "minioadmin";
    config.region = "us-east-1";
    // A non-AWS provider disables AWS instance metadata during client construction.
    config.cloud_provider = "aliyun";
    config.talon_coordinator = "127.0.0.1:7000";
    for (const uint32_t stages :
         {uint32_t{0}, uint32_t{1}, uint32_t{2}, uint32_t{3}, UINT32_MAX}) {
        for (const uint32_t mode : {0, 1, 2}) {
            config.talon_mode = mode;
            config.talon_enabled_stages = stages;
            const auto fs = InitArrowFileSystem(MakeStorageProperties(config));
            ASSERT_NE(fs, nullptr);
            const auto observable =
                std::dynamic_pointer_cast<milvus_storage::Observable>(fs);
            ASSERT_NE(observable, nullptr);
            const auto sources = observable->GetMetricsSources();
            ASSERT_TRUE(sources.ok()) << sources.status().ToString();
            EXPECT_EQ(
                sources->count(milvus_storage::kTalonMetricsSource),
                mode != 0 && (stages == 0 || stages == UINT32_MAX) ? 1 : 0);
        }
    }
}

namespace milvus::storage {

TEST(StorageTalonConfig, PropertiesFollowStorageConfig) {
    struct StageCase {
        uint32_t mask;
        bool ordinary;
        bool load_open;
        bool manifest;
    };
    const StageCase cases[] = {{0, true, true, true},
                               {1, false, true, false},
                               {2, false, false, true},
                               {3, false, true, true},
                               {4, false, false, false},
                               {UINT32_MAX, true, true, true}};
    struct RequestCase {
        uint32_t stage;
        bool load_open;
        bool manifest;
    };
    const RequestCase requests[] = {
        {0, false, false}, {1, true, false}, {2, false, true}, {3, true, true}};
    for (const auto& request : requests) {
        for (const auto* storage_type : {"local", "remote"}) {
            for (const auto& stage : cases) {
                for (const uint32_t mode : {0, 1, 2}) {
                    for (const bool external : {false, true}) {
                        CStorageConfig input{};
                        input.storage_type = storage_type;
                        input.talon_mode = mode;
                        input.talon_enabled_stages = stage.mask;
                        input.talon_coordinator = "127.0.0.1:7000";
                        input.talon_enable_for_external_table = external;
                        LoonFFIPropertiesSingleton singleton;
                        singleton.Init(input);
                        const auto base = singleton.GetProperties();
                        const auto original = *base;
                        EXPECT_FALSE(std::get<bool>(
                            base->at(PROPERTY_FS_TALON_OPEN_ONLY)));
                        auto properties = singleton.GetProperties(
                            {.talon_stage = request.stage});
                        if (*properties == original) {
                            EXPECT_EQ(properties.get(), base.get());
                        } else {
                            EXPECT_NE(properties.get(), base.get());
                        }
                        EXPECT_EQ(
                            properties.get(),
                            singleton
                                .GetProperties({.talon_stage = request.stage})
                                .get());
                        const bool is_local =
                            std::string_view(storage_type) == "local";
                        const bool selected =
                            (request.load_open && stage.load_open) ||
                            (request.manifest && stage.manifest);
                        const uint32_t reader_mode =
                            stage.ordinary || selected ? mode : 0;
                        const bool open_only = request.load_open &&
                                               stage.load_open &&
                                               !stage.ordinary && mode != 0;
                        const auto policy = milvus_storage::api::GetValue<bool>(
                            properties, PROPERTY_FS_TALON_OPEN_ONLY);
                        ASSERT_TRUE(policy.ok()) << policy.status().ToString();
                        EXPECT_EQ(*policy, open_only);
                        const auto internal =
                            milvus_storage::FilesystemCache::getInstance()
                                .resolve_config(properties, "");
                        ASSERT_TRUE(internal.ok())
                            << internal.status().ToString();
                        EXPECT_EQ(static_cast<uint32_t>(internal->talon_mode),
                                  is_local ? 0 : reader_mode);
                        EXPECT_EQ(internal->talon_open_only, open_only);
                        const auto cached_properties = *properties;
                        auto external_properties =
                            std::make_shared<milvus_storage::api::Properties>(
                                *properties);
                        ::InjectExternalSpecProperties(
                            *external_properties,
                            42,
                            "s3://s3.amazonaws.com/bucket/data/",
                            "");
                        const auto resolved =
                            milvus_storage::FilesystemCache::getInstance()
                                .resolve_config(
                                    external_properties,
                                    "s3://s3.amazonaws.com/bucket/data/");
                        ASSERT_TRUE(resolved.ok())
                            << resolved.status().ToString();
                        EXPECT_EQ(static_cast<uint32_t>(resolved->talon_mode),
                                  external ? reader_mode : 0);
                        EXPECT_EQ(resolved->talon_open_only, open_only);
                        // External Tables read object storage only.
                        EXPECT_THROW(
                            ::InjectExternalSpecProperties(
                                *external_properties,
                                42,
                                "s3://s3.amazonaws.com/bucket/data/",
                                R"({"extfs":{"storage_type":"local"}})"),
                            milvus::SegcoreError);
                        ::InjectExternalSpecProperties(
                            *external_properties,
                            42,
                            "s3://s3.amazonaws.com/bucket/data/",
                            "");
                        EXPECT_EQ(std::get<std::string>(external_properties->at(
                                      "extfs.42.talon.mode")),
                                  std::to_string(external ? reader_mode : 0));
                        EXPECT_EQ(std::get<std::string>(external_properties->at(
                                      "extfs.42.talon.open_only")),
                                  open_only ? "true" : "false");
                        EXPECT_EQ(*properties, cached_properties);
                        // External aliases never change cached or ordinary properties.
                        EXPECT_EQ(*base, original);
                        EXPECT_EQ(singleton.GetProperties().get(), base.get());
                    }
                }
            }
        }
    }

    // Concurrent first lookups must publish a single immutable snapshot.
    {
        CStorageConfig input{};
        input.storage_type = "remote";
        input.talon_mode = 1;
        input.talon_enabled_stages = kTalonStageLoadOpen | kTalonStageManifest;
        LoonFFIPropertiesSingleton singleton;
        singleton.Init(input);
        singleton.SetArrowReaderConfig(32 * 1024, 4 * 1024 * 1024);
        const PropertiesOptions first_options{.talon_stage =
                                                  kTalonStageLoadOpen};
        std::vector<std::shared_ptr<const milvus_storage::api::Properties>>
            results(8);
        std::atomic<bool> start{false};
        std::vector<std::thread> threads;
        for (size_t i = 0; i < results.size(); ++i) {
            threads.emplace_back([&, i] {
                while (!start.load()) {
                    std::this_thread::yield();
                }
                results[i] = singleton.GetProperties(
                    {.talon_stage = kTalonStageLoadOpen |
                                    (static_cast<uint32_t>(i) << 2)});
            });
        }
        start.store(true);
        for (auto& thread : threads) {
            thread.join();
        }
        const auto first = results.front();
        for (const auto& result : results) {
            EXPECT_EQ(result.get(), first.get());
        }

        const PropertiesOptions manifest_options{.talon_stage =
                                                     kTalonStageManifest};
        const auto manifest = singleton.GetProperties(manifest_options);
        EXPECT_NE(manifest.get(), first.get());
        EXPECT_FALSE(std::get<bool>(manifest->at(PROPERTY_FS_TALON_OPEN_ONLY)));
        EXPECT_TRUE(std::get<bool>(first->at(PROPERTY_FS_TALON_OPEN_ONLY)));

        // Equivalent masks must share one entry and must not evict the distinct
        // manifest policy, even when there are more masks than LRU slots.
        for (uint32_t i = 1; i <= 256; ++i) {
            EXPECT_EQ(
                singleton.GetProperties({.talon_stage = 1 | (i << 2)}).get(),
                first.get());
        }
        EXPECT_EQ(
            singleton.GetProperties({.talon_stage = kTalonStagesAll}).get(),
            first.get());
        EXPECT_EQ(singleton.GetProperties(manifest_options).get(),
                  manifest.get());

        // Updating the base invalidates derived entries without changing the
        // snapshots already held by readers.
        const auto base = singleton.GetProperties();
        singleton.SetArrowReaderConfig(64 * 1024, 8 * 1024 * 1024);
        const auto updated = singleton.GetProperties(first_options);
        EXPECT_NE(updated.get(), first.get());
        EXPECT_EQ(singleton.GetProperties(first_options).get(), updated.get());
        EXPECT_NE(singleton.GetProperties(), base);
        EXPECT_NE(singleton.GetProperties(manifest_options).get(),
                  manifest.get());
        EXPECT_EQ(std::get<uint32_t>(manifest->at(PROPERTY_FS_TALON_MODE)), 1);
        EXPECT_EQ(milvus_storage::api::GetValueNoError<int64_t>(
                      first, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT),
                  32 * 1024);
        EXPECT_EQ(
            milvus_storage::api::GetValueNoError<int64_t>(
                updated, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT),
            64 * 1024);
    }

    // With only manifest enabled, all and manifest resolve to the same policy.
    {
        CStorageConfig input{};
        input.storage_type = "remote";
        input.talon_mode = 1;
        input.talon_enabled_stages = kTalonStageManifest;
        LoonFFIPropertiesSingleton singleton;
        singleton.Init(input);
        const auto manifest =
            singleton.GetProperties({.talon_stage = kTalonStageManifest});
        EXPECT_NE(manifest.get(), singleton.GetProperties().get());
        EXPECT_EQ(
            singleton.GetProperties({.talon_stage = kTalonStagesAll}).get(),
            manifest.get());
        EXPECT_EQ(
            singleton.GetProperties({.talon_stage = kTalonStageLoadOpen}).get(),
            singleton.GetProperties().get());
    }

    CStorageConfig first{};
    first.storage_type = "remote";
    first.talon_mode = 2;
    first.talon_small_read_threshold = 65536;
    first.talon_coordinator = "127.0.0.1:7000";
    first.talon_namespace = "cluster-dedicated-standard-all";
    first.talon_block_size = 8388608;
    first.talon_max_idle_per_addr = 32;
    first.talon_enable_for_external_table = true;
    const auto first_properties =
        MakeInternalPropertiesFromStorageConfig(first);
    auto second = first;
    second.talon_mode = 1;
    second.talon_coordinator = "127.0.0.1:7001";
    second.talon_namespace = "";
    const auto second_properties =
        MakeInternalPropertiesFromStorageConfig(second);
    for (const auto& [properties, expected] :
         {std::pair{first_properties, first},
          std::pair{second_properties, second}}) {
        milvus_storage::ArrowFileSystemConfig config;
        const auto status =
            milvus_storage::ArrowFileSystemConfig::create_file_system_config(
                properties, config);
        ASSERT_TRUE(status.ok()) << status.ToString();
        EXPECT_EQ(static_cast<uint32_t>(config.talon_mode),
                  expected.talon_mode);
        EXPECT_EQ(config.talon_coordinator, expected.talon_coordinator);
        EXPECT_EQ(config.talon_namespace, expected.talon_namespace);
        EXPECT_EQ(config.talon_small_read_threshold, 65536);
        EXPECT_EQ(config.talon_block_size, 8388608);
        EXPECT_EQ(config.talon_max_idle_per_addr, 32);
    }

    // Local primary storage must still carry the remote External Table policy.
    for (const auto* storage_type : {"local", "remote"}) {
        for (const uint32_t mode : {0, 1, 2}) {
            for (const bool external : {false, true}) {
                auto input = first;
                input.storage_type = storage_type;
                input.talon_mode = mode;
                input.talon_enable_for_external_table = external;
                auto properties =
                    MakeInternalPropertiesFromStorageConfig(input);
                milvus_storage::ArrowFileSystemConfig internal_config;
                ASSERT_TRUE(
                    milvus_storage::ArrowFileSystemConfig::
                        create_file_system_config(properties, internal_config)
                            .ok());
                EXPECT_EQ(
                    static_cast<uint32_t>(internal_config.talon_mode),
                    std::string_view(input.storage_type) == "local" ? 0 : mode);
                ::InjectExternalSpecProperties(
                    *properties, 42, "s3://s3.amazonaws.com/bucket/data/", "");
                EXPECT_EQ(std::get<std::string>(
                              properties->at("extfs.42.talon.mode")),
                          std::to_string(external ? mode : 0));
                const auto resolved =
                    milvus_storage::FilesystemCache::getInstance()
                        .resolve_config(properties,
                                        "s3://s3.amazonaws.com/bucket/data/");
                ASSERT_TRUE(resolved.ok()) << resolved.status().ToString();
                EXPECT_EQ(static_cast<uint32_t>(resolved->talon_mode),
                          external ? mode : 0);
                EXPECT_EQ(resolved->talon_small_read_threshold, 65536);
                EXPECT_EQ(resolved->talon_coordinator, "127.0.0.1:7000");
                EXPECT_EQ(resolved->talon_namespace, first.talon_namespace);
                EXPECT_EQ(resolved->talon_block_size, 8388608);
                EXPECT_EQ(resolved->talon_max_idle_per_addr, 32);
                EXPECT_THROW(::InjectExternalSpecProperties(
                                 *properties,
                                 42,
                                 "s3://s3.amazonaws.com/bucket/data/",
                                 R"({"extfs":{"storage_type":"local"}})"),
                             milvus::SegcoreError);
                ::InjectExternalSpecProperties(
                    *properties, 42, "s3://s3.amazonaws.com/bucket/data/", "");
                EXPECT_EQ(std::get<std::string>(
                              properties->at("extfs.42.talon.mode")),
                          std::to_string(external ? mode : 0));
            }
        }
    }

    // An older producer has no Talon fields; retain the storage defaults.
    CStorageConfig old_config{};
    old_config.storage_type = "remote";
    const auto old_properties =
        MakeInternalPropertiesFromStorageConfig(old_config);
    milvus_storage::ArrowFileSystemConfig defaults;
    ASSERT_TRUE(
        milvus_storage::ArrowFileSystemConfig::create_file_system_config(
            old_properties, defaults)
            .ok());
    EXPECT_EQ(defaults.talon_mode, milvus_storage::TalonMode::Disabled);
    EXPECT_TRUE(defaults.talon_namespace.empty());
    EXPECT_EQ(defaults.talon_small_read_threshold, 524288);

    // The configured 512 KiB default is forwarded like any other value.
    // Zero remains unset; it does not introduce a Milvus default at this boundary.
    for (const uint32_t threshold : {0, 524288, 1048576}) {
        auto config = first;
        config.talon_small_read_threshold = threshold;
        const auto expected_threshold =
            threshold == 0 ? uint32_t{524288} : threshold;
        auto properties = MakeInternalPropertiesFromStorageConfig(config);
        auto internal =
            milvus_storage::FilesystemCache::getInstance().resolve_config(
                properties, "");
        ASSERT_TRUE(internal.ok()) << internal.status().ToString();
        EXPECT_EQ(internal->talon_small_read_threshold, expected_threshold);
        ::InjectExternalSpecProperties(
            *properties, 42, "s3://s3.amazonaws.com/bucket/data/", "");
        const auto external =
            milvus_storage::FilesystemCache::getInstance().resolve_config(
                properties, "s3://s3.amazonaws.com/bucket/data/");
        ASSERT_TRUE(external.ok()) << external.status().ToString();
        EXPECT_EQ(external->talon_small_read_threshold, expected_threshold);
    }

    const char* keys[] = {
        "milvus.talon.external_mode", "fs.talon.mode", "fs.talon.coordinator"};
    const char* values[] = {"2", "0", "127.0.0.1:7000"};
    LoonProperties ffi_properties{};
    auto result = loon_properties_create(keys, values, 3, &ffi_properties);
    ASSERT_EQ(result.err_code, loon_errcode_success);
    loon_ffi_free_result(&result);
    result = loon_properties_inject_external_spec(
        &ffi_properties,
        42,
        "s3://s3.amazonaws.com/bucket/data/",
        "",
        2000,
        5000);
    EXPECT_EQ(result.err_code, loon_errcode_success) << result.message;
    loon_ffi_free_result(&result);
    EXPECT_STREQ(loon_properties_get(&ffi_properties, "extfs.42.talon.mode"),
                 "2");
    loon_properties_free(&ffi_properties);
}

}  // namespace milvus::storage

TEST_F(StorageTest, InitArrowReaderConfig) {
    auto default_cache_options =
        parquet::default_arrow_reader_properties().cache_options();

    auto status = InitArrowReaderConfig(CArrowReaderConfig{-1, 0});
    EXPECT_EQ(status.error_code, ConfigInvalid);
    FreeErrorStatus(status);
    status = InitArrowReaderConfig(CArrowReaderConfig{0, -1});
    EXPECT_EQ(status.error_code, ConfigInvalid);
    FreeErrorStatus(status);
    status = InitArrowReaderConfig(CArrowReaderConfig{64 * 1024, 32 * 1024});
    EXPECT_NE(status.error_code, Success);
    FreeErrorStatus(status);

    status =
        InitArrowReaderConfig(CArrowReaderConfig{32 * 1024, 4 * 1024 * 1024});
    ASSERT_EQ(status.error_code, Success) << status.error_msg;

    auto cache_options = GetArrowReaderProperties().cache_options();
    EXPECT_EQ(cache_options.hole_size_limit, 32 * 1024);
    EXPECT_EQ(cache_options.range_size_limit, 4 * 1024 * 1024);

    auto properties = LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    ASSERT_NE(properties, nullptr);

    auto hole_size_limit = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT);
    ASSERT_TRUE(hole_size_limit.ok()) << hole_size_limit.status().ToString();
    EXPECT_EQ(hole_size_limit.ValueOrDie(), 32 * 1024);

    auto range_size_limit = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT);
    ASSERT_TRUE(range_size_limit.ok()) << range_size_limit.status().ToString();
    EXPECT_EQ(range_size_limit.ValueOrDie(), 4 * 1024 * 1024);

    status = InitArrowReaderConfig(CArrowReaderConfig{0, 0});
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    auto updated_properties =
        LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    EXPECT_NE(properties, updated_properties);
    EXPECT_EQ(updated_properties,
              LoonFFIPropertiesSingleton::GetInstance().GetProperties());
    auto old_hole = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT);
    ASSERT_TRUE(old_hole.ok()) << old_hole.status();
    EXPECT_EQ(old_hole.ValueOrDie(), hole_size_limit.ValueOrDie());
    auto old_range = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT);
    ASSERT_TRUE(old_range.ok()) << old_range.status();
    EXPECT_EQ(old_range.ValueOrDie(), range_size_limit.ValueOrDie());

    cache_options = GetArrowReaderProperties().cache_options();
    EXPECT_EQ(cache_options.hole_size_limit,
              default_cache_options.hole_size_limit);
    EXPECT_EQ(cache_options.range_size_limit,
              default_cache_options.range_size_limit);
}

// Freshly-built loon properties (index build / FFI reader paths construct
// them per task via MakeInternalPropertiesFromStorageConfig, bypassing
// LoonFFIPropertiesSingleton's cached map) must still carry the configured
// arrow reader prebuffer limits — otherwise external-table index builds
// silently fall back to arrow defaults regardless of
// common.arrow.reader.* configuration.
TEST_F(StorageTest, ArrowReaderConfigAppliesToFreshLoonProperties) {
    auto status =
        InitArrowReaderConfig(CArrowReaderConfig{32 * 1024, 4 * 1024 * 1024});
    ASSERT_EQ(status.error_code, Success) << status.error_msg;

    auto properties =
        MakeInternalPropertiesFromStorageConfig(get_azure_storage_config());
    ASSERT_NE(properties, nullptr);

    auto hole_size_limit = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT);
    ASSERT_TRUE(hole_size_limit.ok()) << hole_size_limit.status().ToString();
    EXPECT_EQ(hole_size_limit.ValueOrDie(), 32 * 1024);

    auto range_size_limit = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT);
    ASSERT_TRUE(range_size_limit.ok()) << range_size_limit.status().ToString();
    EXPECT_EQ(range_size_limit.ValueOrDie(), 4 * 1024 * 1024);

    // Reset to unset: fresh properties must carry 0 (= keep arrow default
    // downstream), not stale values from the previous configuration.
    status = InitArrowReaderConfig(CArrowReaderConfig{0, 0});
    ASSERT_EQ(status.error_code, Success) << status.error_msg;

    properties =
        MakeInternalPropertiesFromStorageConfig(get_azure_storage_config());
    ASSERT_NE(properties, nullptr);

    hole_size_limit = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT);
    ASSERT_TRUE(hole_size_limit.ok()) << hole_size_limit.status().ToString();
    EXPECT_EQ(hole_size_limit.ValueOrDie(), 0);

    range_size_limit = milvus_storage::api::GetValue<int64_t>(
        properties, PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT);
    ASSERT_TRUE(range_size_limit.ok()) << range_size_limit.status().ToString();
    EXPECT_EQ(range_size_limit.ValueOrDie(), 0);
}

TEST_F(StorageTest, InitParquetReaderBackend) {
    auto& singleton = LoonFFIPropertiesSingleton::GetInstance();
    const auto previous = singleton.GetParquetReaderBackends();
    auto restore =
        folly::makeGuard([&] { singleton.SetParquetReaderBackends(previous); });

    using milvus_storage::parquet::Backend;
    using milvus_storage::parquet::GetReaderBackend;
    const auto expected = [](std::string_view backend) {
        return backend == "rust" ? Backend::Rust : Backend::Cpp;
    };

    // Valid (internal, external) combinations propagate to shared, fresh, and
    // externally injected properties.
    for (const auto& [reader, external_reader] :
         std::initializer_list<std::pair<const char*, const char*>>{
             {"cpp", "cpp"}, {"cpp", "rust"}, {"rust", "rust"}}) {
        auto status = InitParquetReaderBackend(reader, external_reader);
        ASSERT_EQ(status.error_code, Success) << status.error_msg;
        EXPECT_STREQ(GetParquetReaderBackend(false), reader);
        EXPECT_STREQ(GetParquetReaderBackend(true), external_reader);

        auto shared = singleton.GetProperties();
        ASSERT_NE(shared, nullptr);
        auto external_props =
            std::make_shared<milvus_storage::api::Properties>(*shared);
        ::InjectExternalSpecProperties(
            *external_props, 42, "s3://s3.amazonaws.com/bucket/data/", "");
        EXPECT_EQ(GetReaderBackend(shared).ValueOrDie(), expected(reader));
        EXPECT_EQ(GetReaderBackend(external_props).ValueOrDie(),
                  expected(external_reader));

        auto fresh =
            MakeInternalPropertiesFromStorageConfig(get_azure_storage_config());
        EXPECT_EQ(GetReaderBackend(fresh).ValueOrDie(), expected(reader));
        ::InjectExternalSpecProperties(*fresh,
                                       42,
                                       "s3://s3.amazonaws.com/bucket/data/",
                                       R"({"format":"parquet"})");
        EXPECT_EQ(GetReaderBackend(fresh).ValueOrDie(),
                  expected(external_reader));
    }

    // Already-bound snapshots retain their backend after policy changes.
    {
        auto status = InitParquetReaderBackend("cpp", "rust");
        ASSERT_EQ(status.error_code, Success) << status.error_msg;
        auto internal_snap = singleton.GetProperties();
        ASSERT_NE(internal_snap, nullptr);
        auto external_snap =
            std::make_shared<milvus_storage::api::Properties>(*internal_snap);
        ::InjectExternalSpecProperties(
            *external_snap, 42, "s3://s3.amazonaws.com/bucket/data/", "");

        status = InitParquetReaderBackend("rust", "cpp");
        ASSERT_EQ(status.error_code, Success) << status.error_msg;
        EXPECT_EQ(GetReaderBackend(internal_snap).ValueOrDie(), Backend::Cpp);
        EXPECT_EQ(GetReaderBackend(external_snap).ValueOrDie(), Backend::Rust);
    }

    // Invalid configurations are rejected without mutating the current policy.
    {
        auto status = InitParquetReaderBackend("cpp", "rust");
        ASSERT_EQ(status.error_code, Success) << status.error_msg;
        for (const auto& [bad_reader, bad_external] :
             std::initializer_list<std::pair<const char*, const char*>>{
                 {nullptr, "cpp"},
                 {"cpp", nullptr},
                 {"auto", "rust"},
                 {"rust", "auto"},
                 {"", "cpp"},
                 {"invalid", "rust"}}) {
            status = InitParquetReaderBackend(bad_reader, bad_external);
            EXPECT_EQ(status.error_code, ConfigInvalid);
            FreeErrorStatus(status);
            EXPECT_STREQ(GetParquetReaderBackend(false), "cpp");
            EXPECT_STREQ(GetParquetReaderBackend(true), "rust");
        }
    }

    // MakeInternalProperties preserves explicit overrides and fills missing
    // reader backend from the singleton.
    {
        auto status = InitParquetReaderBackend("rust", "cpp");
        ASSERT_EQ(status.error_code, Success) << status.error_msg;

        auto explicit_props =
            std::make_shared<milvus_storage::api::Properties>();
        (*explicit_props)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*explicit_props)[PROPERTY_READER_PARQUET_BACKEND] = std::string("cpp");
        auto preserved = MakeInternalProperties(explicit_props);
        EXPECT_EQ(GetReaderBackend(preserved).ValueOrDie(), Backend::Cpp);

        auto default_props =
            std::make_shared<milvus_storage::api::Properties>();
        (*default_props)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        auto filled = MakeInternalProperties(default_props);
        EXPECT_TRUE(filled->contains(PROPERTY_READER_PARQUET_BACKEND));
        EXPECT_EQ(GetReaderBackend(filled).ValueOrDie(), Backend::Rust);
    }
}

TEST_F(StorageTest, InitLoonReaderThreadPool) {
    auto status = InitLoonReaderThreadPool(-1);
    EXPECT_EQ(status.error_code, ConfigInvalid);
    FreeErrorStatus(status);

    // 0 = keep the pool uninitialized (sequential reads, prior behavior).
    status = InitLoonReaderThreadPool(0);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;

    status = InitLoonReaderThreadPool(4);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    EXPECT_EQ(milvus_storage::ThreadPoolHolder::GetParallelism(), 4);

    // Updates resize the existing pool.
    status = InitLoonReaderThreadPool(8);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    EXPECT_EQ(milvus_storage::ThreadPoolHolder::GetParallelism(), 8);

    // 0 after creation leaves the pool untouched.
    status = InitLoonReaderThreadPool(0);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    EXPECT_EQ(milvus_storage::ThreadPoolHolder::GetParallelism(), 8);

    // Restore the no-pool state so other tests keep sequential reads.
    milvus_storage::ThreadPoolHolder::Release();
    EXPECT_EQ(milvus_storage::ThreadPoolHolder::GetParallelism(), 1);
}

TEST_F(StorageTest, ReadBatchBytesAreTaskLocal) {
    auto small = std::make_shared<milvus_storage::api::Properties>();
    auto large = std::make_shared<milvus_storage::api::Properties>();
    SetReadBatchBytes(*small, 12345);
    SetReadBatchBytes(*large, 5LL << 30);
    EXPECT_EQ(milvus_storage::api::GetValue<int64_t>(
                  small, PROPERTY_READER_RECORD_BATCH_MAX_SIZE)
                  .ValueOrDie(),
              12345);
    EXPECT_EQ(milvus_storage::api::GetValue<int64_t>(
                  large, PROPERTY_READER_RECORD_BATCH_MAX_SIZE)
                  .ValueOrDie(),
              4LL << 30);
}

// The two prebuffer limits are validated against each other downstream (the
// parquet reader rejects range_size_limit <= hole_size_limit), so a task
// building fresh properties must never observe one value from the new
// generation and the other from the old one. Hot-reload concurrently with
// property creation and assert every observed pair is self-consistent.
TEST_F(StorageTest, ArrowReaderConfigSnapshotIsAtomicUnderHotReload) {
    // Two generations, each individually valid, whose crosswise mixes are
    // not: (8M, 16M) mixed with (1M, 4M) yields 8M/4M, which is rejected.
    constexpr int64_t kHoleA = 1LL << 20, kRangeA = 4LL << 20;
    constexpr int64_t kHoleB = 8LL << 20, kRangeB = 16LL << 20;

    // Publish generation A before any reader starts. The singleton's
    // pre-test state is the unset (0, 0) generation — StorageTest.
    // InitArrowReaderConfig restores it — and a reader that samples that
    // state before the writer thread is first scheduled would be counted as
    // torn even though it observed one coherent generation. The invariant
    // under test is "never a mix of two generations", not "the config is
    // already set", so the initial generation must be excluded from the
    // sample rather than raced against.
    LoonFFIPropertiesSingleton::GetInstance().SetArrowReaderConfig(kHoleA,
                                                                   kRangeA);

    std::atomic<bool> stop{false};
    std::atomic<int> torn{0};
    std::atomic<int> observations{0};

    std::thread writer([&]() {
        while (!stop.load(std::memory_order_relaxed)) {
            LoonFFIPropertiesSingleton::GetInstance().SetArrowReaderConfig(
                kHoleA, kRangeA);
            LoonFFIPropertiesSingleton::GetInstance().SetArrowReaderConfig(
                kHoleB, kRangeB);
        }
    });

    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&]() {
            while (!stop.load(std::memory_order_relaxed)) {
                auto properties = MakeInternalPropertiesFromStorageConfig(
                    get_azure_storage_config());
                auto hole = milvus_storage::api::GetValue<int64_t>(
                    properties,
                    PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT);
                auto range = milvus_storage::api::GetValue<int64_t>(
                    properties,
                    PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT);
                if (!hole.ok() || !range.ok()) {
                    torn.fetch_add(1);
                    continue;
                }
                auto h = hole.ValueOrDie(), r = range.ValueOrDie();
                bool consistent = (h == kHoleA && r == kRangeA) ||
                                  (h == kHoleB && r == kRangeB);
                if (!consistent) {
                    torn.fetch_add(1);
                }
                observations.fetch_add(1);
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    stop.store(true, std::memory_order_relaxed);
    writer.join();
    for (auto& r : readers) {
        r.join();
    }

    EXPECT_GT(observations.load(), 0) << "no observations were made";
    EXPECT_EQ(torn.load(), 0)
        << "observed a mix of prebuffer limits from different generations";

    // Restore the unset state for the tests that follow.
    auto status = InitArrowReaderConfig(CArrowReaderConfig{0, 0});
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
}

TEST_F(StorageTest, SharedPropertiesStayImmutableDuringConcurrentReloads) {
    auto& singleton = LoonFFIPropertiesSingleton::GetInstance();
    const auto previous = singleton.GetArrowReaderLimits();
    auto restore = folly::makeGuard([&] {
        singleton.SetArrowReaderConfig(previous.hole_size_limit_bytes,
                                       previous.range_size_limit_bytes);
    });
    constexpr int64_t kHoleA = 1LL << 20, kRangeA = 4LL << 20;
    constexpr int64_t kHoleB = 8LL << 20, kRangeB = 16LL << 20;
    singleton.SetArrowReaderConfig(kHoleA, kRangeA);
    const auto initial = singleton.GetProperties();
    ASSERT_NE(initial, nullptr);

    constexpr int kReaders = 4;
    std::barrier start(kReaders + 2);
    std::vector<std::future<void>> workers;
    for (int writer = 0; writer < 2; ++writer) {
        workers.push_back(std::async(std::launch::async, [&, writer] {
            start.arrive_and_wait();
            for (int iteration = 0; iteration < 128; ++iteration) {
                const bool first = (writer + iteration) % 2 == 0;
                singleton.SetArrowReaderConfig(first ? kHoleA : kHoleB,
                                               first ? kRangeA : kRangeB);
            }
        }));
    }
    for (int reader = 0; reader < kReaders; ++reader) {
        workers.push_back(std::async(std::launch::async, [&] {
            start.arrive_and_wait();
            auto held = initial;
            int64_t held_hole = kHoleA, held_range = kRangeA;
            for (int iteration = 0; iteration < 256; ++iteration) {
                auto current = singleton.GetProperties();
                const auto hole = milvus_storage::api::GetValue<int64_t>(
                    current, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT);
                const auto range = milvus_storage::api::GetValue<int64_t>(
                    current,
                    PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT);
                ASSERT_TRUE(hole.ok()) << hole.status();
                ASSERT_TRUE(range.ok()) << range.status();
                EXPECT_TRUE((hole.ValueOrDie() == kHoleA &&
                             range.ValueOrDie() == kRangeA) ||
                            (hole.ValueOrDie() == kHoleB &&
                             range.ValueOrDie() == kRangeB));
                const auto old_hole = milvus_storage::api::GetValue<int64_t>(
                    held, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT);
                const auto old_range = milvus_storage::api::GetValue<int64_t>(
                    held, PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT);
                ASSERT_TRUE(old_hole.ok()) << old_hole.status();
                ASSERT_TRUE(old_range.ok()) << old_range.status();
                EXPECT_EQ(old_hole.ValueOrDie(), held_hole);
                EXPECT_EQ(old_range.ValueOrDie(), held_range);
                held = std::move(current);
                held_hole = hole.ValueOrDie();
                held_range = range.ValueOrDie();
            }
        }));
    }
    for (auto& worker : workers) {
        worker.get();
    }
    EXPECT_NE(initial, singleton.GetProperties());
    EXPECT_EQ(milvus_storage::api::GetValue<int64_t>(
                  initial, PROPERTY_READER_PARQUET_PREBUFFER_HOLE_SIZE_LIMIT)
                  .ValueOrDie(),
              kHoleA);
    EXPECT_EQ(milvus_storage::api::GetValue<int64_t>(
                  initial, PROPERTY_READER_PARQUET_PREBUFFER_RANGE_SIZE_LIMIT)
                  .ValueOrDie(),
              kRangeA);
}

class StorageUtilTest : public testing::Test {
 public:
    StorageUtilTest() = default;
    ~StorageUtilTest() {
    }
    void
    SetUp() override {
    }
};

TEST_F(StorageUtilTest, CreateArrowScalarFromDefaultValue) {
    {
        FieldMeta field_without_defval(
            FieldName("f"), FieldId(100), DataType::INT64, false, std::nullopt);
        ASSERT_ANY_THROW(
            CreateArrowScalarFromDefaultValue(field_without_defval));
    }
    {
        DefaultValueType default_value;
        default_value.set_int_data(10);
        FieldMeta int_field(FieldName("f"),
                            FieldId(100),
                            DataType::INT32,
                            false,
                            default_value);
        auto scalar = CreateArrowScalarFromDefaultValue(int_field);
        ASSERT_TRUE(scalar->Equals(*arrow::MakeScalar(int32_t(10))));
    }
    {
        DefaultValueType default_value;
        default_value.set_long_data(10);
        FieldMeta long_field(FieldName("f"),
                             FieldId(100),
                             DataType::INT64,
                             false,
                             default_value);
        auto scalar = CreateArrowScalarFromDefaultValue(long_field);
        ASSERT_TRUE(scalar->Equals(*arrow::MakeScalar(int64_t(10))));
    }
    {
        DefaultValueType default_value;
        default_value.set_float_data(1.0f);
        FieldMeta float_field(FieldName("f"),
                              FieldId(100),
                              DataType::FLOAT,
                              false,
                              default_value);
        auto scalar = CreateArrowScalarFromDefaultValue(float_field);
        ASSERT_TRUE(scalar->ApproxEquals(*arrow::MakeScalar(1.0f)));
    }
    {
        DefaultValueType default_value;
        default_value.set_double_data(1.0f);
        FieldMeta double_field(FieldName("f"),
                               FieldId(100),
                               DataType::DOUBLE,
                               false,
                               default_value);
        auto scalar = CreateArrowScalarFromDefaultValue(double_field);
        ASSERT_TRUE(scalar->ApproxEquals(arrow::DoubleScalar(1.0f)));
    }
    {
        DefaultValueType default_value;
        default_value.set_timestamptz_data(123456789);
        FieldMeta timestamptz_field(FieldName("f"),
                                    FieldId(100),
                                    DataType::TIMESTAMPTZ,
                                    false,
                                    default_value);
        auto scalar = CreateArrowScalarFromDefaultValue(timestamptz_field);
        ASSERT_TRUE(scalar->Equals(*arrow::MakeScalar(int64_t(123456789))));
    }
    {
        DefaultValueType default_value;
        default_value.set_bool_data(true);
        FieldMeta bool_field(
            FieldName("f"), FieldId(100), DataType::BOOL, false, default_value);
        auto scalar = CreateArrowScalarFromDefaultValue(bool_field);
        ASSERT_TRUE(scalar->Equals(*arrow::MakeScalar(true)));
    }
    {
        DefaultValueType default_value;
        default_value.set_string_data("bar");
        FieldMeta varchar_field(FieldName("f"),
                                FieldId(100),
                                DataType::VARCHAR,
                                false,
                                default_value);
        auto scalar = CreateArrowScalarFromDefaultValue(varchar_field);
        ASSERT_TRUE(scalar->Equals(*arrow::MakeScalar("bar")));
    }
    {
        FieldMeta unsupport_field(
            FieldName("f"), FieldId(100), DataType::JSON, false, std::nullopt);
        ASSERT_ANY_THROW(CreateArrowScalarFromDefaultValue(unsupport_field));
    }
}

TEST_F(StorageUtilTest, GeometryDefaultsUseBinaryWkb) {
    // Little-endian ISO WKB for MULTIPOINT Z EMPTY.
    const std::string expected("\x01\xec\x03\x00\x00\x00\x00\x00\x00", 9);
    DefaultValueType value;
    value.set_bytes_data(expected);
    FieldMeta field(
        FieldName("geo"), FieldId(101), DataType::GEOMETRY, true, value);
    const auto scalar = CreateArrowScalarFromDefaultValue(field);
    ASSERT_EQ(scalar->type->id(), arrow::Type::BINARY);
    EXPECT_EQ(static_cast<const arrow::BinaryScalar&>(*scalar).view(),
              expected);

    const auto data =
        CreateFieldDataFromDefaultValue(DataType::GEOMETRY, true, 2, value);
    EXPECT_EQ(data->get_null_count(), 0);
    for (int i = 0; i < 2; ++i) {
        EXPECT_EQ(*static_cast<const std::string*>(data->RawValue(i)),
                  expected);
    }
    const auto nulls = CreateFieldDataFromDefaultValue(
        DataType::GEOMETRY, true, 2, std::nullopt);
    EXPECT_EQ(nulls->get_null_count(), 2);
}

TEST_F(StorageUtilTest, RejectsMalformedGeometryDefaultOnBackfill) {
    DefaultValueType value;
    value.set_string_data("invalid WKT");
    FieldMeta field(
        FieldName("geo"), FieldId(101), DataType::GEOMETRY, true, value);
    auto expect_data_format_broken = [](const auto& fn) {
        try {
            fn();
            FAIL() << "expected milvus::SegcoreError";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::DataFormatBroken);
        }
    };
    expect_data_format_broken(
        [&] { CreateArrowScalarFromDefaultValue(field); });
    expect_data_format_broken([&] {
        CreateFieldDataFromDefaultValue(DataType::GEOMETRY, true, 1, value);
    });
}

TEST_F(StorageUtilTest, TestInitArrowFileSystem) {
    // Test local storage configuration
    {
        auto local_config = std::make_shared<milvus_storage::api::Properties>();
        (*local_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
        (*local_config)[PROPERTY_FS_ROOT_PATH] = std::string(TestLocalPath);

        auto fs = InitArrowFileSystem(local_config);
        ASSERT_NE(fs, nullptr);
    }

    // // Test remote storage configuration (Azure)
    // {
    //     auto remote_config = std::make_shared<milvus_storage::api::Properties>();
    //     (*remote_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("remote");
    //     (*remote_config)[PROPERTY_FS_CLOUD_PROVIDER] = std::string("azure");
    //     (*remote_config)[PROPERTY_FS_ADDRESS] = std::string("core.windows.net");
    //     (*remote_config)[PROPERTY_FS_BUCKET_NAME] = std::string("test-bucket");
    //     (*remote_config)[PROPERTY_FS_ACCESS_KEY_ID] = std::string("test-access-key");
    //     (*remote_config)[PROPERTY_FS_ACCESS_KEY_VALUE] = std::string("test-access-value");
    //     (*remote_config)[PROPERTY_FS_ROOT_PATH] = std::string("/tmp/milvus/remote_data");
    //     (*remote_config)[PROPERTY_FS_IAM_ENDPOINT] = std::string("");
    //     (*remote_config)[PROPERTY_FS_LOG_LEVEL] = std::string("error");
    //     (*remote_config)[PROPERTY_FS_REGION] = std::string("");
    //     (*remote_config)[PROPERTY_FS_USE_SSL] = bool(false);
    //     (*remote_config)[PROPERTY_FS_SSL_CA_CERT] = std::string("");
    //     (*remote_config)[PROPERTY_FS_USE_IAM] = bool(false);
    //     (*remote_config)[PROPERTY_FS_USE_VIRTUAL_HOST] = bool(false);
    //     (*remote_config)[PROPERTY_FS_REQUEST_TIMEOUT_MS] = int64_t(30000);
    //     (*remote_config)[PROPERTY_FS_GCP_CREDENTIAL_JSON] = std::string("");

    //     auto fs = InitArrowFileSystem(remote_config);
    //     ASSERT_NE(fs, nullptr);
    // }
}

// Test cases for NormalizePath function
// NormalizePath uses boost::filesystem::path::lexically_normal() and then
// removes trailing "/." (only the dot, keeping the slash)
TEST_F(StorageUtilTest, NormalizePath) {
    // === Basic paths ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/b/c")), "a/b/c");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("")), "");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("file")), "file");

    // === Dot handling ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path(".")), ".");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("./a/b")), "a/b");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/./b")), "a/b");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/b/.")), "a/b/");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("./a/./b/.")), "a/b/");

    // === Double dot (..) handling ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/b/../c")), "a/c");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/b/c/../../d")), "a/d");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("../a/b")), "../a/b");

    // === Trailing slash ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/b/")), "a/b/");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("files/")), "files/");

    // === Absolute paths ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path("/a/b/c")), "/a/b/c");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("/a/./b")), "/a/b");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("/a/b/.")), "/a/b/");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("/")), "/");

    // === Multiple slashes ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a//b//c")), "a/b/c");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/./b//c")), "a/b/c");

    // === Real-world scenarios (S3/MinIO) ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path("bucket/index_files/123")),
              "bucket/index_files/123");
    // Key fix for 403 error
    EXPECT_EQ(
        NormalizePath(boost::filesystem::path("./index_files/segment_123")),
        "index_files/segment_123");

    // Path construction with root_path = "."
    boost::filesystem::path prefix = ".";
    boost::filesystem::path path = "index_files";
    boost::filesystem::path path1 = "segment_123";
    EXPECT_EQ(NormalizePath(prefix / path / path1), "index_files/segment_123");

    // Non-empty root path
    boost::filesystem::path prefix2 = "files";
    EXPECT_EQ(NormalizePath(prefix2 / path / path1),
              "files/index_files/segment_123");

    // Root path with trailing slash
    boost::filesystem::path prefix3 = "files/";
    EXPECT_EQ(NormalizePath(prefix3 / path / path1),
              "files/index_files/segment_123");

    // Empty root path
    boost::filesystem::path prefix4 = "";
    EXPECT_EQ(NormalizePath(prefix4 / path / path1), "index_files/segment_123");

    // === Edge cases ===
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/b/..")), "a");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("./a/../b/./c/../d")),
              "b/d");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("a/b c/d")), "a/b c/d");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("./.")), ".");
    EXPECT_EQ(NormalizePath(boost::filesystem::path("./..")), "..");
}

// Lance explore records fragments as absolute URIs (scheme://address/bucket/key)
// and milvus-storage resolves an absolute URI only through extfs.<alias>.*. A
// dataset in Milvus's own storage (Lance bulk import) must resolve with the
// internal filesystem's config once that config is mirrored, and nothing else
// may match it.
TEST(StorageLoonProperties, MirrorInternalFsAsExtfs) {
    CStorageConfig config{};
    config.storage_type = "remote";
    config.address = "localhost:9000";
    config.bucket_name = "a-bucket";
    config.access_key_id = "ak";
    config.access_key_value = "sk";
    config.region = "us-east-1";
    config.cloud_provider = "aliyun";
    config.useIAM = true;
    config.useVirtualHost = true;
    auto properties = MakeInternalPropertiesFromStorageConfig(config);
    const std::string internal_uri = "s3://localhost:9000/a-bucket/ds.lance";
    EXPECT_FALSE(milvus_storage::FilesystemCache::resolve_config(properties,
                                                                 internal_uri)
                     .ok());

    MirrorInternalFsAsExtfs(*properties);
    const auto resolved = milvus_storage::FilesystemCache::resolve_config(
        properties, internal_uri);
    ASSERT_TRUE(resolved.ok()) << resolved.status().ToString();
    // Storage without SSL gets an http:// address; the URI matches without it.
    EXPECT_EQ(resolved->address, "http://localhost:9000");
    EXPECT_EQ(resolved->bucket_name, "a-bucket");
    EXPECT_EQ(resolved->access_key_id, "ak");
    EXPECT_EQ(resolved->access_key_value, "sk");
    EXPECT_TRUE(resolved->use_iam);
    EXPECT_TRUE(resolved->use_virtual_host);

    // Another bucket or endpoint is not the internal storage.
    EXPECT_FALSE(milvus_storage::FilesystemCache::resolve_config(
                     properties, "s3://localhost:9000/other/ds.lance")
                     .ok());
    EXPECT_FALSE(milvus_storage::FilesystemCache::resolve_config(
                     properties, "s3://other:9000/a-bucket/ds.lance")
                     .ok());
    // Relative paths keep resolving through fs.*.
    const auto relative =
        milvus_storage::FilesystemCache::resolve_config(properties, "a/b");
    ASSERT_TRUE(relative.ok()) << relative.status().ToString();
    EXPECT_EQ(relative->bucket_name, "a-bucket");
}
