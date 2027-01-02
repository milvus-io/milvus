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

#include <arrow/array/array_base.h>
#include <arrow/array/array_primitive.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <folly/ScopeGuard.h>
#include <gmock/gmock.h>
#include <cstdint>
#include <fstream>
#include <memory>
#include <new>
#include <numeric>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/common_type_c.h"
#include "gtest/gtest.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/packed/writer.h"
#include "milvus-storage/reader.h"
#include "parquet/exception.h"
#include "segcore/column_groups_c.h"
#include "segcore/default_fs.h"
#include "segcore/packed_reader_c.h"
#include "segcore/packed_writer_c.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "storage/loon_ffi/ffi_reader_c.h"
#include "test_utils/Constants.h"
#include "test_utils/PlannerCipherPlugin.h"

TEST(CPackedTest, PackedWriterAndReader) {
    std::vector<int64_t> test_data(5);
    std::iota(test_data.begin(), test_data.end(), 0);

    auto builder = std::make_shared<arrow::Int64Builder>();
    auto status = builder->AppendValues(test_data.begin(), test_data.end());
    ASSERT_TRUE(status.ok());
    auto res = builder->Finish();
    ASSERT_TRUE(res.ok());
    std::shared_ptr<arrow::Array> array = res.ValueOrDie();

    auto schema = arrow::schema(
        {arrow::field("int64",
                      arrow::int64(),
                      false,
                      arrow::key_value_metadata(
                          {milvus_storage::ARROW_FIELD_ID_KEY}, {"100"}))});
    auto origin_schema = arrow::schema({schema->fields()[0]->Copy()});
    auto batch = arrow::RecordBatch::Make(schema, array->length(), {array});

    struct ArrowSchema c_write_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_write_schema).ok());

    struct ArrowSchema c_origin_schema;
    ASSERT_TRUE(arrow::ExportSchema(*origin_schema, &c_origin_schema).ok());

    const int64_t buffer_size = 10 * 1024 * 1024;
    std::string root_path = TestLocalPath;
    std::string file_path = TestLocalPath + "0";
    char* path = const_cast<char*>(root_path.c_str());
    char* paths[] = {const_cast<char*>(file_path.c_str())};
    int64_t part_upload_size = 0;

    CColumnSplits cgs = NewCColumnSplits();
    int group[] = {0};
    AddCColumnSplit(cgs, group, 1);

    CPackedWriter c_packed_writer = nullptr;
    auto c_status = NewPackedWriter(&c_write_schema,
                                    buffer_size,
                                    paths,
                                    1,
                                    part_upload_size,
                                    cgs,
                                    &c_packed_writer,
                                    nullptr);
    EXPECT_EQ(c_status.error_code, 0);
    EXPECT_NE(c_packed_writer, nullptr);

    struct ArrowArray carray;
    struct ArrowSchema cschema;
    ASSERT_TRUE(arrow::ExportRecordBatch(*batch, &carray, &cschema).ok());

    struct ArrowArray arrays[] = {carray};
    struct ArrowSchema array_schemas[] = {cschema};

    c_status = WriteRecordBatch(
        c_packed_writer, arrays, array_schemas, &c_origin_schema);
    EXPECT_EQ(c_status.error_code, 0);

    c_status = CloseWriter(c_packed_writer);
    EXPECT_EQ(c_status.error_code, 0);

    struct ArrowSchema c_read_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_read_schema).ok());
    CPackedReader c_packed_reader = nullptr;
    c_status = NewPackedReader(
        paths, 1, &c_read_schema, buffer_size, 0, &c_packed_reader, nullptr);
    EXPECT_EQ(c_status.error_code, 0);
    EXPECT_NE(c_packed_reader, nullptr);

    struct ArrowArray read_array {};
    struct ArrowSchema read_schema {};
    c_status = ReadNext(c_packed_reader, &read_array, &read_schema);
    ASSERT_EQ(c_status.error_code, 0);
    ASSERT_NE(read_array.release, nullptr);
    ASSERT_NE(read_schema.release, nullptr);
    auto imported = arrow::ImportRecordBatch(&read_array, &read_schema);
    ASSERT_TRUE(imported.ok());
    auto read_batch = imported.ValueOrDie();
    EXPECT_TRUE(batch->Equals(*read_batch));
    EXPECT_EQ(read_array.release, nullptr);
    EXPECT_EQ(read_schema.release, nullptr);

    // The same caller-owned structs can be reused after import; EOF leaves
    // both outputs released without affecting the previously imported batch.
    c_status = ReadNext(c_packed_reader, &read_array, &read_schema);
    EXPECT_EQ(c_status.error_code, 0);
    EXPECT_EQ(read_array.release, nullptr);
    EXPECT_EQ(read_schema.release, nullptr);

    c_status = CloseReader(c_packed_reader);
    EXPECT_EQ(c_status.error_code, 0);
    EXPECT_TRUE(batch->Equals(*read_batch));
    FreeCColumnSplits(cgs);
}

namespace {

// Writes the int64 values 0..num_rows-1 into one packed file at `file_path`.
void
WriteInt64File(const std::string& file_path,
               int64_t num_rows,
               std::shared_ptr<arrow::Schema>* out_schema,
               CPluginContext* target = nullptr) {
    std::vector<int64_t> values(num_rows);
    std::iota(values.begin(), values.end(), 0);
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.AppendValues(values).ok());
    auto array = builder.Finish().ValueOrDie();

    auto schema = arrow::schema(
        {arrow::field("int64",
                      arrow::int64(),
                      false,
                      arrow::key_value_metadata(
                          {milvus_storage::ARROW_FIELD_ID_KEY}, {"100"}))});
    *out_schema = schema;

    struct ArrowSchema c_write_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_write_schema).ok());
    struct ArrowSchema c_origin_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_origin_schema).ok());

    char* paths[] = {const_cast<char*>(file_path.c_str())};
    CColumnSplits cgs = NewCColumnSplits();
    int group[] = {0};
    AddCColumnSplit(cgs, group, 1);

    CPackedWriter writer = nullptr;
    auto status = NewPackedWriter(
        &c_write_schema, 10 * 1024 * 1024, paths, 1, 0, cgs, &writer, target);
    ASSERT_EQ(status.error_code, 0) << status.error_msg;

    struct ArrowArray carray;
    struct ArrowSchema cschema;
    ASSERT_TRUE(arrow::ExportArray(*array, &carray, &cschema).ok());
    struct ArrowArray arrays[] = {carray};
    struct ArrowSchema array_schemas[] = {cschema};
    status = WriteRecordBatch(writer, arrays, array_schemas, &c_origin_schema);
    ASSERT_EQ(status.error_code, 0);
    status = CloseWriter(writer);
    ASSERT_EQ(status.error_code, 0);
    FreeCColumnSplits(cgs);
}

class ParquetFileKey : public milvus::test::PlannerIdentityEncryptor,
                       public milvus::test::PlannerIdentityDecryptor {
 public:
    explicit ParquetFileKey(std::string key = std::string(32, '\0'))
        : key_(std::move(key)) {
    }
    std::string
    GetKey() const override {
        return key_;
    }

 private:
    std::string key_;
};

class ImportCipher : public milvus::test::PlannerCipherPlugin {
 public:
    using EncryptorResult =
        std::pair<std::shared_ptr<milvus::storage::plugin::IEncryptor>,
                  std::string>;
    MOCK_METHOD(EncryptorResult,
                GetEncryptorForKeyset,
                (int64_t, int64_t, const std::string&),
                (override));
    MOCK_METHOD(std::shared_ptr<milvus::storage::plugin::IDecryptor>,
                GetDecryptor,
                (int64_t, int64_t, const std::string&),
                (const, override));
    MOCK_METHOD(std::shared_ptr<milvus::storage::plugin::IDecryptor>,
                GetDecryptorForKeyset,
                (int64_t, int64_t, const std::string&, const std::string&),
                (const, override));
};

::testing::AssertionResult
CheckStatus(CStatus status) {
    if (status.error_code == 0) {
        return ::testing::AssertionSuccess();
    }
    auto failure = ::testing::AssertionFailure() << status.error_msg;
    free(const_cast<char*>(status.error_msg));
    return failure;
}

// Expects the int64 values first, first + 1, ... in batches of at most
// DEFAULT_READ_BATCH_SIZE rows, and closes the reader.
void
CheckInt64Rows(CPackedReader reader, int64_t first, int64_t num_rows) {
    auto close_reader = folly::makeGuard(
        [&] { EXPECT_TRUE(CheckStatus(CloseReader(reader))); });
    int64_t rows = 0;
    while (true) {
        ArrowArray array{};
        ArrowSchema schema{};
        ASSERT_TRUE(CheckStatus(ReadNext(reader, &array, &schema)));
        if (array.release == nullptr) {
            break;
        }
        auto batch = arrow::ImportRecordBatch(&array, &schema);
        ASSERT_TRUE(batch.ok()) << batch.status();
        ASSERT_EQ((*batch)->num_columns(), 1);
        EXPECT_LE((*batch)->num_rows(),
                  milvus_storage::DEFAULT_READ_BATCH_SIZE);
        auto column =
            std::static_pointer_cast<arrow::Int64Array>((*batch)->column(0));
        for (int64_t i = 0; i < column->length(); ++i) {
            ASSERT_EQ(column->Value(i), first + rows);
            ++rows;
        }
    }
    EXPECT_EQ(rows, num_rows);
}

arrow::Result<int64_t>
ReadImportFFIFile(const std::string& path,
                  const std::shared_ptr<arrow::Schema>& schema,
                  CPluginContext* source,
                  int* open_error = nullptr) {
    const char* cols[] = {"int64"};
    char fmt[] = "parquet", col[] = "int64";
    char *paths[] = {const_cast<char*>(path.c_str())}, *needed[] = {col};
    int64_t start = 0, end = 3;
    LoonColumnGroups* groups = nullptr;
    auto res = loon_column_groups_create(
        cols, 1, fmt, paths, &start, &end, nullptr, 1, &groups);
    auto free_res = folly::makeGuard([&] { loon_ffi_free_result(&res); });
    if (!loon_ffi_is_success(&res)) {
        return arrow::Status::Invalid("could not create column group");
    }
    auto free_groups =
        folly::makeGuard([&] { loon_column_groups_destroy(groups); });
    CStorageConfig config{};
    config.storage_type = "local";
    config.root_path = "/";
    ArrowSchema exported{};
    ARROW_RETURN_NOT_OK(arrow::ExportSchema(*schema, &exported));
    CFFIPackedReader reader = nullptr;
    auto status = NewPackedFFIReaderWithColumnGroups(groups,
                                                     &exported,
                                                     needed,
                                                     1,
                                                     &reader,
                                                     config,
                                                     source,
                                                     0,
                                                     nullptr,
                                                     nullptr,
                                                     0);
    auto close = folly::makeGuard([&] {
        if (reader) {
            CloseFFIReader(reader);
        }
    });
    ArrowArrayStream stream{};
    if (status.error_code == 0) {
        status = GetFFIReaderStream(reader, &stream);
    }
    if (open_error) {
        *open_error = status.error_code;
    }
    if (status.error_code != 0) {
        auto error = arrow::Status::Invalid(status.error_msg);
        free(const_cast<char*>(status.error_msg));
        return error;
    }
    ARROW_ASSIGN_OR_RAISE(auto br, arrow::ImportRecordBatchReader(&stream));
    ARROW_ASSIGN_OR_RAISE(auto batch, br->Next());
    return batch ? batch->num_rows() : 0;
}

void
VerifyPackedFileReadable(std::string& path,
                         const std::shared_ptr<arrow::Schema>& schema,
                         CPluginContext* source,
                         int64_t expected_rows) {
    char* paths[] = {path.data()};
    int64_t *ids = nullptr, *counts = nullptr;
    ASSERT_TRUE(CheckStatus(
        GetPackedFileFieldIDs(paths, 1, nullptr, source, &ids, &counts)));
    auto free_footer = folly::makeGuard([&] { free(ids), free(counts); });
    ASSERT_EQ(counts[0], 1);
    EXPECT_EQ(ids[0], 100);

    ArrowSchema read_schema{};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &read_schema).ok());
    CPackedReader reader = nullptr;
    ASSERT_TRUE(CheckStatus(NewPackedReader(
        paths, 1, &read_schema, 1 << 20, false, &reader, source)));
    auto close_reader = folly::makeGuard([&] { CloseReader(reader); });
    ArrowArray batch{};
    ASSERT_TRUE(CheckStatus(ReadNext(reader, &batch, &read_schema)));
    auto rows = arrow::ImportRecordBatch(&batch, &read_schema);
    ASSERT_TRUE(rows.ok()) << rows.status();
    EXPECT_EQ((*rows)->num_rows(), expected_rows);

    CPackedReader column_reader = nullptr;
    ASSERT_TRUE(CheckStatus(NewPackedColumnReader(
        path.c_str(), nullptr, source, 1 << 20, false, &column_reader)));
    ASSERT_NO_FATAL_FAILURE(CheckInt64Rows(column_reader, 0, expected_rows));

    auto ffi_rows = ReadImportFFIFile(path, schema, source);
    ASSERT_TRUE(ffi_rows.ok()) << ffi_rows.status();
    EXPECT_EQ(*ffi_rows, expected_rows);
}

class CPackedImportTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        int column = 0;
        ASSERT_TRUE(AddCColumnSplit(splits, &column, 1));
        auto& loader = milvus::storage::PluginLoader::GetInstance();
        previous_cipher_ = loader.getCipherPlugin();
        loader.unregisterPluginForTest("CipherPlugin");
    }
    void
    TearDown() override {
        FreeCColumnSplits(splits);
        auto& loader = milvus::storage::PluginLoader::GetInstance();
        loader.unregisterPluginForTest("CipherPlugin");
        if (previous_cipher_) {
            loader.registerPluginForTest(previous_cipher_);
        }
    }

    static constexpr int64_t buffer_size = 1 << 20;
    CColumnSplits splits = NewCColumnSplits();
    std::shared_ptr<milvus::storage::plugin::ICipherPlugin> previous_cipher_;
    std::shared_ptr<arrow::Schema> schema = arrow::schema(
        {arrow::field("int64",
                      arrow::int64(),
                      false,
                      arrow::key_value_metadata(
                          {milvus_storage::ARROW_FIELD_ID_KEY}, {"100"}))});
};

}  // namespace

TEST_F(CPackedImportTest, ImportWriterAndReadersUseTaskKeysets) {
    auto cipher = std::make_shared<testing::StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    auto dek = std::make_shared<ParquetFileKey>();
    CPluginContext writer_context{17, 23, "dGFyZ2V0"};
    CPluginContext reader_context{17, 45, "c291cmNl"};
    EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 23, "dGFyZ2V0"))
        .WillOnce(
            testing::Return(ImportCipher::EncryptorResult{dek, "target-edek"}));
    EXPECT_CALL(*cipher,
                GetDecryptorForKeyset(17, 23, "c291cmNl", "target-edek"))
        .Times(testing::AtLeast(3))
        .WillRepeatedly(testing::Return(dek));
    EXPECT_CALL(*cipher, GetDecryptor(17, 23, "target-edek"))
        .WillOnce(testing::Return(dek));

    auto path = TestLocalPath + "import_task_keysets";
    std::shared_ptr<arrow::Schema> written_schema;
    ASSERT_NO_FATAL_FAILURE(
        WriteInt64File(path, 3, &written_schema, &writer_context));
    // Cross-collection restores and same-zone snapshot copies use the footer's
    // collection ID even when the bound reader context belongs to another one.
    ASSERT_NO_FATAL_FAILURE(
        VerifyPackedFileReadable(path, written_schema, &reader_context, 3));

    CPluginContext wrong_zone{29, 45, "b3RoZXI="};
    int open_error = 0;
    auto other_rows =
        ReadImportFFIFile(path, written_schema, &wrong_zone, &open_error);
    ASSERT_FALSE(other_rows.ok());
    EXPECT_EQ(open_error, milvus::InvalidParameter);
    EXPECT_THAT(other_rows.status().ToString(),
                testing::HasSubstr("file encryption zone 17 does not match "
                                   "bound keyset zone 29"));
    // The FFI reader with nullptr skips key retriever setup.
    EXPECT_FALSE(ReadImportFFIFile(path, written_schema, nullptr).ok());

    char* paths[] = {path.data()};
    int64_t *file_ids = nullptr, *file_counts = nullptr;
    auto status = GetPackedFileFieldIDs(
        paths, 1, nullptr, &wrong_zone, &file_ids, &file_counts);
    EXPECT_EQ(status.error_code, milvus::ErrorCode::InvalidParameter);
    EXPECT_FALSE(CheckStatus(status));

    // Only an unbound reader may use the ordinary decryptor.
    ASSERT_TRUE(CheckStatus(GetPackedFileFieldIDs(
        paths, 1, nullptr, nullptr, &file_ids, &file_counts)));
    EXPECT_EQ(file_counts[0], 1);
    EXPECT_EQ(file_ids[0], 100);
    free(file_ids);
    free(file_counts);
}

TEST_F(CPackedImportTest,
       PlaintextImportOpensPackedDataAndFooterWithoutCipher) {
    auto path = TestLocalPath + "plaintext_import_source";
    std::shared_ptr<arrow::Schema> written_schema;
    ASSERT_NO_FATAL_FAILURE(WriteInt64File(path, 3, &written_schema));
    ASSERT_NO_FATAL_FAILURE(
        VerifyPackedFileReadable(path, written_schema, nullptr, 3));
}

// The eager mode must return the same rows, in the same order, as the lazy
// mode. The last mode uses a read buffer smaller than the data, so the reader
// takes the file in more than one round.
TEST(CPackedTest, PackedReaderEagerPrebuffer) {
    // 8 bytes per row: about 3MB of values.
    const int64_t num_rows = 400 * 1000;
    const std::string file_path = TestLocalPath + "eager_ranges_0";
    std::shared_ptr<arrow::Schema> schema;
    ASSERT_NO_FATAL_FAILURE(WriteInt64File(file_path, num_rows, &schema));

    struct ReadMode {
        int64_t buffer_size;
        bool eager_prebuffer;
    };
    const ReadMode modes[] = {
        {10 * 1024 * 1024, false},         // lazy, one round
        {10 * 1024 * 1024, true},          // eager, one round
        {1024 * 1024 + 512 * 1024, true},  // eager, several rounds
    };
    for (const auto& mode : modes) {
        SCOPED_TRACE(
            "buffer_size=" + std::to_string(mode.buffer_size) +
            " eager_prebuffer=" + std::to_string(mode.eager_prebuffer));
        struct ArrowSchema c_read_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_read_schema).ok());
        char* paths[] = {const_cast<char*>(file_path.c_str())};
        CPackedReader reader = nullptr;
        auto status = NewPackedReader(paths,
                                      1,
                                      &c_read_schema,
                                      mode.buffer_size,
                                      mode.eager_prebuffer,
                                      &reader,
                                      nullptr);
        ASSERT_EQ(status.error_code, 0);
        ASSERT_NE(reader, nullptr);

        int64_t next = 0;
        while (true) {
            struct ArrowArray read_array {};
            struct ArrowSchema read_schema {};
            status = ReadNext(reader, &read_array, &read_schema);
            ASSERT_EQ(status.error_code, 0);
            if (read_array.release == nullptr) {
                break;
            }
            auto imported = arrow::ImportRecordBatch(&read_array, &read_schema);
            ASSERT_TRUE(imported.ok());
            auto column = std::static_pointer_cast<arrow::Int64Array>(
                imported.ValueOrDie()->column(0));
            for (int64_t i = 0; i < column->length(); ++i) {
                ASSERT_EQ(column->Value(i), next);
                ++next;
            }
        }
        EXPECT_EQ(next, num_rows);

        status = CloseReader(reader);
        EXPECT_EQ(status.error_code, 0);
    }
}

TEST(CPackedTest, PackedColumnReaderReadsAllRowGroups) {
    const int64_t num_rows = 400 * 1000;
    const std::string path = TestLocalPath + "packed_column_rows";
    std::shared_ptr<arrow::Schema> schema;
    ASSERT_NO_FATAL_FAILURE(WriteInt64File(path, num_rows, &schema));
    {
        auto file = milvus_storage::FileRowGroupReader::Make(
            milvus::segcore::GetDefaultArrowFileSystem(), path);
        ASSERT_TRUE(file.ok()) << file.status();
        ASSERT_GT((*file)->file_metadata()->num_row_groups(), 1);
    }

    CStorageConfig local{};
    local.storage_type = "local";
    local.root_path = "/";
    for (const CStorageConfig* config :
         {(const CStorageConfig*)nullptr, (const CStorageConfig*)&local}) {
        for (bool eager_prebuffer : {false, true}) {
            // A buffer of one byte takes one row group at a time.
            for (int64_t buffer_size : {1, 10 * 1024 * 1024}) {
                CPackedReader reader = nullptr;
                ASSERT_TRUE(CheckStatus(NewPackedColumnReader(path.c_str(),
                                                              config,
                                                              nullptr,
                                                              buffer_size,
                                                              eager_prebuffer,
                                                              &reader)));
                ASSERT_NO_FATAL_FAILURE(CheckInt64Rows(reader, 0, num_rows));
            }
        }
    }
}

// The footers of both files list both columns, but each file stores only one.
TEST(CPackedTest, PackedColumnReaderReadsSecondFileOfWrite) {
    arrow::FieldVector fields;
    arrow::ArrayVector columns;
    for (int64_t id : {100, 101}) {
        fields.push_back(arrow::field(
            std::to_string(id),
            arrow::int64(),
            false,
            arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                      {std::to_string(id)})));
        arrow::Int64Builder builder;
        ASSERT_TRUE(builder.AppendValues({id * 10, id * 10 + 1}).ok());
        columns.push_back(builder.Finish().ValueOrDie());
    }
    auto schema = arrow::schema(fields);
    std::vector<std::string> paths = {TestLocalPath + "packed_column_first",
                                      TestLocalPath + "packed_column_second"};
    std::vector<std::vector<int>> groups = {{0}, {1}};
    milvus_storage::StorageConfig storage_config;
    auto writer = milvus_storage::PackedRecordBatchWriter::Make(
        milvus::segcore::GetDefaultArrowFileSystem(),
        paths,
        schema,
        storage_config,
        groups,
        1 << 20,
        ::parquet::default_writer_properties());
    ASSERT_TRUE(writer.ok()) << writer.status();
    ASSERT_TRUE(
        (*writer)->Write(arrow::RecordBatch::Make(schema, 2, columns)).ok());
    ASSERT_TRUE((*writer)->Close().ok());

    for (int64_t i : {0, 1}) {
        CPackedReader reader = nullptr;
        ASSERT_TRUE(CheckStatus(NewPackedColumnReader(
            paths[i].c_str(), nullptr, nullptr, 1 << 20, false, &reader)));
        ASSERT_NO_FATAL_FAILURE(CheckInt64Rows(reader, 1000 + i * 10, 2));
    }
}

TEST(CPackedTest, PackedColumnReaderReportsBadFiles) {
    const auto missing = TestLocalPath + "packed_column_missing";
    const auto corrupt = TestLocalPath + "packed_column_corrupt";
    std::ofstream(corrupt) << "not a parquet file";
    for (const auto& [path, code] :
         {std::pair{missing, milvus::ErrorCode::ObjectNotExist},
          std::pair{corrupt, milvus::ErrorCode::DataFormatBroken}}) {
        CPackedReader reader = nullptr;
        auto status = NewPackedColumnReader(
            path.c_str(), nullptr, nullptr, 1 << 20, false, &reader);
        EXPECT_EQ(status.error_code, code);
        EXPECT_FALSE(CheckStatus(status));
        EXPECT_EQ(reader, nullptr);
    }
}

TEST_F(CPackedImportTest, EncryptedOpenReportsPluginFailure) {
    auto cipher = std::make_shared<testing::StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    auto dek = std::make_shared<ParquetFileKey>();
    CPluginContext writer_context{17, 23, "dGFyZ2V0"};
    CPluginContext reader_context{17, 45, "c291cmNl"};
    EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 23, "dGFyZ2V0"))
        .WillOnce(
            testing::Return(ImportCipher::EncryptorResult{dek, "target-edek"}));
    auto path = TestLocalPath + "key_failure";
    std::shared_ptr<arrow::Schema> written_schema;
    ASSERT_NO_FATAL_FAILURE(
        WriteInt64File(path, 3, &written_schema, &writer_context));
    EXPECT_CALL(*cipher,
                GetDecryptorForKeyset(17, 23, "c291cmNl", "target-edek"))
        .Times(testing::AtLeast(1))
        .WillRepeatedly(testing::Throw(std::runtime_error("KMS failure")));
    int open_error = 0;
    auto result =
        ReadImportFFIFile(path, written_schema, &reader_context, &open_error);
    ASSERT_FALSE(result.ok());
    EXPECT_EQ(open_error, milvus::StorageError);
    EXPECT_THAT(result.status().ToString(),
                testing::Not(testing::HasSubstr("KMS failure")));
}

TEST_F(CPackedImportTest, BoundKeysetAllowsDifferentCollectionButRejectsZone) {
    auto cipher = std::make_shared<testing::StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    auto bound_key = std::make_shared<ParquetFileKey>("bound-file-key");
    EXPECT_CALL(*cipher, GetDecryptorForKeyset(17, 23, "c291cmNl", "wrapped"))
        .Times(2)
        .WillRepeatedly(testing::Return(bound_key));
    EXPECT_CALL(*cipher, GetDecryptor(testing::_, testing::_, testing::_))
        .Times(0);

    // Backup import binds only the source zone (collection 0); snapshot copies
    // can bind the target collection. Both decrypt using the file's collection 23.
    for (int64_t reader_collection : {0, 45}) {
        CPluginContext reader_context{17, reader_collection, "c291cmNl"};
        auto properties = milvus::storage::GetReaderProperties(&reader_context);
        auto retriever =
            properties.file_decryption_properties()->key_retriever();
        EXPECT_EQ(retriever->GetKey(
                      milvus::storage::EncodeKeyMetadata(17, 23, "wrapped")),
                  "bound-file-key");
        try {
            retriever->GetKey(
                milvus::storage::EncodeKeyMetadata(18, 23, "wrapped"));
            FAIL() << "bound reader accepted a mismatched encryption zone";
        } catch (const ::parquet::ParquetStatusException& error) {
            auto segcore_error = milvus_storage::ToSegcoreError(error.status());
            EXPECT_EQ(segcore_error.get_error_code(),
                      milvus::ErrorCode::InvalidParameter);
            EXPECT_THAT(error.what(),
                        testing::HasSubstr("file encryption zone 18 does not "
                                           "match bound keyset zone 17"));
        }
    }
}

TEST_F(CPackedImportTest, ReportsReaderKeysetErrors) {
    std::string file = TestLocalPath + "rejected-reader.parquet";
    char* path = file.data();

    // NewPackedWriter rejects a target context without a cipher plugin or with an empty key.
    auto expect_writer_rejected = [&](CPluginContext* ctx,
                                      milvus::ErrorCode code) {
        ArrowSchema c_schema{};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        CPackedWriter writer = nullptr;
        auto status = NewPackedWriter(
            &c_schema, buffer_size, &path, 1, 0, splits, &writer, ctx);
        if (c_schema.release != nullptr) {
            c_schema.release(&c_schema);
        }
        EXPECT_EQ(status.error_code, code);
        EXPECT_FALSE(CheckStatus(status));
        EXPECT_EQ(writer, nullptr);
    };
    CPluginContext target{17, 45, "dGFyZ2V0"};
    expect_writer_rejected(&target, milvus::ErrorCode::Unsupported);

    auto cipher = std::make_shared<testing::StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    CPluginContext empty_target{17, 45, ""};
    expect_writer_rejected(&empty_target, milvus::ErrorCode::InvalidParameter);

    CPluginContext null_key{17, 0, nullptr};
    CPluginContext empty_key{17, 0, ""};
    for (auto* ctx : {&null_key, &empty_key}) {
        ArrowSchema c_schema{};
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        CPackedReader reader = nullptr;
        auto status =
            NewPackedReader(&path, 1, &c_schema, 1024, false, &reader, ctx);
        if (c_schema.release != nullptr) {
            c_schema.release(&c_schema);
        }
        EXPECT_EQ(status.error_code, milvus::ErrorCode::InvalidParameter);
        EXPECT_FALSE(CheckStatus(status));
        EXPECT_EQ(reader, nullptr);
    }

    CPluginContext bad_key{17, 0, "c291cmNl"};
    EXPECT_CALL(*cipher, GetDecryptorForKeyset(17, 23, bad_key.key, "wrapped"))
        .WillOnce(testing::Throw(std::runtime_error("private detail")))
        .WillOnce(testing::Return(nullptr))
        .WillOnce(testing::Throw(milvus::SegcoreError(
            milvus::StorageTransientError, "private detail")))
        .WillOnce(testing::Throw(std::system_error(
            std::make_error_code(std::errc::timed_out), "private detail")))
        .WillOnce(testing::Throw(std::bad_alloc()));
    auto retriever = milvus::storage::GetReaderProperties(&bad_key)
                         .file_decryption_properties()
                         ->key_retriever();
    auto meta = milvus::storage::EncodeKeyMetadata(17, 23, "wrapped");
    for (auto code : {milvus::StorageError,
                      milvus::StorageError,
                      milvus::StorageTransientError,
                      milvus::StorageTransientError,
                      milvus::MemAllocateFailed}) {
        try {
            retriever->GetKey(meta);
            FAIL() << "plugin failure did not reach Parquet";
        } catch (const ::parquet::ParquetStatusException& error) {
            EXPECT_EQ(
                milvus_storage::ToSegcoreError(error.status()).get_error_code(),
                code);
            EXPECT_THAT(error.what(),
                        testing::Not(testing::HasSubstr("private detail")));
        }
    }
}

TEST_F(CPackedImportTest, WriterPreservesPluginErrorCodeWithoutKeyMaterial) {
    auto cipher = std::make_shared<testing::StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    CPluginContext target{17, 23, "dGFyZ2V0"};
    EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 23, target.key))
        .WillOnce(testing::Throw(std::runtime_error("private detail")))
        .WillOnce(testing::Throw(milvus::SegcoreError(
            milvus::StorageTransientError, "private detail")))
        .WillOnce(testing::Throw(
            milvus::SegcoreError(milvus::Unsupported, "private detail")))
        .WillOnce(testing::Throw(
            ::parquet::ParquetStatusException(milvus_storage::MakeExtendError(
                milvus_storage::ExtendStatusCode::PackedInvalidArgs,
                "private detail"))))
        .WillOnce(testing::Throw(std::bad_alloc()));
    for (auto code : {milvus::StorageError,
                      milvus::StorageTransientError,
                      milvus::Unsupported,
                      milvus::InvalidParameter,
                      milvus::MemAllocateFailed}) {
        try {
            milvus::storage::GetWriterEncryptionParams(&target);
            FAIL() << "plugin failure did not reach writer";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code);
            EXPECT_THAT(error.what(),
                        testing::Not(testing::HasSubstr("private detail")));
        }
    }
}
