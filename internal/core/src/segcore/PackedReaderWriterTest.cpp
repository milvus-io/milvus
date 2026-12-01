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

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "storage/KeyRetriever.h"
#include "storage/loon_ffi/ffi_writer_c.h"
#include "storage/PluginLoader.h"
#include "milvus-storage/common/constants.h"
#include "segcore/packed_writer_c.h"
#include "segcore/packed_reader_c.h"
#include "segcore/arrow_fs_c.h"
#include <arrow/c/bridge.h>
#include <arrow/c/helpers.h>
#include <arrow/array.h>
#include <arrow/record_batch.h>
#include <arrow/array/builder_primitive.h>
#include "arrow/table_builder.h"
#include "arrow/type_fwd.h"
#include <arrow/util/key_value_metadata.h>
#include <new>
#include <numeric>
#include "test_utils/Constants.h"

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

    CColumnGroups cgs = NewCColumnGroups();
    int group[] = {0};
    AddCColumnGroup(cgs, group, 1);

    auto c_status = InitLocalArrowFileSystemSingleton(path);
    EXPECT_EQ(c_status.error_code, 0);
    CPackedWriter c_packed_writer = nullptr;
    c_status = NewPackedWriter(&c_write_schema,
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
        paths, 1, &c_read_schema, buffer_size, &c_packed_reader, nullptr);
    EXPECT_EQ(c_status.error_code, 0);
    EXPECT_NE(c_packed_reader, nullptr);

    c_status = CloseReader(c_packed_reader);
    EXPECT_EQ(c_status.error_code, 0);
    FreeCColumnGroups(cgs);
}

namespace {
namespace plugin = milvus::storage::plugin;
using EncryptorResult =
    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>;
using ::testing::AtLeast;
using ::testing::Return;
using ::testing::StrictMock;

class ImportCipher : public plugin::ICipherPlugin {
 public:
    std::string
    getPluginName() const override {
        return "CipherPlugin";
    }
    MOCK_METHOD(void,
                Update,
                (int64_t, int64_t, const std::string&),
                (override));
    MOCK_METHOD(EncryptorResult,
                GetEncryptor,
                (int64_t, int64_t),
                (const, override));
    MOCK_METHOD(std::shared_ptr<plugin::IDecryptor>,
                GetDecryptor,
                (int64_t, int64_t, const std::string&),
                (const, override));
    MOCK_METHOD(EncryptorResult,
                GetEncryptorForKeyset,
                (int64_t, int64_t, const std::string&),
                (override));
    MOCK_METHOD(std::shared_ptr<plugin::IDecryptor>,
                GetDecryptorForKeyset,
                (int64_t, int64_t, const std::string&, const std::string&),
                (const, override));
};

class ParquetFileKey : public plugin::IEncryptor, public plugin::IDecryptor {
 public:
    MOCK_METHOD(std::string, GetKey, (), (const, override));
    MOCK_METHOD(std::string, Encrypt, (const std::string&), (const, override));
    MOCK_METHOD(std::string, Encrypt, (std::string_view), (const, override));
    MOCK_METHOD(std::string, Encrypt, (const void*, size_t), (const, override));
    MOCK_METHOD(std::string, Decrypt, (const std::string&), (const, override));
    MOCK_METHOD(std::string, Decrypt, (std::string_view), (const, override));
    MOCK_METHOD(std::string, Decrypt, (const void*, size_t), (const, override));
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

class CPackedImportTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        ASSERT_TRUE(CheckStatus(
            InitLocalArrowFileSystemSingleton(TestLocalPath.data())));
        int column = 0;
        AddCColumnGroup(groups, &column, 1);
    }
    void
    TearDown() override {
        FreeCColumnGroups(groups);
        milvus::storage::PluginLoader::GetInstance().unregisterPluginForTest(
            "CipherPlugin");
    }

    void
    WriteAndClose(CPackedWriter writer, int64_t value) {
        arrow::Int64Builder builder;
        ASSERT_TRUE(builder.Append(value).ok());
        auto result = builder.Finish();
        ASSERT_TRUE(result.ok());
        ArrowSchema c_schema, c_field;
        ArrowArray c_array;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        ASSERT_TRUE(
            arrow::ExportArray(*result.ValueOrDie(), &c_array, &c_field).ok());
        ASSERT_TRUE(CheckStatus(
            WriteRecordBatch(writer, &c_array, &c_field, &c_schema)));
        ASSERT_TRUE(CheckStatus(CloseWriter(writer)));
    }

    void
    ReadImport(char* path, CPluginContext* source, int64_t expected) {
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        CPackedReader reader = nullptr;
        ASSERT_TRUE(CheckStatus(NewPackedReader(
            &path, 1, &c_schema, buffer_size, &reader, source)));
        ASSERT_NO_FATAL_FAILURE(ReadAndClose(reader, expected));
    }

    void
    ReadAndClose(CPackedReader reader, int64_t expected) {
        CArrowArray array = nullptr;
        CArrowSchema schema_out = nullptr;
        ASSERT_TRUE(CheckStatus(ReadNext(reader, &array, &schema_out)));
        std::unique_ptr<ArrowArray> c_array(static_cast<ArrowArray*>(array));
        std::unique_ptr<ArrowSchema> c_batch_schema(
            static_cast<ArrowSchema*>(schema_out));
        ASSERT_NE(c_array, nullptr);
        auto batch =
            arrow::ImportRecordBatch(c_array.get(), c_batch_schema.get());
        ASSERT_TRUE(batch.ok());
        ASSERT_EQ((*batch)->num_rows(), 1);
        EXPECT_EQ(
            std::static_pointer_cast<arrow::Int64Array>((*batch)->column(0))
                ->Value(0),
            expected);
        EXPECT_TRUE(CheckStatus(CloseReader(reader)));
    }

    static constexpr int64_t buffer_size = 1 << 20;
    CColumnGroups groups = NewCColumnGroups();
    std::shared_ptr<arrow::Schema> schema = arrow::schema(
        {arrow::field("int64",
                      arrow::int64(),
                      false,
                      arrow::key_value_metadata(
                          {milvus_storage::ARROW_FIELD_ID_KEY}, {"100"}))});
};

TEST_F(CPackedImportTest, EncryptedReaderRequiresImportCipher) {
    ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    std::string file_path = TestLocalPath + "missing-import-input";
    char* path = file_path.data();
    CPluginContext source{17, 23, "c291cmNl"};
    CPackedReader reader = nullptr;
    auto status = NewPackedReader(&path, 1, &c_schema, 1024, &reader, &source);
    ArrowSchemaRelease(&c_schema);
    EXPECT_EQ(status.error_code, milvus::ErrorCode::Unsupported);
    ASSERT_NE(status.error_msg, nullptr);
    EXPECT_NE(std::string(status.error_msg).find("cipher plugin"),
              std::string::npos);
    free(const_cast<char*>(status.error_msg));
    EXPECT_EQ(reader, nullptr);
}

TEST_F(CPackedImportTest, BoundKeysetAllowsDifferentCollectionButRejectsZone) {
    auto cipher = std::make_shared<StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    auto bound_key = std::make_shared<StrictMock<ParquetFileKey>>();
    EXPECT_CALL(*cipher, GetDecryptorForKeyset(17, 23, "c291cmNl", "wrapped"))
        .Times(2)
        .WillRepeatedly(Return(bound_key));
    EXPECT_CALL(*bound_key, GetKey())
        .Times(2)
        .WillRepeatedly(Return("bound-file-key"));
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
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(),
                      milvus::ErrorCode::InvalidParameter);
            EXPECT_THAT(error.what(),
                        testing::HasSubstr("file encryption zone 18 does not "
                                           "match bound keyset zone 17"));
        }
    }
}

TEST_F(CPackedImportTest, EncryptedWriterRequiresCipherAndKeyset) {
    std::string file = TestLocalPath + "rejected-target.parquet";
    char* path = file.data();
    auto expect_rejected = [&](CPluginContext* ctx, milvus::ErrorCode code) {
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        CPackedWriter writer = nullptr;
        auto status = NewPackedWriter(
            &c_schema, buffer_size, &path, 1, 0, groups, &writer, ctx);
        EXPECT_EQ(status.error_code, code);
        EXPECT_FALSE(CheckStatus(status));
        EXPECT_EQ(writer, nullptr);
    };

    CPluginContext target{17, 45, "dGFyZ2V0"};
    expect_rejected(&target, milvus::ErrorCode::Unsupported);

    auto cipher = std::make_shared<StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    CPluginContext empty_key{17, 45, ""};
    expect_rejected(&empty_key, milvus::ErrorCode::InvalidParameter);
}

TEST_F(CPackedImportTest, ReportsReaderKeysetErrors) {
    auto cipher = std::make_shared<StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    std::string file = TestLocalPath + "rejected-reader.parquet";
    char* path = file.data();

    CPluginContext null_key{17, 0, nullptr};
    CPluginContext empty_key{17, 0, ""};
    for (auto* ctx : {&null_key, &empty_key}) {
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        CPackedReader reader = nullptr;
        auto status = NewPackedReader(&path, 1, &c_schema, 1024, &reader, ctx);
        ArrowSchemaRelease(&c_schema);
        EXPECT_EQ(status.error_code, milvus::ErrorCode::InvalidParameter);
        EXPECT_FALSE(CheckStatus(status));
        EXPECT_EQ(reader, nullptr);
    }

    CPluginContext bad_key{17, 0, "c291cmNl"};
    EXPECT_CALL(*cipher, GetDecryptorForKeyset(17, 23, bad_key.key, "wrapped"))
        .WillOnce(::testing::Throw(std::runtime_error("invalid keyset")))
        .WillOnce(Return(nullptr));
    auto retriever = milvus::storage::GetReaderProperties(&bad_key)
                         .file_decryption_properties()
                         ->key_retriever();
    auto meta = milvus::storage::EncodeKeyMetadata(17, 23, "wrapped");
    EXPECT_THROW(retriever->GetKey(meta), std::runtime_error);
    EXPECT_THROW(retriever->GetKey(meta), milvus::SegcoreError);
}

TEST_F(CPackedImportTest, ReadsSourceFooterAndWritesWithTargetKeyset) {
    auto cipher = std::make_shared<StrictMock<ImportCipher>>();
    milvus::storage::PluginLoader::GetInstance().registerPluginForTest(cipher);
    auto source_key = std::make_shared<StrictMock<ParquetFileKey>>();
    auto target_key = std::make_shared<StrictMock<ParquetFileKey>>();
    EXPECT_CALL(*source_key, GetKey())
        .WillRepeatedly(Return(std::string(32, 'a')));
    EXPECT_CALL(*target_key, GetKey())
        .WillRepeatedly(Return(std::string(32, 'b')));
    const std::string source_edek = "wrapped-source-data-encryption-key";
    const std::string target_edek = "wrapped-target-data-encryption-key";
    CPluginContext source{17, 23, "c291cmNl"};
    CPluginContext target{17, 45, "dGFyZ2V0"};
    std::string source_file = TestLocalPath + "import-source.parquet";
    std::string target_file = TestLocalPath + "import-target.parquet";
    char* source_path = source_file.data();
    char* target_path = target_file.data();

    EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 23, "c291cmNl"))
        .WillOnce(Return(EncryptorResult{source_key, source_edek}));
    ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    CPackedWriter backup = nullptr;
    ASSERT_TRUE(CheckStatus(NewPackedWriter(
        &c_schema, buffer_size, &source_path, 1, 0, groups, &backup, &source)));
    ASSERT_NO_FATAL_FAILURE(WriteAndClose(backup, 11));

    EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 45, "dGFyZ2V0"))
        .Times(2)
        .WillRepeatedly(Return(EncryptorResult{target_key, target_edek}));
    char* key = nullptr;
    char* metadata = nullptr;
    ASSERT_TRUE(CheckStatus(GetEncParams(&target, &key, &metadata)));
    EXPECT_EQ(std::string(key), std::string(32, 'b'));
    EXPECT_EQ(std::string(metadata), "17_45_" + target_edek);
    free(key);
    free(metadata);
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    CPackedWriter writer = nullptr;
    ASSERT_TRUE(CheckStatus(NewPackedWriter(
        &c_schema, buffer_size, &target_path, 1, 0, groups, &writer, &target)));

    CPluginContext import_source{17, 0, "c291cmNl"};
    EXPECT_CALL(*cipher, GetDecryptorForKeyset(17, 23, "c291cmNl", source_edek))
        .Times(AtLeast(1))
        .WillRepeatedly(Return(source_key));
    ASSERT_NO_FATAL_FAILURE(ReadImport(source_path, &import_source, 11));

    // Same-zone snapshot copies may bind a different collection than the footer.
    CPluginContext snapshot_reader{17, 45, "c291cmNl"};
    ASSERT_NO_FATAL_FAILURE(ReadImport(source_path, &snapshot_reader, 11));

    CPluginContext wrong_zone{29, 45, "b3RoZXI="};
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    CPackedReader rejected_reader = nullptr;
    auto status = NewPackedReader(&source_path,
                                  1,
                                  &c_schema,
                                  buffer_size,
                                  &rejected_reader,
                                  &wrong_zone);
    EXPECT_EQ(status.error_code, milvus::ErrorCode::InvalidParameter);
    EXPECT_FALSE(CheckStatus(status));
    EXPECT_EQ(rejected_reader, nullptr);

    // Only an unbound reader may use the ordinary decryptor.
    EXPECT_CALL(*cipher, GetDecryptor(17, 23, source_edek))
        .Times(AtLeast(1))
        .WillRepeatedly(Return(source_key));
    ASSERT_NO_FATAL_FAILURE(ReadImport(source_path, nullptr, 11));

    ASSERT_NO_FATAL_FAILURE(WriteAndClose(writer, 22));
    EXPECT_CALL(*cipher, GetDecryptorForKeyset(17, 45, "dGFyZ2V0", target_edek))
        .Times(AtLeast(1))
        .WillRepeatedly(Return(target_key));
    ASSERT_NO_FATAL_FAILURE(ReadImport(target_path, &target, 22));
}
}  // namespace
