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

#include <arrow/util/base64.h>
#include <folly/ScopeGuard.h>

#include <cstdlib>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "clustering/analyze_c.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "milvus-storage/reader.h"
#include "indexbuilder/index_c.h"
#include "pb/clustering.pb.h"
#include "pb/index_cgo_msg.pb.h"
#include "segcore/SealedFieldLayout.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "storage/loon_ffi/ffi_reader_c.h"
#include "storage/loon_ffi/ffi_writer_c.h"
#include "storage/storage_c.h"
#include "test_utils/Constants.h"

namespace milvus::storage {
namespace {

class KeyOnlyEncryptor : public plugin::IEncryptor {
 public:
    MOCK_METHOD(std::string, Encrypt, (const std::string&), (const, override));
    MOCK_METHOD(std::string, Encrypt, (std::string_view), (const, override));
    MOCK_METHOD(std::string, Encrypt, (const void*, size_t), (const, override));
    MOCK_METHOD(std::string, GetKey, (), (const, override));
};

class RecordingCipherPlugin : public plugin::ICipherPlugin {
 public:
    std::string
    getPluginName() const override {
        return "CipherPlugin";
    }

    void
    Update(int64_t ez_id,
           int64_t collection_id,
           const std::string& key) override {
        update_count++;
        updated_ez_id = ez_id;
        updated_collection_id = collection_id;
        updated_key = key;
    }

    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptor(int64_t, int64_t) const override {
        return {encryptor, "fixture-edek"};
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptor(int64_t, int64_t, const std::string&) const override {
        return nullptr;
    }

    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptorForKeyset(int64_t ez_id,
                          int64_t collection_id,
                          const std::string& key) override {
        keyset_encryptor_count++;
        keyset_ez_id = ez_id;
        keyset_collection_id = collection_id;
        keyset_key = key;
        return {encryptor, "fixture-edek"};
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptorForKeyset(int64_t,
                          int64_t,
                          const std::string&,
                          const std::string&) const override {
        return nullptr;
    }

    int update_count = 0;
    int64_t updated_ez_id = 0;
    int64_t updated_collection_id = 0;
    std::string updated_key;
    int keyset_encryptor_count = 0;
    int64_t keyset_ez_id = 0;
    int64_t keyset_collection_id = 0;
    std::string keyset_key;
    std::shared_ptr<plugin::IEncryptor> encryptor;
};

class ImportCipherPlugin : public RecordingCipherPlugin {
 public:
    using EncryptorResult =
        std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>;
    MOCK_METHOD(void,
                Update,
                (int64_t, int64_t, const std::string&),
                (override));
    MOCK_METHOD(EncryptorResult,
                GetEncryptorForKeyset,
                (int64_t, int64_t, const std::string&),
                (override));
    MOCK_METHOD(std::shared_ptr<plugin::IDecryptor>,
                GetDecryptorForKeyset,
                (int64_t, int64_t, const std::string&, const std::string&),
                (const, override));
};

auto
MakeCipherPluginGuard() {
    auto& loader = PluginLoader::GetInstance();
    auto previous = loader.getCipherPlugin();
    return folly::makeGuard([&loader, previous = std::move(previous)] {
        loader.unregisterPluginForTest("CipherPlugin");
        if (previous) {
            loader.registerPluginForTest(previous);
        }
    });
}

void
ExpectMissingCipherPlugin(CStatus status) {
    ASSERT_NE(status.error_code, Success);
    ASSERT_NE(status.error_msg, nullptr);
    EXPECT_NE(std::string(status.error_msg).find("failed to get cipher plugin"),
              std::string::npos);
    free(const_cast<char*>(status.error_msg));
}

std::string
BuildIndexInfoWithPluginContext() {
    proto::indexcgo::BuildIndexInfo build_index_info;
    build_index_info.mutable_field_schema()->set_data_type(
        proto::schema::DataType::Int64);
    auto index_type = build_index_info.add_index_params();
    index_type->set_key("index_type");
    index_type->set_value("STL_SORT");

    auto storage_config = build_index_info.mutable_storage_config();
    storage_config->set_root_path(TestLocalPath);
    storage_config->set_storage_type("local");

    auto plugin_context = build_index_info.mutable_storage_plugin_context();
    plugin_context->set_encryption_zone_id(17);
    plugin_context->set_collection_id(23);
    plugin_context->set_encryption_key("unsafe-key");
    return build_index_info.SerializeAsString();
}

class MockManifestReader : public milvus_storage::api::Reader {
 public:
    using Columns = std::shared_ptr<std::vector<std::string>>;
    using KeyCallback = std::function<std::string(const std::string&)>;

    MOCK_METHOD(std::shared_ptr<milvus_storage::api::ColumnGroups>,
                get_column_groups,
                (),
                (const, override));
    MOCK_METHOD(arrow::Result<std::shared_ptr<arrow::RecordBatchReader>>,
                get_record_batch_reader,
                (const std::string&, folly::Executor::KeepAlive<>, size_t),
                (const, override));
    MOCK_METHOD(
        arrow::Result<std::unique_ptr<milvus_storage::api::ChunkReader>>,
        get_chunk_reader,
        (int64_t, const Columns&),
        (const, override));
    MOCK_METHOD(arrow::Result<std::shared_ptr<arrow::Table>>,
                take,
                (const std::vector<int64_t>&, size_t, const Columns&),
                (override));
    MOCK_METHOD(void, set_keyretriever, (const KeyCallback&), (override));
};

TEST(CipherPluginContextTest, ManifestKeyRetrieverFollowsCollectionSchema) {
    auto restore = MakeCipherPluginGuard();
    auto& loader = PluginLoader::GetInstance();
    loader.registerPluginForTest(std::make_shared<RecordingCipherPlugin>());

    proto::schema::CollectionSchema schema_proto;
    auto* pk = schema_proto.add_fields();
    pk->set_fieldid(100);
    pk->set_name("pk");
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);

    auto check = [&](bool expected) {
        SCOPED_TRACE(schema_proto.external_spec());
        auto schema = Schema::ParseFrom(schema_proto);
        segcore::SealedFieldLayout fields(schema, segcore::LoadScope({100}));
        testing::StrictMock<MockManifestReader> reader;
        EXPECT_CALL(reader,
                    set_keyretriever(testing::Truly(
                        [](const MockManifestReader::KeyCallback& callback) {
                            return static_cast<bool>(callback);
                        })))
            .Times(expected ? 1 : 0);
        const bool needed = fields.NeedsManifestKeyRetriever();
        EXPECT_EQ(static_cast<bool>(MakeManifestKeyRetriever(needed)),
                  expected);
        SetManifestKeyRetriever(reader, needed);
    };

    check(false);
    schema_proto.set_external_source("s3://bucket/data");
    schema_proto.set_external_spec(R"({"format":"parquet"})");
    check(false);
    schema_proto.set_external_spec(R"({"format":"milvus-table"})");
    check(true);

    schema_proto.clear_external_source();
    schema_proto.clear_external_spec();
    auto* zone = schema_proto.add_properties();
    zone->set_key("cipher.ezID");
    zone->set_value("17");
    check(true);
    schema_proto.set_external_source("s3://bucket/data");
    schema_proto.set_external_spec(R"({"format":"parquet"})");
    check(true);
    loader.unregisterPluginForTest("CipherPlugin");
    check(false);
}

TEST(CipherPluginContextTest, EncryptionZoneSurvivesSchemaProjectionAndCopy) {
    Schema source{};
    auto pk = source.AddDebugField("pk", DataType::INT64);
    source.set_primary_field_id(pk);
    auto proto = source.ToProto();
    auto* zone = proto.add_properties();
    zone->set_key("cipher.ezID");
    zone->set_value("17");
    auto schema = Schema::ParseFrom(proto);
    schema->set_schema_version(1);
    segcore::SealedFieldLayout fields(schema, segcore::LoadScope({pk.get()}));
    auto projected = fields.MakePhysicalSchema();
    EXPECT_TRUE(projected->has_encryption_zone());
    Schema copied(*projected);
    EXPECT_TRUE(copied.has_encryption_zone());
    source = copied;
    EXPECT_TRUE(source.has_encryption_zone());
}

TEST(CipherPluginContextTest, AnalyzeUsesContextWhenPresent) {
    proto::clustering::AnalyzeInfo analyze_info;
    analyze_info.mutable_field_schema()->set_data_type(
        proto::schema::DataType::Int64);
    auto storage_config = analyze_info.mutable_storage_config();
    storage_config->set_root_path(TestLocalPath);
    storage_config->set_storage_type("local");
    auto serialized = analyze_info.SerializeAsString();

    CAnalyze analyze = nullptr;
    auto status = Analyze(&analyze,
                          reinterpret_cast<const uint8_t*>(serialized.data()),
                          serialized.size(),
                          nullptr);
    ASSERT_NE(status.error_code, Success);
    ASSERT_NE(status.error_msg, nullptr);
    EXPECT_NE(std::string(status.error_msg).find("invalid data type"),
              std::string::npos);
    free(const_cast<char*>(status.error_msg));

    CPluginContext plugin_context{17, 23, "unsafe-key"};
    status = Analyze(&analyze,
                     reinterpret_cast<const uint8_t*>(serialized.data()),
                     serialized.size(),
                     &plugin_context);
    ExpectMissingCipherPlugin(status);
    EXPECT_EQ(analyze, nullptr);
}

TEST(CipherPluginContextTest, IndexApisUseContextWhenPresent) {
    auto serialized = BuildIndexInfoWithPluginContext();
    auto data = reinterpret_cast<const uint8_t*>(serialized.data());

    CIndex index = nullptr;
    ExpectMissingCipherPlugin(CreateIndex(&index, data, serialized.size()));
    EXPECT_EQ(index, nullptr);

    std::unique_ptr<::ProtoLayout, decltype(&ReleaseProtoLayout)> result(
        CreateProtoLayout(), ReleaseProtoLayout);
    ASSERT_NE(result, nullptr);
    ExpectMissingCipherPlugin(
        BuildJsonKeyIndex(result.get(), data, serialized.size()));
    EXPECT_EQ(result->blob, nullptr);
    EXPECT_EQ(result->size, 0);
}

TEST(CipherPluginContextTest, RegistersPluginAndReturnsOnlyIdentifiers) {
    constexpr int64_t ez_id = 17;
    constexpr int64_t collection_id = 23;
    char key[] = "unsafe-key";

    auto cipher_plugin = std::make_shared<RecordingCipherPlugin>();
    auto context = PluginLoader::GetInstance().registerCipherPluginContext(
        ez_id, collection_id, std::string(key), cipher_plugin);

    key[0] = 'X';
    EXPECT_EQ(cipher_plugin->update_count, 1);
    EXPECT_EQ(cipher_plugin->updated_ez_id, ez_id);
    EXPECT_EQ(cipher_plugin->updated_collection_id, collection_id);
    EXPECT_EQ(cipher_plugin->updated_key, "unsafe-key");

    ASSERT_NE(context, nullptr);
    EXPECT_EQ(context->ez_id, ez_id);
    EXPECT_EQ(context->collection_id, collection_id);
    EXPECT_EQ(context->key, nullptr);
}

TEST(CipherPluginContextTest, RejectsMissingCipherPlugin) {
    EXPECT_ANY_THROW(PluginLoader::GetInstance().registerCipherPluginContext(
        17, 23, "unsafe-key", std::shared_ptr<plugin::ICipherPlugin>()));
}

TEST(CipherPluginContextTest, WriterPreservesBinaryKeysAcrossStringBoundary) {
    auto restore = MakeCipherPluginGuard();
    auto cipher = std::make_shared<RecordingCipherPlugin>();
    PluginLoader::GetInstance().registerPluginForTest(cipher);

    // A NUL at 16 or 24 used to silently select a shorter valid AES key.
    for (size_t nul_position : {0, 16, 24, 31}) {
        SCOPED_TRACE(nul_position);
        std::string key(32, 'k');
        key[nul_position] = '\0';
        auto encryptor =
            std::make_shared<testing::StrictMock<KeyOnlyEncryptor>>();
        cipher->encryptor = encryptor;
        EXPECT_CALL(*encryptor, GetKey()).WillOnce(testing::Return(key));

        CPluginContext context{17, 23, "ez-key"};
        auto previous_keyset_calls = cipher->keyset_encryptor_count;
        char* encoded_key = nullptr;
        char* metadata = nullptr;
        auto status = GetEncParams(&context, &encoded_key, &metadata);
        auto cleanup = folly::makeGuard([&] {
            free(encoded_key);
            free(metadata);
            if (status.error_code != Success) {
                free(const_cast<char*>(status.error_msg));
            }
        });
        ASSERT_EQ(status.error_code, Success);
        ASSERT_NE(encoded_key, nullptr);
        ASSERT_NE(metadata, nullptr);
        EXPECT_EQ(arrow::util::base64_decode(encoded_key), key);
        EXPECT_STREQ(metadata, "17_23_fixture-edek");
        EXPECT_EQ(cipher->keyset_encryptor_count, previous_keyset_calls + 1);
        EXPECT_EQ(cipher->keyset_ez_id, 17);
        EXPECT_EQ(cipher->keyset_collection_id, 23);
        EXPECT_EQ(cipher->keyset_key, "ez-key");
        EXPECT_EQ(cipher->update_count, 0);
    }
}

TEST(CipherPluginContextTest, ImportWriterRejectsUnusableEncryptionParameters) {
    auto restore = MakeCipherPluginGuard();
    auto& loader = PluginLoader::GetInstance();
    loader.unregisterPluginForTest("CipherPlugin");

    CPluginContext context{17, 23, "a2V5"};
    char* key = nullptr;
    char* metadata = nullptr;
    auto expect_err = [&](CPluginContext* ctx, ErrorCode code) {
        auto status = GetEncParams(ctx, &key, &metadata);
        EXPECT_EQ(status.error_code, code);
        free(const_cast<char*>(status.error_msg));
        EXPECT_EQ(key, nullptr);
        EXPECT_EQ(metadata, nullptr);
    };

    expect_err(&context, ErrorCode::Unsupported);
    CPluginContext null_key{17, 23, nullptr};
    CPluginContext empty_key{17, 23, ""};
    for (auto* invalid :
         {static_cast<CPluginContext*>(nullptr), &null_key, &empty_key}) {
        expect_err(invalid, ErrorCode::InvalidParameter);
    }

    auto cipher = std::make_shared<testing::StrictMock<ImportCipherPlugin>>();
    loader.registerPluginForTest(cipher);
    auto encryptor = std::make_shared<testing::StrictMock<KeyOnlyEncryptor>>();
    for (const auto& [handle, dek, edek] :
         std::vector<std::tuple<bool, std::string, std::string>>{
             {false, "", "edek"},
             {true, "short", "edek"},
             {true, std::string(32, 'k'), ""},
             {true,
              std::string(32, 'k'),
              std::string("unsafe\0metadata", 15)}}) {
        EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 23, "a2V5"))
            .WillOnce(testing::Return(ImportCipherPlugin::EncryptorResult{
                handle ? encryptor : nullptr, edek}));
        if (handle) {
            EXPECT_CALL(*encryptor, GetKey()).WillOnce(testing::Return(dek));
        }
        expect_err(&context, ErrorCode::InvalidParameter);
    }

    EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 23, "a2V5"))
        .WillOnce(testing::Throw(SegcoreError(
            ErrorCode::Unsupported, "writer keysets are unsupported")));
    expect_err(&context, ErrorCode::Unsupported);

    std::string binary_dek(32, '\0');
    EXPECT_CALL(*cipher, GetEncryptorForKeyset(17, 23, "a2V5"))
        .WillOnce(testing::Return(
            ImportCipherPlugin::EncryptorResult{encryptor, "target-edek"}));
    EXPECT_CALL(*encryptor, GetKey()).WillOnce(testing::Return(binary_dek));
    auto status = GetEncParams(&context, &key, &metadata);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    auto cleanup = folly::makeGuard([&] {
        free(key);
        free(metadata);
    });
    EXPECT_EQ(arrow::util::base64_decode(key), binary_dek);
    EXPECT_STREQ(metadata, "17_23_target-edek");
    EXPECT_EQ(cipher->update_count, 0);
}

TEST(CipherPluginContextTest, PluginContextUpdateExceptionsReturnStatus) {
    auto restore = MakeCipherPluginGuard();
    for (CPluginContext invalid :
         {CPluginContext{17, 23, nullptr}, CPluginContext{17, 23, ""}}) {
        auto status = PutOrRefPluginContext(invalid);
        EXPECT_EQ(status.error_code, ErrorCode::InvalidParameter);
        free(const_cast<char*>(status.error_msg));
    }

    auto cipher = std::make_shared<testing::StrictMock<ImportCipherPlugin>>();
    PluginLoader::GetInstance().registerPluginForTest(cipher);
    CPluginContext context{17, 23, "dGFyZ2V0"};

    EXPECT_CALL(*cipher, Update(17, 23, context.key))
        .WillOnce(testing::Throw(SegcoreError(ErrorCode::InvalidParameter,
                                              "invalid plugin context")));
    auto status = PutOrRefPluginContext(context);
    EXPECT_EQ(status.error_code, ErrorCode::InvalidParameter);
    free(const_cast<char*>(status.error_msg));

    EXPECT_CALL(*cipher, Update(17, 23, ""))
        .WillOnce(testing::Throw(std::runtime_error("unref failed")));
    status = UnRefPluginContext(context);
    EXPECT_EQ(status.error_code, ErrorCode::UnexpectedError);
    free(const_cast<char*>(status.error_msg));
}

}  // namespace
}  // namespace milvus::storage
