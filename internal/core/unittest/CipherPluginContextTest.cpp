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

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <arrow/util/base64.h>
#include <folly/ScopeGuard.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "clustering/analyze_c.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/ffi_internal/ffi_error_code.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "milvus-storage/transaction/transaction.h"
#include "indexbuilder/index_c.h"
#include "pb/clustering.pb.h"
#include "pb/index_cgo_msg.pb.h"
#include "segcore/SealedFieldLayout.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "storage/loon_ffi/ffi_reader_c.h"
#include "storage/loon_ffi/ffi_segment_c.h"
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

TEST(CipherPluginContextTest, SegmentWriterAndReaderFFIWithPluginContext) {
    struct StaticEncryptor : plugin::IEncryptor {
        explicit StaticEncryptor(std::string key) : key_(std::move(key)) {
        }
        std::string
        Encrypt(const std::string& p) const override {
            return p;
        }
        std::string
        Encrypt(std::string_view p) const override {
            return std::string(p);
        }
        std::string
        Encrypt(const void* data, size_t len) const override {
            return std::string(static_cast<const char*>(data), len);
        }
        std::string
        GetKey() const override {
            return key_;
        }
        std::string key_;
    };

    struct StaticDecryptor : plugin::IDecryptor {
        explicit StaticDecryptor(std::string key) : key_(std::move(key)) {
        }
        std::string
        Decrypt(const std::string& c) const override {
            return c;
        }
        std::string
        Decrypt(std::string_view c) const override {
            return std::string(c);
        }
        std::string
        Decrypt(const void* data, size_t len) const override {
            return std::string(static_cast<const char*>(data), len);
        }
        std::string
        GetKey() const override {
            return key_;
        }
        std::string key_;
    };

    struct RotatingCipherPlugin : plugin::ICipherPlugin {
        std::string
        getPluginName() const override {
            return "CipherPlugin";
        }
        void
        Update(int64_t, int64_t, const std::string&) override {
        }
        std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
        GetEncryptor(int64_t, int64_t) const override {
            return {nullptr, {}};
        }
        std::shared_ptr<plugin::IDecryptor>
        GetDecryptor(int64_t, int64_t, const std::string&) const override {
            return nullptr;
        }
        std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
        GetEncryptorForKeyset(int64_t ez_id,
                              int64_t collection_id,
                              const std::string& keyset) override {
            auto it = write_keys.find(keyset);
            if (ez_id != expected_ez || collection_id != expected_coll ||
                it == write_keys.end()) {
                return {nullptr, {}};
            }
            return {std::make_shared<StaticEncryptor>(it->second.first),
                    it->second.second};
        }
        std::shared_ptr<plugin::IDecryptor>
        GetDecryptorForKeyset(int64_t ez_id,
                              int64_t collection_id,
                              const std::string& keyset,
                              const std::string& edek) const override {
            if (fail_transient) {
                ThrowInfo(ErrorCode::StorageTransientError,
                          "kms temporarily unavailable");
            }
            if (ez_id != expected_ez || collection_id != expected_coll) {
                return nullptr;
            }
            auto ks_it = read_keys.find(keyset);
            if (ks_it == read_keys.end()) {
                return nullptr;
            }
            auto dek_it = ks_it->second.find(edek);
            if (dek_it == ks_it->second.end()) {
                return nullptr;
            }
            return std::make_shared<StaticDecryptor>(dek_it->second);
        }

        int64_t expected_ez = 17;
        int64_t expected_coll = 23;
        bool fail_transient = false;
        std::unordered_map<std::string, std::pair<std::string, std::string>>
            write_keys;
        std::unordered_map<std::string,
                           std::unordered_map<std::string, std::string>>
            read_keys;
    };

    auto restore = MakeCipherPluginGuard();
    auto cipher = std::make_shared<RotatingCipherPlugin>();
    const std::string dek1 = "0123456789abcdef";
    const std::string dek2 = "fedcba98765432100123456789abcdef";
    cipher->write_keys["ks1"] = {dek1, "edek1"};
    cipher->write_keys["ks2"] = {dek2, "edek2"};
    cipher->read_keys["ks1"] = {{"edek1", dek1}};
    // ks2 can read both old edek1 (for rewrite_mode) and new edek2.
    cipher->read_keys["ks2"] = {{"edek1", dek1}, {"edek2", dek2}};
    // ks2_only retires edek1 to prove rewritten LOBs use dek2.
    cipher->read_keys["ks2_only"] = {{"edek2", dek2}};
    PluginLoader::GetInstance().registerPluginForTest(cipher);

    const auto root = std::filesystem::temp_directory_path() /
                      ("milvus_ffi_seg_cmek_" + std::to_string(::getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    auto cleanup_dir =
        folly::makeGuard([&] { std::filesystem::remove_all(root); });

    auto make_loon_props = [&](const CPluginContext* enc_ctx) {
        std::vector<std::string> keys = {"fs.storage_type",
                                         "fs.root_path",
                                         "writer.policy",
                                         "writer.format"};
        std::vector<std::string> vals = {
            "local", root.string(), "single", "parquet"};
        if (enc_ctx != nullptr) {
            char* c_key = nullptr;
            char* c_meta = nullptr;
            auto st = GetEncParams(
                const_cast<CPluginContext*>(enc_ctx), &c_key, &c_meta);
            EXPECT_EQ(st.error_code, Success);
            keys.push_back("writer.enc.enable");
            vals.push_back("true");
            keys.push_back("writer.enc.key");
            vals.emplace_back(c_key);
            keys.push_back("writer.enc.meta");
            vals.emplace_back(c_meta);
            keys.push_back("writer.enc.algorithm");
            vals.push_back("AES_GCM_V1");
            free(c_key);
            free(c_meta);
        }
        std::vector<const char*> c_keys, c_vals;
        for (size_t i = 0; i < keys.size(); ++i) {
            c_keys.push_back(keys[i].c_str());
            c_vals.push_back(vals[i].c_str());
        }
        LoonProperties props{};
        auto res = loon_properties_create(
            c_keys.data(), c_vals.data(), c_keys.size(), &props);
        EXPECT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
        loon_ffi_free_result(&res);
        return props;
    };

    auto commit_output = [&](const std::string& seg_path,
                             const LoonProperties* props,
                             const LoonSegmentWriteOutput& out) -> int64_t {
        LoonTransactionHandle txn = 0;
        auto res = loon_transaction_open(seg_path.c_str(),
                                         props,
                                         -1,
                                         -1,
                                         LOON_TRANSACTION_RESOLVE_FAIL,
                                         1,
                                         &txn);
        EXPECT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
        loon_ffi_free_result(&res);
        res = loon_transaction_append_files(txn, out.column_groups);
        EXPECT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
        loon_ffi_free_result(&res);
        for (size_t i = 0; i < out.num_lob_files; ++i) {
            res = loon_transaction_add_lob_file(txn, &out.lob_files[i]);
            EXPECT_NE(loon_ffi_is_success(&res), 0)
                << loon_ffi_get_errmsg(&res);
            loon_ffi_free_result(&res);
        }
        int64_t ver = -1;
        res = loon_transaction_commit(txn, &ver, nullptr);
        EXPECT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
        loon_ffi_free_result(&res);
        loon_transaction_destroy(txn);
        return ver;
    };

    auto text_schema = arrow::schema({
        arrow::field("100",
                     arrow::int64(),
                     false,
                     arrow::key_value_metadata({"PARQUET:field_id"}, {"100"})),
        arrow::field("101",
                     arrow::utf8(),
                     false,
                     arrow::key_value_metadata({"PARQUET:field_id"}, {"101"})),
    });
    auto ref_schema = arrow::schema({
        arrow::field("100",
                     arrow::int64(),
                     false,
                     arrow::key_value_metadata({"PARQUET:field_id"}, {"100"})),
        arrow::field("101",
                     arrow::binary(),
                     false,
                     arrow::key_value_metadata({"PARQUET:field_id"}, {"101"})),
    });

    const std::string secret = "TOP_SECRET_LOB_PAYLOAD_MARKER_937";
    const std::string long_text = secret + std::string(128, 'A');
    arrow::Int64Builder pk_builder;
    arrow::StringBuilder txt_builder;
    ASSERT_TRUE(pk_builder.AppendValues({1, 2}).ok());
    ASSERT_TRUE(txt_builder.Append("inline").ok());
    ASSERT_TRUE(txt_builder.Append(long_text).ok());
    auto batch = arrow::RecordBatch::Make(
        text_schema,
        2,
        {pk_builder.Finish().ValueOrDie(), txt_builder.Finish().ValueOrDie()});

    const std::string lob_dir = "part/lobs/101";
    const std::string seg1 = "part/seg1";
    const std::string seg2 = "part/seg2";
    CPluginContext ctx1{17, 23, "ks1"};
    CPluginContext ctx2{17, 23, "ks2"};
    CPluginContext ctx2_only{17, 23, "ks2_only"};
    CPluginContext wrong_ez{99, 23, "ks1"};

    auto wprops1 = make_loon_props(&ctx1);
    auto wprops2 = make_loon_props(&ctx2);
    auto rprops = make_loon_props(nullptr);
    auto free_props = folly::makeGuard([&] {
        loon_properties_free(&wprops1);
        loon_properties_free(&wprops2);
        loon_properties_free(&rprops);
    });

    LoonLobColumnConfig lob_cfg{};
    lob_cfg.field_id = 101;
    lob_cfg.lob_base_path = lob_dir.c_str();
    lob_cfg.inline_threshold = 16;
    lob_cfg.max_lob_file_bytes = 1 << 20;
    lob_cfg.flush_threshold_bytes = 1 << 20;

    // 1. Write encrypted segment 1 via FFI bridge.
    LoonSegmentWriterConfig wcfg1{};
    wcfg1.segment_path = seg1.c_str();
    wcfg1.lob_columns = &lob_cfg;
    wcfg1.num_lob_columns = 1;
    ArrowSchema c_wschema1{};
    ASSERT_TRUE(arrow::ExportSchema(*text_schema, &c_wschema1).ok());
    CFFISegmentWriter writer1 = nullptr;
    auto res = NewFFISegmentWriterWithPluginContext(
        &c_wschema1, &wcfg1, &wprops1, &ctx1, &writer1);
    ASSERT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
    loon_ffi_free_result(&res);

    ArrowArray c_batch{};
    ASSERT_TRUE(arrow::ExportRecordBatch(*batch, &c_batch).ok());
    res = WriteFFISegmentWriter(writer1, &c_batch);
    ASSERT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
    loon_ffi_free_result(&res);
    res = FlushFFISegmentWriter(writer1);
    ASSERT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
    loon_ffi_free_result(&res);

    LoonSegmentWriteOutput out1{};
    res = CloseFFISegmentWriter(writer1, &out1);
    ASSERT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
    loon_ffi_free_result(&res);
    ASSERT_EQ(out1.num_lob_files, 1u);

    // Verify ciphertext on disk does not contain plaintext secret.
    {
        std::filesystem::path lob_path(out1.lob_files[0].path);
        if (!lob_path.is_absolute()) {
            lob_path = root / lob_path;
        }
        std::ifstream in(lob_path, std::ios::binary);
        ASSERT_TRUE(in.is_open()) << "failed to open LOB file: " << lob_path;
        std::string bytes((std::istreambuf_iterator<char>(in)),
                          std::istreambuf_iterator<char>());
        ASSERT_GT(bytes.size(), 0u);
        EXPECT_EQ(bytes.find(secret), std::string::npos);
    }

    const int64_t ver1 = commit_output(seg1, &wprops1, out1);
    loon_segment_write_output_free(&out1);
    loon_column_groups_destroy(out1.column_groups);
    DestroyFFISegmentWriter(writer1);

    // 2. Read segment 1 via OpenFFISegmentReader + ReadNextFFISegmentReader with ctx1.
    LoonSegmentReaderConfig rcfg{};
    rcfg.lob_columns = &lob_cfg;
    rcfg.num_lob_columns = 1;
    rcfg.read_buffer_size = 1024 * 1024;
    const char* cols[] = {"100", "101"};
    auto read_all_rows = [&](const std::string& seg,
                             int64_t ver,
                             const CPluginContext* ctx,
                             std::shared_ptr<arrow::RecordBatch>* out_batch,
                             int* out_err_code = nullptr,
                             bool fail_transient_on_read_next = false) -> bool {
        ArrowSchema c_rs{};
        EXPECT_TRUE(arrow::ExportSchema(*text_schema, &c_rs).ok());
        CFFISegmentReader reader = nullptr;
        auto r = OpenFFISegmentReader(
            seg.c_str(), ver, -1, &c_rs, cols, 2, &rcfg, &rprops, ctx, &reader);
        if (!loon_ffi_is_success(&r)) {
            if (out_err_code) {
                *out_err_code = r.err_code;
            }
            loon_ffi_free_result(&r);
            return false;
        }
        loon_ffi_free_result(&r);

        ArrowSchema c_out_schema{};
        r = GetFFISegmentReaderSchema(reader, &c_out_schema);
        if (!loon_ffi_is_success(&r)) {
            if (out_err_code) {
                *out_err_code = r.err_code;
            }
            loon_ffi_free_result(&r);
            CloseFFISegmentReader(reader);
            return false;
        }
        loon_ffi_free_result(&r);
        auto out_schema_res = arrow::ImportSchema(&c_out_schema);
        if (!out_schema_res.ok()) {
            CloseFFISegmentReader(reader);
            return false;
        }
        auto out_schema = std::move(out_schema_res).ValueOrDie();

        if (fail_transient_on_read_next) {
            cipher->fail_transient = true;
        }
        ArrowArray c_out_arr{};
        bool eof = false;
        r = ReadNextFFISegmentReader(reader, &c_out_arr, &eof);
        if (fail_transient_on_read_next) {
            cipher->fail_transient = false;
        }
        if (!loon_ffi_is_success(&r)) {
            if (out_err_code) {
                *out_err_code = r.err_code;
            }
            loon_ffi_free_result(&r);
            CloseFFISegmentReader(reader);
            return false;
        }
        loon_ffi_free_result(&r);
        CloseFFISegmentReader(reader);
        if (eof) {
            return false;
        }
        auto rb_res = arrow::ImportRecordBatch(&c_out_arr, out_schema);
        if (!rb_res.ok()) {
            return false;
        }
        *out_batch = std::move(rb_res).ValueOrDie();
        return *out_batch != nullptr;
    };

    std::shared_ptr<arrow::RecordBatch> got1;
    ASSERT_TRUE(read_all_rows(seg1, ver1, &ctx1, &got1));
    EXPECT_TRUE(got1->Equals(*batch));

    // Failure modes: missing context, wrong EZ, transient KMS on open & deferred ReadNext, missing plugin.
    std::shared_ptr<arrow::RecordBatch> unused;
    int err_code = 0;
    EXPECT_FALSE(read_all_rows(seg1, ver1, nullptr, &unused, &err_code));
    EXPECT_EQ(loon_ffi_is_retryable_errcode(err_code), 0);

    err_code = 0;
    EXPECT_FALSE(read_all_rows(seg1, ver1, &wrong_ez, &unused, &err_code));
    EXPECT_EQ(
        err_code,
        static_cast<int>(milvus_storage::ExtendStatusCode::PackedInvalidArgs));
    EXPECT_EQ(loon_ffi_is_retryable_errcode(err_code), 0);

    cipher->fail_transient = true;
    err_code = 0;
    EXPECT_FALSE(read_all_rows(seg1, ver1, &ctx1, &unused, &err_code));
    EXPECT_EQ(err_code, LOON_TRANSIENT_SERVICE);
    EXPECT_NE(loon_ffi_is_retryable_errcode(err_code), 0);
    cipher->fail_transient = false;

    // Main table opens cleanly, then KMS fails transiently during deferred LOB decode in ReadNext.
    err_code = 0;
    EXPECT_FALSE(read_all_rows(seg1, ver1, &ctx1, &unused, &err_code, true));
    EXPECT_EQ(err_code, LOON_TRANSIENT_SERVICE);
    EXPECT_NE(loon_ffi_is_retryable_errcode(err_code), 0);

    PluginLoader::GetInstance().unregisterPluginForTest("CipherPlugin");
    err_code = 0;
    EXPECT_FALSE(read_all_rows(seg1, ver1, &ctx1, &unused, &err_code));
    EXPECT_EQ(err_code, LOON_NOT_SUPPORT);
    PluginLoader::GetInstance().registerPluginForTest(cipher);

    // 3. Rewrite segment 1 -> segment 2 with key rotation via rewrite_mode.
    auto fs = milvus_storage::FilesystemCache::getInstance()
                  .get(std::make_shared<const milvus_storage::api::Properties>(
                           milvus_storage::api::Properties{
                               {PROPERTY_FS_STORAGE_TYPE, std::string("local")},
                               {PROPERTY_FS_ROOT_PATH, root.string()}}),
                       seg1)
                  .ValueOrDie();
    auto txn1 =
        milvus_storage::api::transaction::Transaction::Open(fs, seg1, ver1)
            .ValueOrDie();
    auto manifest1 = txn1->GetManifest().ValueOrDie();
    auto raw_reader = milvus_storage::api::Reader::create(
        std::make_shared<milvus_storage::api::ColumnGroups>(
            manifest1->columnGroups()),
        ref_schema,
        std::make_shared<std::vector<std::string>>(
            std::vector<std::string>{"100", "101"}),
        std::make_shared<const milvus_storage::api::Properties>(
            milvus_storage::api::Properties{
                {PROPERTY_FS_STORAGE_TYPE, std::string("local")},
                {PROPERTY_FS_ROOT_PATH, root.string()}}));
    auto kr1 = std::make_shared<KeyRetriever>(&ctx1);
    raw_reader->set_keyretriever(
        [kr1](const std::string& meta) { return kr1->GetKey(meta); });
    auto raw_rbr = raw_reader->get_record_batch_reader().ValueOrDie();
    std::shared_ptr<arrow::RecordBatch> raw_batch;
    ASSERT_TRUE(raw_rbr->ReadNext(&raw_batch).ok());
    ASSERT_NE(raw_batch, nullptr);

    LoonLobColumnConfig rewrite_lob_cfg = lob_cfg;
    rewrite_lob_cfg.rewrite_mode = true;
    LoonSegmentWriterConfig wcfg2{};
    wcfg2.segment_path = seg2.c_str();
    wcfg2.lob_columns = &rewrite_lob_cfg;
    wcfg2.num_lob_columns = 1;
    ArrowSchema c_wschema2{};
    ASSERT_TRUE(arrow::ExportSchema(*ref_schema, &c_wschema2).ok());
    CFFISegmentWriter writer2 = nullptr;
    res = NewFFISegmentWriterWithPluginContext(
        &c_wschema2, &wcfg2, &wprops2, &ctx2, &writer2);
    ASSERT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
    loon_ffi_free_result(&res);

    ArrowArray c_raw{};
    ASSERT_TRUE(arrow::ExportRecordBatch(*raw_batch, &c_raw).ok());
    res = WriteFFISegmentWriter(writer2, &c_raw);
    ASSERT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
    loon_ffi_free_result(&res);
    LoonSegmentWriteOutput out2{};
    res = CloseFFISegmentWriter(writer2, &out2);
    ASSERT_NE(loon_ffi_is_success(&res), 0) << loon_ffi_get_errmsg(&res);
    loon_ffi_free_result(&res);
    ASSERT_EQ(out2.num_lob_files, 1u);

    // Verify rewritten segment 2 LOB on disk is encrypted (no plaintext secret).
    {
        std::filesystem::path lob_path2(out2.lob_files[0].path);
        if (!lob_path2.is_absolute()) {
            lob_path2 = root / lob_path2;
        }
        std::ifstream in(lob_path2, std::ios::binary);
        ASSERT_TRUE(in.is_open())
            << "failed to open rewritten LOB file: " << lob_path2;
        std::string bytes((std::istreambuf_iterator<char>(in)),
                          std::istreambuf_iterator<char>());
        ASSERT_GT(bytes.size(), 0u);
        EXPECT_EQ(bytes.find(secret), std::string::npos);
    }

    const int64_t ver2 = commit_output(seg2, &wprops2, out2);
    loon_segment_write_output_free(&out2);
    loon_column_groups_destroy(out2.column_groups);
    DestroyFFISegmentWriter(writer2);

    // 4. Read rewritten segment 2 with ks2_only (edek1 retired!), and verify
    //    old key (ctx1) and missing key (nullptr) fail permanently.
    std::shared_ptr<arrow::RecordBatch> got2;
    ASSERT_TRUE(read_all_rows(seg2, ver2, &ctx2_only, &got2));
    EXPECT_TRUE(got2->Equals(*batch));

    err_code = 0;
    EXPECT_FALSE(read_all_rows(seg2, ver2, &ctx1, &unused, &err_code));
    EXPECT_EQ(loon_ffi_is_retryable_errcode(err_code), 0);

    err_code = 0;
    EXPECT_FALSE(read_all_rows(seg2, ver2, nullptr, &unused, &err_code));
    EXPECT_EQ(loon_ffi_is_retryable_errcode(err_code), 0);
}

}  // namespace
}  // namespace milvus::storage
