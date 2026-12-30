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

#include <arrow/api.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/util/base64.h>
#include <boost/filesystem/operations.hpp>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <parquet/arrow/writer.h>
#include <parquet/encryption/encryption.h>
#include <parquet/properties.h>

#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/Schema.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/VirtualPK.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/footer_bundle.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "milvus-storage/transaction/transaction.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/default_fs.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "test_utils/Constants.h"

using namespace milvus;
using namespace milvus::segcore;

namespace {

class FooterBundleTempDirGuard {
 public:
    FooterBundleTempDirGuard(std::shared_ptr<arrow::fs::FileSystem> fs,
                             std::string path)
        : fs_(std::move(fs)), path_(std::move(path)) {
    }

    ~FooterBundleTempDirGuard() {
        if (fs_ != nullptr && !path_.empty()) {
            (void)fs_->DeleteDir(path_);
        }
    }

 private:
    std::shared_ptr<arrow::fs::FileSystem> fs_;
    std::string path_;
};

std::string
UniqueFooterBundleTestPath(const std::string& prefix) {
    return (boost::filesystem::path(TestLocalPath) /
            boost::filesystem::unique_path(prefix + "_%%%%-%%%%-%%%%-%%%%"))
        .string();
}

std::vector<uint8_t>
ReadLocalFileBytes(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    EXPECT_TRUE(in.is_open()) << "failed to open " << path;
    return std::vector<uint8_t>(std::istreambuf_iterator<char>(in),
                                std::istreambuf_iterator<char>());
}

void
WriteLocalFileBytes(const std::string& path,
                    const std::vector<uint8_t>& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.is_open()) << "failed to write " << path;
    out.write(reinterpret_cast<const char*>(bytes.data()),
              static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(out.good());
}

// Overwrites ONLY the trailing [file_size - (footer_len + 8), file_size) bytes
// of a plaintext Parquet file while preserving exact file size and all data
// pages. Any reader that returns exact rows afterward physically proved it hit
// the footer bundle rather than reading the Parquet tail.
void
ZeroParquetFooterTail(const std::string& path) {
    auto bytes = ReadLocalFileBytes(path);
    ASSERT_GE(bytes.size(), 12u);
    ASSERT_EQ(std::string(reinterpret_cast<const char*>(bytes.data() +
                                                        bytes.size() - 4),
                          4),
              "PAR1");
    uint32_t footer_len = 0;
    std::memcpy(&footer_len, bytes.data() + bytes.size() - 8, sizeof(uint32_t));
    const size_t footer_size = static_cast<size_t>(footer_len) + 8;
    ASSERT_GT(footer_len, 0u);
    ASSERT_LT(footer_size, bytes.size() - 4);
    const size_t footer_start = bytes.size() - footer_size;
    std::fill(bytes.begin() + static_cast<std::ptrdiff_t>(footer_start),
              bytes.end(),
              uint8_t{0});
    WriteLocalFileBytes(path, bytes);
}

void
WriteExternalParquetFile(
    const std::shared_ptr<arrow::fs::FileSystem>& fs,
    const std::string& file_path,
    const std::vector<int64_t>& ids,
    const std::vector<std::string>& labels,
    std::shared_ptr<::parquet::FileEncryptionProperties> encryption = nullptr) {
    ASSERT_EQ(ids.size(), labels.size());
    arrow::Int64Builder id_builder;
    arrow::StringBuilder label_builder;
    for (size_t i = 0; i < ids.size(); ++i) {
        ASSERT_TRUE(id_builder.Append(ids[i]).ok());
        ASSERT_TRUE(label_builder.Append(labels[i]).ok());
    }
    auto id_arr = id_builder.Finish().ValueOrDie();
    auto label_arr = label_builder.Finish().ValueOrDie();
    auto arrow_schema = arrow::schema(
        {arrow::field("id", arrow::int64(), false),
         arrow::field("label", arrow::utf8(), false)});
    auto table = arrow::Table::Make(arrow_schema, {id_arr, label_arr});

    ASSERT_TRUE(
        fs->CreateDir(std::filesystem::path(file_path).parent_path().string())
            .ok());
    auto sink = fs->OpenOutputStream(file_path).ValueOrDie();
    ::parquet::WriterProperties::Builder writer_builder;
    if (encryption) {
        writer_builder.encryption(std::move(encryption));
    }
    ASSERT_TRUE(::parquet::arrow::WriteTable(
                    *table,
                    arrow::default_memory_pool(),
                    sink,
                    1024,
                    writer_builder.build(),
                    ::parquet::ArrowWriterProperties::Builder()
                        .store_schema()
                        ->build())
                    .ok());
    ASSERT_TRUE(sink->Close().ok());
}

std::pair<SchemaPtr, proto::schema::FieldSchema>
BuildExternalParquetSchema(const std::string& source_path) {
    proto::schema::CollectionSchema proto_schema;
    proto_schema.set_name("cpp_footer_bundle_ext");
    proto_schema.set_external_source(source_path);
    proto_schema.set_external_spec(R"({"format":"parquet"})");

    auto* pk = proto_schema.add_fields();
    pk->set_fieldid(100);
    pk->set_name(VIRTUAL_PK_FIELD_NAME);
    pk->set_data_type(proto::schema::DataType::Int64);
    pk->set_is_primary_key(true);

    auto* id_field = proto_schema.add_fields();
    id_field->set_fieldid(101);
    id_field->set_name("id");
    id_field->set_external_field("id");
    id_field->set_data_type(proto::schema::DataType::Int64);

    auto* label_field = proto_schema.add_fields();
    label_field->set_fieldid(102);
    label_field->set_name("label");
    label_field->set_external_field("label");
    label_field->set_data_type(proto::schema::DataType::VarChar);
    auto* max_len = label_field->add_type_params();
    max_len->set_key("max_length");
    max_len->set_value("1024");

    return {Schema::ParseFrom(proto_schema), *id_field};
}

std::string
MakeManifestPathJSON(const std::string& base_path, int64_t version) {
    return nlohmann::json({{"base_path", base_path}, {"ver", version}}).dump();
}

std::vector<int64_t>
ReadIdsFromChunkedSegment(const std::string& manifest_path,
                          const SchemaPtr& schema,
                          int64_t segment_id,
                          int64_t num_rows) {
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(segment_id);
    info.set_collectionid(1);
    info.set_partitionid(1);
    info.set_num_of_rows(num_rows);
    info.set_storageversion(STORAGE_V3);
    info.set_manifest_path(manifest_path);

    ChunkedSegmentSealedImpl segment(
        schema, nullptr, SegcoreConfig::default_config(), segment_id);
    segment.SetLoadInfo(info);
    milvus::tracer::TraceContext trace_ctx;
    segment.Load(trace_ctx, nullptr);

    std::vector<int64_t> offsets(static_cast<size_t>(num_rows));
    for (int64_t i = 0; i < num_rows; ++i) {
        offsets[static_cast<size_t>(i)] = i;
    }
    auto arr =
        segment.bulk_subscript(nullptr, FieldId(101), offsets.data(), num_rows);
    const auto& long_data = arr->scalars().long_data();
    return std::vector<int64_t>(long_data.data().begin(),
                                long_data.data().end());
}

std::vector<int64_t>
ReadIdsViaIndexManifestVisitor(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>& props,
    const proto::schema::FieldSchema& id_field_schema,
    int64_t segment_id) {
    storage::FieldDataMeta meta{1, 1, segment_id, 101, id_field_schema};
    std::vector<int64_t> out;
    storage::VisitFieldDataFromManifest(
        manifest_path,
        props,
        meta,
        DataType::INT64,
        1,
        DataType::NONE,
        std::nullopt,
        [&](FieldDataPtr field_data) {
            for (size_t i = 0; i < field_data->get_num_rows(); ++i) {
                out.push_back(
                    *static_cast<const int64_t*>(field_data->RawValue(i)));
            }
            return storage::VisitControl::Continue;
        });
    return out;
}

std::vector<int64_t>
ReadIdsViaScanReader(
    const std::string& base_path,
    int64_t version,
    const std::shared_ptr<const milvus_storage::api::Properties>& props) {
    auto fs = milvus_storage::FilesystemCache::getInstance()
                  .get(props, base_path)
                  .ValueOrDie();
    auto txn = milvus_storage::api::transaction::Transaction::Open(
                   fs, base_path, version)
                   .ValueOrDie();
    auto manifest = txn->GetManifest().ValueOrDie();
    auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>(
        manifest->columnGroups());
    auto arrow_schema =
        arrow::schema({arrow::field("id", arrow::int64(), false)});
    auto needed = std::make_shared<std::vector<std::string>>(
        std::vector<std::string>{"id"});
    auto reader =
        milvus_storage::api::Reader::create(cgs, arrow_schema, needed, props);
    auto batch_reader = reader->get_record_batch_reader().ValueOrDie();
    std::vector<int64_t> out;
    while (true) {
        std::shared_ptr<arrow::RecordBatch> batch;
        auto status = batch_reader->ReadNext(&batch);
        if (!status.ok()) {
            ThrowInfo(milvus::ErrorCode::UnexpectedError,
                      "scan read failed: {}",
                      status.ToString());
        }
        if (!batch) {
            break;
        }
        auto arr = std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
        for (int64_t i = 0; i < arr->length(); ++i) {
            out.push_back(arr->Value(i));
        }
    }
    return out;
}

}  // namespace

// Verifies F2 & F4 across C++ QueryNode (ChunkedSegmentSealedImpl), Index build
// (VisitFieldDataFromManifest), and Scan/Function reader (MakeScanProperties):
// - Positive hit proven via Parquet tail-zeroing;
// - reader.footer_bundle.enable=false completely bypasses bundle;
// - Missing bundle, corrupt bundle, and v10 (no-bundle) manifest degrade to
//   native tail read;
// - Real data-source errors surface rather than being swallowed.
TEST(ExternalFooterBundleTest,
     QueryNodeIndexAndScanReadersHitBundleAndDegradeCleanly) {
    auto fs = GetDefaultArrowFileSystem();
    const auto root = UniqueFooterBundleTestPath("cpp_footer_bundle_e2e");
    FooterBundleTempDirGuard guard(fs, root);
    ASSERT_TRUE(fs->CreateDir(root).ok());

    const std::string ext_file_0 = root + "/ext/part-0.parquet";
    const std::string ext_file_1 = root + "/ext/part-1.parquet";
    const std::vector<int64_t> ids0{10, 20, 30};
    const std::vector<int64_t> ids1{40, 50};
    const std::vector<int64_t> all_ids{10, 20, 30, 40, 50};
    WriteExternalParquetFile(fs, ext_file_0, ids0, {"a0", "a1", "a2"});
    WriteExternalParquetFile(fs, ext_file_1, ids1, {"b0", "b1"});
    const auto orig_bytes_0 = ReadLocalFileBytes(ext_file_0);
    const auto orig_bytes_1 = ReadLocalFileBytes(ext_file_1);

    const auto base_props =
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    ASSERT_NE(base_props, nullptr);
    auto [schema, id_field_schema] = BuildExternalParquetSchema(root + "/ext");

    // 1) Old-style manifest (write disabled -> no footer bundles).
    const std::string old_base = root + "/seg_old";
    {
        auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
        group->format = "parquet";
        group->columns = {"id", "label"};
        group->files.push_back({ext_file_0, 0, 3, {}});
        group->files.push_back({ext_file_1, 0, 2, {}});
        auto txn = milvus_storage::api::transaction::Transaction::Open(
                       fs, old_base)
                       .ValueOrDie();
        txn->AddColumnGroup(group);
        const auto ver = txn->Commit().ValueOrDie();
        const auto old_manifest = MakeManifestPathJSON(old_base, ver);
        EXPECT_EQ(
            ReadIdsFromChunkedSegment(old_manifest, schema, 4001, 5), all_ids);
        EXPECT_EQ(ReadIdsViaIndexManifestVisitor(
                      old_manifest, base_props, id_field_schema, 4001),
                  all_ids);
    }

    // 2) Bundled Manifest v11 with segment.footer_bundle.enable=true.
    const std::string bundled_base = root + "/seg_bundled";
    auto build_props =
        std::make_shared<milvus_storage::api::Properties>(*base_props);
    (*build_props)[PROPERTY_SEGMENT_FOOTER_BUNDLE_ENABLE] = true;

    milvus_storage::api::ColumnGroups groups;
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    group->format = "parquet";
    group->columns = {"id", "label"};
    group->files.push_back({ext_file_0, 0, 3, {}});
    group->files.push_back({ext_file_1, 0, 2, {}});
    groups.push_back(group);

    ASSERT_TRUE(milvus_storage::FooterBundleBuilder::BuildForColumnGroups(
                    bundled_base, groups, build_props)
                    .ok());
    ASSERT_FALSE(group->footer_bundles.empty())
        << "FooterBundleBuilder must emit at least one bundle shard";

    auto txn =
        milvus_storage::api::transaction::Transaction::Open(fs, bundled_base)
            .ValueOrDie();
    txn->AddColumnGroup(group);
    const auto bundled_ver = txn->Commit().ValueOrDie();
    const auto bundled_manifest =
        MakeManifestPathJSON(bundled_base, bundled_ver);

    // Record original bundle bytes on disk for corrupt/missing fallback tests.
    const std::string bundle_disk_path =
        bundled_base + "/_metadata/" +
        std::filesystem::path(group->footer_bundles[0].path)
            .filename()
            .string();
    const auto orig_bundle_bytes = ReadLocalFileBytes(bundle_disk_path);
    ASSERT_FALSE(orig_bundle_bytes.empty());

    // 3) POSITIVE BUNDLE HIT PROOF across QueryNode, Index, and Scan readers:
    // Zero ONLY the trailing footer bytes of both Parquet files!
    ZeroParquetFooterTail(ext_file_0);
    ZeroParquetFooterTail(ext_file_1);

    // QueryNode ChunkedSegmentSealedImpl MUST hit the bundle and return exact rows.
    EXPECT_EQ(
        ReadIdsFromChunkedSegment(bundled_manifest, schema, 4002, 5), all_ids);

    // Index build VisitFieldDataFromManifest MUST hit the bundle and return exact rows.
    EXPECT_EQ(ReadIdsViaIndexManifestVisitor(
                  bundled_manifest, base_props, id_field_schema, 4002),
              all_ids);

    // Scan / Function reader via MakeScanProperties MUST hit the bundle and return exact rows.
    auto scan_props = MakeScanProperties(base_props);
    EXPECT_EQ(ReadIdsViaScanReader(bundled_base, bundled_ver, scan_props),
              all_ids);

    // 4) KILL-SWITCH BYPASS: reader.footer_bundle.enable=false MUST bypass bundle
    // and fail on tail-zeroed Parquet files across both Index and Scan readers.
    auto disabled_props =
        std::make_shared<milvus_storage::api::Properties>(*base_props);
    (*disabled_props)[PROPERTY_READER_FOOTER_BUNDLE_ENABLE] = false;
    EXPECT_ANY_THROW(ReadIdsViaIndexManifestVisitor(
        bundled_manifest, disabled_props, id_field_schema, 4003));
    EXPECT_ANY_THROW(
        ReadIdsViaScanReader(bundled_base, bundled_ver, disabled_props));

    // Restore intact Parquet files: disabled switch MUST succeed via native tail read.
    WriteLocalFileBytes(ext_file_0, orig_bytes_0);
    WriteLocalFileBytes(ext_file_1, orig_bytes_1);
    EXPECT_EQ(ReadIdsViaIndexManifestVisitor(
                  bundled_manifest, disabled_props, id_field_schema, 4004),
              all_ids);
    EXPECT_EQ(ReadIdsViaScanReader(bundled_base, bundled_ver, disabled_props),
              all_ids);

    // 5) CORRUPT BUNDLE FALLBACK: corrupting bundle bytes degrades cleanly to native read.
    WriteLocalFileBytes(bundle_disk_path,
                        std::vector<uint8_t>(orig_bundle_bytes.size(), 0x5A));
    EXPECT_EQ(
        ReadIdsFromChunkedSegment(bundled_manifest, schema, 4005, 5), all_ids);
    EXPECT_EQ(ReadIdsViaIndexManifestVisitor(
                  bundled_manifest, base_props, id_field_schema, 4005),
              all_ids);

    // 6) MISSING BUNDLE FALLBACK: deleting bundle degrades cleanly to native read.
    ASSERT_TRUE(std::filesystem::remove(bundle_disk_path));
    EXPECT_EQ(
        ReadIdsFromChunkedSegment(bundled_manifest, schema, 4006, 5), all_ids);
    EXPECT_EQ(ReadIdsViaIndexManifestVisitor(
                  bundled_manifest, base_props, id_field_schema, 4006),
              all_ids);

    // 7) REAL DATA-SOURCE ERROR PROPAGATION: intact bundle + missing Parquet file MUST fail.
    WriteLocalFileBytes(bundle_disk_path, orig_bundle_bytes);
    ASSERT_TRUE(std::filesystem::remove(ext_file_1));
    EXPECT_ANY_THROW(
        ReadIdsFromChunkedSegment(bundled_manifest, schema, 4007, 5));
    EXPECT_ANY_THROW(ReadIdsViaIndexManifestVisitor(
        bundled_manifest, base_props, id_field_schema, 4007));
}

// Verifies F4 encrypted-file skip: in a mixed group containing a real AES-GCM
// encrypted Parquet file and a plaintext Parquet peer, FooterBundleBuilder skips
// the encrypted file and bundles the plaintext peer. Reading with a key_retriever
// hits the bundle for the plaintext peer (proven via tail-zeroing) and decrypts
// the encrypted file natively.
TEST(ExternalFooterBundleTest,
     EncryptedParquetFileSkippedWhilePlaintextPeerHitsBundle) {
    auto fs = GetDefaultArrowFileSystem();
    const auto root = UniqueFooterBundleTestPath("cpp_footer_bundle_enc");
    FooterBundleTempDirGuard guard(fs, root);
    ASSERT_TRUE(fs->CreateDir(root).ok());

    const std::string plain_file = root + "/ext/plain.parquet";
    const std::string enc_file = root + "/ext/encrypted.parquet";
    const std::string raw_aes_key = "0123456789abcdef";  // 16-byte AES-128 key
    const std::string b64_aes_key = arrow::util::base64_encode(raw_aes_key);

    ::parquet::FileEncryptionProperties::Builder enc_builder(raw_aes_key);
    enc_builder.footer_key_metadata("k1");
    WriteExternalParquetFile(fs, plain_file, {1, 2}, {"p0", "p1"});
    WriteExternalParquetFile(
        fs, enc_file, {3, 4}, {"e0", "e1"}, enc_builder.build());

    const auto base_props =
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    ASSERT_NE(base_props, nullptr);
    auto build_props =
        std::make_shared<milvus_storage::api::Properties>(*base_props);
    (*build_props)[PROPERTY_SEGMENT_FOOTER_BUNDLE_ENABLE] = true;

    const std::string seg_base = root + "/seg_mixed";
    milvus_storage::api::ColumnGroups groups;
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    group->format = "parquet";
    group->columns = {"id", "label"};
    group->files.push_back({plain_file, 0, 2, {}});
    group->files.push_back({enc_file, 0, 2, {}});
    groups.push_back(group);

    ASSERT_TRUE(milvus_storage::FooterBundleBuilder::BuildForColumnGroups(
                    seg_base, groups, build_props)
                    .ok());
    ASSERT_FALSE(group->footer_bundles.empty())
        << "plaintext peer must still be bundled when an encrypted file is skipped";

    // Zero ONLY the plaintext file's tail footer; encrypted file stays intact.
    ZeroParquetFooterTail(plain_file);

    auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>(groups);
    auto arrow_schema =
        arrow::schema({arrow::field("id", arrow::int64(), false)});
    auto needed = std::make_shared<std::vector<std::string>>(
        std::vector<std::string>{"id"});
    auto reader = milvus_storage::api::Reader::create(
        cgs, arrow_schema, needed, base_props);
    reader->set_keyretriever(
        [b64_aes_key](const std::string& meta) -> std::string {
            return meta == "k1" ? b64_aes_key : std::string();
        });

    auto batch_reader = reader->get_record_batch_reader().ValueOrDie();
    std::vector<int64_t> got_ids;
    while (true) {
        std::shared_ptr<arrow::RecordBatch> batch;
        ASSERT_TRUE(batch_reader->ReadNext(&batch).ok());
        if (!batch) {
            break;
        }
        auto arr = std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
        for (int64_t i = 0; i < arr->length(); ++i) {
            got_ids.push_back(arr->Value(i));
        }
    }
    EXPECT_EQ(got_ids, (std::vector<int64_t>{1, 2, 3, 4}));
}
