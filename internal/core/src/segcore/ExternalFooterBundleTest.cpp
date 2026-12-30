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
#include <arrow/c/bridge.h>
#include <arrow/filesystem/filesystem.h>
#include <boost/filesystem/operations.hpp>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <parquet/arrow/writer.h>
#include <parquet/encryption/encryption.h>
#include <parquet/properties.h>

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <initializer_list>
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
#include "indexbuilder/IndexBuildCapiAdapter.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/footer_bundle.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "milvus-storage/transaction/transaction.h"
#include "pb/index_cgo_msg.pb.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/default_fs.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/ffi_reader_c.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "storage/storage_c.h"
#include "test_utils/Constants.h"

using namespace milvus;
using namespace milvus::segcore;

namespace {

constexpr const char* kValidExternalSource = "s3://test-bucket/data";
constexpr const char* kParquetExternalSpec = R"({"format":"parquet"})";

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
// of a plaintext Parquet file while preserving exact file size and data pages.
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

// Corrupts column-chunk data pages while leaving the Parquet footer intact.
void
CorruptParquetDataPages(const std::string& path) {
    auto bytes = ReadLocalFileBytes(path);
    ASSERT_GE(bytes.size(), 12u);
    uint32_t footer_len = 0;
    std::memcpy(&footer_len, bytes.data() + bytes.size() - 8, sizeof(uint32_t));
    const size_t footer_start = bytes.size() - (static_cast<size_t>(footer_len) + 8);
    ASSERT_GT(footer_start, 4u);
    for (size_t i = 4; i < footer_start; ++i) {
        bytes[i] ^= 0xFF;
    }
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
    auto id_res = id_builder.Finish();
    ASSERT_TRUE(id_res.ok()) << id_res.status().ToString();
    auto label_res = label_builder.Finish();
    ASSERT_TRUE(label_res.ok()) << label_res.status().ToString();
    auto arrow_schema = arrow::schema(
        {arrow::field("id", arrow::int64(), false),
         arrow::field("label", arrow::utf8(), false)});
    auto table = arrow::Table::Make(arrow_schema, {*id_res, *label_res});

    ASSERT_TRUE(
        fs->CreateDir(std::filesystem::path(file_path).parent_path().string())
            .ok());
    auto sink_res = fs->OpenOutputStream(file_path);
    ASSERT_TRUE(sink_res.ok()) << sink_res.status().ToString();
    auto sink = *sink_res;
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
BuildExternalParquetSchema(const std::string& source_uri) {
    proto::schema::CollectionSchema proto_schema;
    proto_schema.set_name("cpp_footer_bundle_ext");
    proto_schema.set_external_source(source_uri);
    proto_schema.set_external_spec(kParquetExternalSpec);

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

// QueryNode reader through ChunkedSegmentSealedImpl::Load.
arrow::Result<std::vector<int64_t>>
ReadIdsFromChunkedSegment(const std::string& manifest_path,
                          const SchemaPtr& schema,
                          int64_t segment_id,
                          int64_t num_rows) {
    const char* stage = "segment_load";
    try {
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

        stage = "bulk_subscript";
        std::vector<int64_t> offsets(static_cast<size_t>(num_rows));
        for (int64_t i = 0; i < num_rows; ++i) {
            offsets[static_cast<size_t>(i)] = i;
        }
        auto arr = segment.bulk_subscript(
            nullptr, FieldId(101), offsets.data(), num_rows);
        const auto& long_data = arr->scalars().long_data();
        return std::vector<int64_t>(long_data.data().begin(),
                                    long_data.data().end());
    } catch (const std::exception& e) {
        return arrow::Status::UnknownError(std::string(stage) + ": " +
                                           e.what());
    }
}

// Index build reader through REAL IndexBuildCapiAdapter::AdaptBuildIndexInfo
// (which calls MakeStorageProperties -> ApplyFooterBundleConfig) + VisitFieldDataFromManifest.
arrow::Result<std::vector<int64_t>>
ReadIdsViaIndexBuildAdapter(const std::string& manifest_path,
                            const proto::schema::FieldSchema& id_field_schema,
                            const std::string& local_root,
                            int64_t segment_id,
                            int64_t num_rows) {
    const char* stage = "adapt_build_index_info";
    try {
        proto::indexcgo::BuildIndexInfo info;
        info.set_collectionid(1);
        info.set_partitionid(1);
        info.set_segmentid(segment_id);
        info.set_buildid(9001);
        info.set_index_version(1);
        info.set_num_rows(num_rows);
        info.set_storage_version(STORAGE_V3);
        info.set_manifest(manifest_path);
        info.set_external_source(kValidExternalSource);
        info.set_external_spec(kParquetExternalSpec);
        *info.mutable_field_schema() = id_field_schema;
        auto* idx_param = info.add_index_params();
        idx_param->set_key("index_type");
        idx_param->set_value("STL_SORT");
        auto* sc = info.mutable_storage_config();
        sc->set_storage_type("local");
        sc->set_root_path(local_root);

        auto prepared = milvus::indexbuilder::AdaptBuildIndexInfo(
            info, milvus::indexbuilder::BuildPurpose::ScalarIndex);
        auto props = prepared.file_manager_context.loon_ffi_properties;
        if (props == nullptr) {
            return arrow::Status::UnknownError(
                "adapt_build_index_info: returned null loon_ffi_properties");
        }

        stage = "visit_field_data_from_manifest";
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
    } catch (const std::exception& e) {
        return arrow::Status::UnknownError(std::string(stage) + ": " +
                                           e.what());
    }
}

std::string
ConsumeCStatusMessage(CStatus& status) {
    std::string msg = status.error_msg != nullptr ? status.error_msg : "";
    if (status.error_code != 0 && status.error_msg != nullptr) {
        std::free(const_cast<char*>(status.error_msg));
        status.error_msg = nullptr;
    }
    return msg;
}

// Function-input / FFI Packed Reader through REAL NewPackedFFIReaderWithManifest +
// GetFFIReaderStream (which calls MakeScanProperties(MakeStorageProperties(...)) ->
// ApplyFooterBundleConfig).
arrow::Result<std::vector<int64_t>>
ReadIdsViaFFIPackedReader(const std::string& base_path,
                          int64_t version,
                          const std::string& local_root) {
    const char* prop_keys[] = {"fs.storage_type", "fs.root_path"};
    const char* prop_vals[] = {"local", "/"};
    LoonProperties c_props = {};
    auto prop_res = loon_properties_create(prop_keys, prop_vals, 2, &c_props);
    if (!loon_ffi_is_success(&prop_res)) {
        std::string msg = loon_ffi_get_errmsg(&prop_res);
        loon_ffi_free_result(&prop_res);
        return arrow::Status::UnknownError("loon_properties_create: " + msg);
    }
    auto prop_guard = folly::makeGuard([&] { loon_properties_free(&c_props); });

    LoonTransactionHandle txn = 0;
    auto txn_res = loon_transaction_open(
        base_path.c_str(), &c_props, version, /*size_hint=*/0, LOON_TRANSACTION_RESOLVE_FAIL, 1, &txn);
    if (!loon_ffi_is_success(&txn_res)) {
        std::string msg = loon_ffi_get_errmsg(&txn_res);
        loon_ffi_free_result(&txn_res);
        return arrow::Status::UnknownError("loon_transaction_open: " + msg);
    }
    auto txn_guard = folly::makeGuard([&] { loon_transaction_destroy(txn); });

    LoonManifest* manifest = nullptr;
    auto man_res = loon_transaction_get_manifest(txn, &manifest);
    if (!loon_ffi_is_success(&man_res)) {
        std::string msg = loon_ffi_get_errmsg(&man_res);
        loon_ffi_free_result(&man_res);
        return arrow::Status::UnknownError("loon_transaction_get_manifest: " +
                                           msg);
    }
    auto man_guard = folly::makeGuard([&] { loon_manifest_destroy(manifest); });

    auto arrow_schema = arrow::schema({arrow::field("id", arrow::int64(), false)});
    struct ArrowSchema c_schema = {};
    ARROW_RETURN_NOT_OK(arrow::ExportSchema(*arrow_schema, &c_schema));
    auto schema_guard = folly::makeGuard([&] {
        if (c_schema.release != nullptr) {
            c_schema.release(&c_schema);
        }
    });

    char col_id[] = "id";
    char* needed_cols[] = {col_id};
    CStorageConfig c_cfg = {};
    c_cfg.storage_type = "local";
    c_cfg.root_path = local_root.c_str();

    CFFIPackedReader reader = nullptr;
    auto open_status = NewPackedFFIReaderWithManifest(
        manifest,
        &c_schema,
        needed_cols,
        1,
        &reader,
        c_cfg,
        nullptr,
        1,
        kValidExternalSource,
        kParquetExternalSpec,
        64 * 1024 * 1024);
    if (open_status.error_code != 0) {
        return arrow::Status::UnknownError("open_ffi_reader: " +
                                           ConsumeCStatusMessage(open_status));
    }
    auto reader_guard = folly::makeGuard([&] {
        auto close_st = CloseFFIReader(reader);
        (void)ConsumeCStatusMessage(close_st);
    });

    struct ArrowArrayStream c_stream = {};
    auto stream_status = GetFFIReaderStream(reader, &c_stream);
    if (stream_status.error_code != 0) {
        return arrow::Status::UnknownError(
            "get_ffi_stream: " + ConsumeCStatusMessage(stream_status));
    }
    ARROW_ASSIGN_OR_RAISE(auto batch_reader,
                          arrow::ImportRecordBatchReader(&c_stream));

    std::vector<int64_t> out;
    while (true) {
        std::shared_ptr<arrow::RecordBatch> batch;
        auto st = batch_reader->ReadNext(&batch);
        if (!st.ok()) {
            return st.WithMessage("read_next: " + st.ToString());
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

bool
HasAnySubstring(const std::string& msg,
                std::initializer_list<const char*> needles) {
    for (const char* needle : needles) {
        if (msg.find(needle) != std::string::npos) {
            return true;
        }
    }
    return false;
}

bool
IsParquetOpenStage(const std::string& msg) {
    return HasAnySubstring(msg,
                           {"Failed to get record batch reader:",
                            "get_ffi_stream:",
                            "get chunk reader failed"});
}

bool
IsBatchReadStage(const std::string& msg) {
    return HasAnySubstring(
        msg,
        {"Failed to read batch:", "Failed to read record batch:", "read_next:"});
}

bool
IsManifestOpenStage(const std::string& msg) {
    return HasAnySubstring(
        msg, {"Failed to open transaction:", "loon_transaction_open:"});
}

bool
IsParquetFooterOpenError(const arrow::Status& status) {
    if (status.ok()) {
        return false;
    }
    const auto msg = status.ToString();
    return IsParquetOpenStage(msg) &&
           msg.find("Parquet magic bytes not found") != std::string::npos;
}

bool
IsCorruptedDataPageReadError(const arrow::Status& status) {
    if (status.ok()) {
        return false;
    }
    const auto msg = status.ToString();
    return IsBatchReadStage(msg) &&
           HasAnySubstring(msg,
                           {"Deserializing page header failed",
                            "Couldn't deserialize thrift"});
}

bool
IsMissingSourceFileOpenError(const arrow::Status& status,
                             const std::string& filename) {
    if (status.ok()) {
        return false;
    }
    const auto msg = status.ToString();
    return IsParquetOpenStage(msg) &&
           msg.find(filename) != std::string::npos &&
           msg.find("Failed to open local file") != std::string::npos &&
           msg.find("No such file or directory") != std::string::npos;
}

bool
IsMissingManifestOpenError(const arrow::Status& status,
                           const std::string& manifest_filename) {
    if (status.ok()) {
        return false;
    }
    const auto msg = status.ToString();
    return IsManifestOpenStage(msg) &&
           msg.find(manifest_filename) != std::string::npos &&
           HasAnySubstring(msg,
                           {"Failed to open local file",
                            "No such file or directory",
                            "File not found"});
}

void
ExpectParquetFooterOpenError(const arrow::Status& status, const char* context) {
    ASSERT_FALSE(status.ok()) << context << " expected footer error, got OK";
    EXPECT_TRUE(IsParquetFooterOpenError(status))
        << context << " unexpected error: " << status.ToString();
}

void
ExpectCorruptedDataPageReadError(const arrow::Status& status,
                                 const char* context) {
    ASSERT_FALSE(status.ok())
        << context << " expected corrupted data page read error, got OK";
    EXPECT_TRUE(IsCorruptedDataPageReadError(status))
        << context << " unexpected error: " << status.ToString();
}

void
ExpectMissingSourceFileOpenError(const arrow::Status& status,
                                 const std::string& filename,
                                 const char* context) {
    ASSERT_FALSE(status.ok())
        << context << " expected missing source file open error, got OK";
    EXPECT_TRUE(IsMissingSourceFileOpenError(status, filename))
        << context << " unexpected error: " << status.ToString();
}

void
ExpectMissingManifestOpenError(const arrow::Status& status,
                               const std::string& manifest_filename,
                               const char* context) {
    ASSERT_FALSE(status.ok())
        << context << " expected missing manifest open error, got OK";
    EXPECT_TRUE(IsMissingManifestOpenError(status, manifest_filename))
        << context << " unexpected error: " << status.ToString();
}

}  // namespace

// Verifies F2 & F4 across real Milvus C++ paths:
// - QueryNode: ChunkedSegmentSealedImpl (startup readEnabled=true from init_gtest);
// - Index Build: AdaptBuildIndexInfo -> MakeStorageProperties -> VisitFieldDataFromManifest;
// - Function/Scan FFI Reader: NewPackedFFIReaderWithManifest -> GetFFIReaderStream;
// Exercises positive hit (tail-zeroed), real InitFooterBundleConfig(false, false) bypass,
// corrupt/missing bundle fallbacks, and real data-source error propagation with explicit
// status checks (never calling ValueOrDie on expected failures).
TEST(ExternalFooterBundleTest,
     QueryNodeIndexAndScanReadersHitBundleAndDegradeCleanly) {
    auto fs = GetDefaultArrowFileSystem();
    const auto root = UniqueFooterBundleTestPath("cpp_footer_bundle_e2e");
    FooterBundleTempDirGuard guard(fs, root);
    ASSERT_TRUE(fs->CreateDir(root).ok());

    auto restore_cfg = folly::makeGuard([] {
        auto st = InitFooterBundleConfig(false, true);
        (void)ConsumeCStatusMessage(st);
    });

    const std::string ext_file_0 = root + "/ext/part-0.parquet";
    const std::string ext_file_1 = root + "/ext/part-1.parquet";
    const std::vector<int64_t> all_ids{10, 20, 30, 40, 50};
    WriteExternalParquetFile(fs, ext_file_0, {10, 20, 30}, {"a0", "a1", "a2"});
    WriteExternalParquetFile(fs, ext_file_1, {40, 50}, {"b0", "b1"});
    const auto orig_bytes_0 = ReadLocalFileBytes(ext_file_0);
    const auto orig_bytes_1 = ReadLocalFileBytes(ext_file_1);

    const auto base_props =
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties();
    ASSERT_NE(base_props, nullptr);
    auto [schema, id_field_schema] =
        BuildExternalParquetSchema(kValidExternalSource);

    // 1) Old-style no-bundle manifest reads cleanly across all 3 real Milvus C++ paths.
    const std::string old_base = root + "/seg_old";
    {
        auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
        group->format = "parquet";
        group->columns = {"id", "label"};
        group->files.push_back({ext_file_0, 0, 3, {}});
        group->files.push_back({ext_file_1, 0, 2, {}});
        auto txn_res =
            milvus_storage::api::transaction::Transaction::Open(fs, old_base);
        ASSERT_TRUE(txn_res.ok()) << txn_res.status().ToString();
        (*txn_res)->AddColumnGroup(group);
        auto ver_res = (*txn_res)->Commit();
        ASSERT_TRUE(ver_res.ok()) << ver_res.status().ToString();
        const auto old_manifest = MakeManifestPathJSON(old_base, *ver_res);

        auto qn = ReadIdsFromChunkedSegment(old_manifest, schema, 4001, 5);
        ASSERT_TRUE(qn.ok()) << qn.status().ToString();
        EXPECT_EQ(*qn, all_ids);

        auto idx = ReadIdsViaIndexBuildAdapter(
            old_manifest, id_field_schema, root, 4001, 5);
        ASSERT_TRUE(idx.ok()) << idx.status().ToString();
        EXPECT_EQ(*idx, all_ids);

        auto ffi = ReadIdsViaFFIPackedReader(old_base, *ver_res, root);
        ASSERT_TRUE(ffi.ok()) << ffi.status().ToString();
        EXPECT_EQ(*ffi, all_ids);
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
    ASSERT_EQ(group->footer_bundles.size(), 1u);

    auto txn_res =
        milvus_storage::api::transaction::Transaction::Open(fs, bundled_base);
    ASSERT_TRUE(txn_res.ok()) << txn_res.status().ToString();
    (*txn_res)->AddColumnGroup(group);
    auto ver_res = (*txn_res)->Commit();
    ASSERT_TRUE(ver_res.ok()) << ver_res.status().ToString();
    const int64_t bundled_ver = *ver_res;
    const auto bundled_manifest =
        MakeManifestPathJSON(bundled_base, bundled_ver);

    const std::string bundle_disk_path =
        bundled_base + "/_metadata/" +
        std::filesystem::path(group->footer_bundles[0].path)
            .filename()
            .string();
    const auto orig_bundle_bytes = ReadLocalFileBytes(bundle_disk_path);
    ASSERT_FALSE(orig_bundle_bytes.empty());

    // 3) POSITIVE BUNDLE HIT PROOF across QueryNode, Index Adapter, and FFI Packed Reader:
    // Zero ONLY the trailing footer bytes of both Parquet files!
    ZeroParquetFooterTail(ext_file_0);
    ZeroParquetFooterTail(ext_file_1);

    auto qn_hit = ReadIdsFromChunkedSegment(bundled_manifest, schema, 4002, 5);
    ASSERT_TRUE(qn_hit.ok()) << qn_hit.status().ToString();
    EXPECT_EQ(*qn_hit, all_ids);

    auto idx_hit = ReadIdsViaIndexBuildAdapter(
        bundled_manifest, id_field_schema, root, 4002, 5);
    ASSERT_TRUE(idx_hit.ok()) << idx_hit.status().ToString();
    EXPECT_EQ(*idx_hit, all_ids);

    auto ffi_hit = ReadIdsViaFFIPackedReader(bundled_base, bundled_ver, root);
    ASSERT_TRUE(ffi_hit.ok()) << ffi_hit.status().ToString();
    EXPECT_EQ(*ffi_hit, all_ids);

    // 4) KILL-SWITCH BYPASS through real InitFooterBundleConfig(false, false):
    // Both Index Build Adapter and FFI Packed Reader construct properties via
    // MakeStorageProperties -> ApplyFooterBundleConfig and MUST bypass the bundle.
    // (QueryNode ChunkedSegmentSealedImpl startup readEnabled=false is verified
    // in a fresh process before InitArrowFileSystem in initcore tests.)
    auto dis_st = InitFooterBundleConfig(false, false);
    ASSERT_EQ(dis_st.error_code, 0) << ConsumeCStatusMessage(dis_st);

    auto idx_dis_bad = ReadIdsViaIndexBuildAdapter(
        bundled_manifest, id_field_schema, root, 4003, 5);
    ExpectParquetFooterOpenError(idx_dis_bad.status(),
                                 "Index readEnabled=false tail-zeroed");

    auto ffi_dis_bad = ReadIdsViaFFIPackedReader(bundled_base, bundled_ver, root);
    ExpectParquetFooterOpenError(ffi_dis_bad.status(),
                                 "FFI reader readEnabled=false tail-zeroed");

    // Negative controls against the exact fault predicates BEFORE restoring
    // intact sources: neither an unrelated schema mismatch nor a real missing
    // manifest v2 open failure may satisfy any Parquet/source fault oracle.
    const std::string ext_file_1_name =
        std::filesystem::path(ext_file_1).filename().string();
    const auto unrelated_schema =
        arrow::Status::Invalid("unrelated schema mismatch");
    EXPECT_FALSE(IsParquetFooterOpenError(unrelated_schema));
    EXPECT_FALSE(IsCorruptedDataPageReadError(unrelated_schema));
    EXPECT_FALSE(
        IsMissingSourceFileOpenError(unrelated_schema, ext_file_1_name));

    const auto unrelated_open_stage = arrow::Status::Invalid(
        "Failed to get record batch reader: Invalid: unrelated schema mismatch");
    EXPECT_FALSE(IsParquetFooterOpenError(unrelated_open_stage));
    EXPECT_FALSE(IsCorruptedDataPageReadError(unrelated_open_stage));
    EXPECT_FALSE(
        IsMissingSourceFileOpenError(unrelated_open_stage, ext_file_1_name));

    const int64_t missing_ver = bundled_ver + 1;
    const std::string missing_manifest_file =
        "manifest-" + std::to_string(missing_ver) + ".avro";
    const std::string missing_manifest =
        MakeManifestPathJSON(bundled_base, missing_ver);

    auto idx_missing_manifest = ReadIdsViaIndexBuildAdapter(
        missing_manifest, id_field_schema, root, 4003, 5);
    ExpectMissingManifestOpenError(idx_missing_manifest.status(),
                                   missing_manifest_file,
                                   "Index missing manifest v2 counterexample");
    EXPECT_FALSE(IsParquetFooterOpenError(idx_missing_manifest.status()))
        << idx_missing_manifest.status().ToString();
    EXPECT_FALSE(IsCorruptedDataPageReadError(idx_missing_manifest.status()))
        << idx_missing_manifest.status().ToString();
    EXPECT_FALSE(IsMissingSourceFileOpenError(idx_missing_manifest.status(),
                                              ext_file_1_name))
        << idx_missing_manifest.status().ToString();

    auto ffi_missing_manifest =
        ReadIdsViaFFIPackedReader(bundled_base, missing_ver, root);
    ExpectMissingManifestOpenError(ffi_missing_manifest.status(),
                                   missing_manifest_file,
                                   "FFI missing manifest v2 counterexample");
    EXPECT_FALSE(IsParquetFooterOpenError(ffi_missing_manifest.status()))
        << ffi_missing_manifest.status().ToString();
    EXPECT_FALSE(IsCorruptedDataPageReadError(ffi_missing_manifest.status()))
        << ffi_missing_manifest.status().ToString();
    EXPECT_FALSE(IsMissingSourceFileOpenError(ffi_missing_manifest.status(),
                                              ext_file_1_name))
        << ffi_missing_manifest.status().ToString();

    // Restore intact Parquet files: disabled switch MUST succeed via native tail read.
    WriteLocalFileBytes(ext_file_0, orig_bytes_0);
    WriteLocalFileBytes(ext_file_1, orig_bytes_1);

    auto idx_dis_ok = ReadIdsViaIndexBuildAdapter(
        bundled_manifest, id_field_schema, root, 4004, 5);
    ASSERT_TRUE(idx_dis_ok.ok()) << idx_dis_ok.status().ToString();
    EXPECT_EQ(*idx_dis_ok, all_ids);

    auto ffi_dis_ok = ReadIdsViaFFIPackedReader(bundled_base, bundled_ver, root);
    ASSERT_TRUE(ffi_dis_ok.ok()) << ffi_dis_ok.status().ToString();
    EXPECT_EQ(*ffi_dis_ok, all_ids);

    // Re-enable readEnabled=true for fallback and source-error checks.
    auto ena_st = InitFooterBundleConfig(false, true);
    ASSERT_EQ(ena_st.error_code, 0) << ConsumeCStatusMessage(ena_st);

    // 5) CORRUPT BUNDLE FALLBACK across QueryNode, Index Adapter, and FFI Packed Reader.
    WriteLocalFileBytes(bundle_disk_path,
                        std::vector<uint8_t>(orig_bundle_bytes.size(), 0x5A));
    auto qn_corrupt = ReadIdsFromChunkedSegment(bundled_manifest, schema, 4005, 5);
    ASSERT_TRUE(qn_corrupt.ok()) << qn_corrupt.status().ToString();
    EXPECT_EQ(*qn_corrupt, all_ids);

    auto idx_corrupt = ReadIdsViaIndexBuildAdapter(
        bundled_manifest, id_field_schema, root, 4005, 5);
    ASSERT_TRUE(idx_corrupt.ok()) << idx_corrupt.status().ToString();
    EXPECT_EQ(*idx_corrupt, all_ids);

    auto ffi_corrupt = ReadIdsViaFFIPackedReader(bundled_base, bundled_ver, root);
    ASSERT_TRUE(ffi_corrupt.ok()) << ffi_corrupt.status().ToString();
    EXPECT_EQ(*ffi_corrupt, all_ids);

    // 6) MISSING BUNDLE FALLBACK across QueryNode, Index Adapter, and FFI Packed Reader.
    ASSERT_TRUE(std::filesystem::remove(bundle_disk_path));
    auto qn_missing = ReadIdsFromChunkedSegment(bundled_manifest, schema, 4006, 5);
    ASSERT_TRUE(qn_missing.ok()) << qn_missing.status().ToString();
    EXPECT_EQ(*qn_missing, all_ids);

    auto idx_missing = ReadIdsViaIndexBuildAdapter(
        bundled_manifest, id_field_schema, root, 4006, 5);
    ASSERT_TRUE(idx_missing.ok()) << idx_missing.status().ToString();
    EXPECT_EQ(*idx_missing, all_ids);

    auto ffi_missing = ReadIdsViaFFIPackedReader(bundled_base, bundled_ver, root);
    ASSERT_TRUE(ffi_missing.ok()) << ffi_missing.status().ToString();
    EXPECT_EQ(*ffi_missing, all_ids);

    // 7) REAL DATA-SOURCE ERROR PROPAGATION with intact bundle:
    // (a) Corrupted Parquet data pages must surface batch-read page/thrift error;
    WriteLocalFileBytes(bundle_disk_path, orig_bundle_bytes);
    CorruptParquetDataPages(ext_file_0);
    auto qn_bad_data = ReadIdsFromChunkedSegment(bundled_manifest, schema, 4007, 5);
    ExpectCorruptedDataPageReadError(qn_bad_data.status(),
                                     "QueryNode corrupted data pages");
    auto idx_bad_data = ReadIdsViaIndexBuildAdapter(
        bundled_manifest, id_field_schema, root, 4007, 5);
    ExpectCorruptedDataPageReadError(idx_bad_data.status(),
                                     "Index corrupted data pages");
    auto ffi_bad_data = ReadIdsViaFFIPackedReader(bundled_base, bundled_ver, root);
    ExpectCorruptedDataPageReadError(ffi_bad_data.status(),
                                     "FFI reader corrupted data pages");

    // (b) Missing external Parquet file must surface source-open file-not-found error.
    WriteLocalFileBytes(ext_file_0, orig_bytes_0);
    ASSERT_TRUE(std::filesystem::remove(ext_file_1));
    auto qn_no_file = ReadIdsFromChunkedSegment(bundled_manifest, schema, 4008, 5);
    ExpectMissingSourceFileOpenError(qn_no_file.status(),
                                     ext_file_1_name,
                                     "QueryNode missing external file");
    auto idx_no_file = ReadIdsViaIndexBuildAdapter(
        bundled_manifest, id_field_schema, root, 4008, 5);
    ExpectMissingSourceFileOpenError(idx_no_file.status(),
                                     ext_file_1_name,
                                     "Index missing external file");
    auto ffi_no_file = ReadIdsViaFFIPackedReader(bundled_base, bundled_ver, root);
    ExpectMissingSourceFileOpenError(ffi_no_file.status(),
                                     ext_file_1_name,
                                     "FFI reader missing external file");
}

// Verifies F4 encrypted-file skip: in a mixed group containing a real AES-GCM
// encrypted Parquet file and a plaintext Parquet peer, FooterBundleBuilder skips
// the encrypted file and bundles the plaintext peer. Reading with a raw-key
// key_retriever hits the bundle for the plaintext peer (proven via tail-zeroing)
// and decrypts the encrypted file natively.
TEST(ExternalFooterBundleTest,
     EncryptedParquetFileSkippedWhilePlaintextPeerHitsBundle) {
    auto fs = GetDefaultArrowFileSystem();
    const auto root = UniqueFooterBundleTestPath("cpp_footer_bundle_enc");
    FooterBundleTempDirGuard guard(fs, root);
    ASSERT_TRUE(fs->CreateDir(root).ok());

    const std::string plain_file = root + "/ext/plain.parquet";
    const std::string enc_file = root + "/ext/encrypted.parquet";
    const std::string raw_aes_key = "0123456789abcdef";  // 16-byte AES-128 key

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

    auto build_st = milvus_storage::FooterBundleBuilder::BuildForColumnGroups(
        seg_base, groups, build_props);
    ASSERT_TRUE(build_st.ok()) << build_st.ToString();
    ASSERT_EQ(group->footer_bundles.size(), 1u)
        << "plaintext peer must still be bundled when an encrypted file is skipped";
    EXPECT_EQ(group->footer_bundles[0].min_path, plain_file);
    EXPECT_EQ(group->footer_bundles[0].max_path, plain_file);
    EXPECT_TRUE(group->files[0].properties.count("footer_size") == 1u);
    EXPECT_TRUE(group->files[1].properties.count("footer_size") == 0u);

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
        [raw_aes_key](const std::string& meta) -> std::string {
            return meta == "k1" ? raw_aes_key : std::string();
        });

    auto batch_reader_res = reader->get_record_batch_reader();
    ASSERT_TRUE(batch_reader_res.ok()) << batch_reader_res.status().ToString();
    auto batch_reader = *batch_reader_res;
    std::vector<int64_t> got_ids;
    while (true) {
        std::shared_ptr<arrow::RecordBatch> batch;
        auto read_st = batch_reader->ReadNext(&batch);
        ASSERT_TRUE(read_st.ok()) << read_st.ToString();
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
