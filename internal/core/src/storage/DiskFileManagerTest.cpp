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
#include <arrow/result.h>
#include <boost/filesystem/operations.hpp>
#include <boost/filesystem/path.hpp>
#include <cxxabi.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <initializer_list>
#include <iterator>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/ArrayValue.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/BitsetView.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/FieldMeta.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/VectorTrait.h"
#include "common/protobuf_utils.h"
#include "filemanager/InputStream.h"
#include "filemanager/OutputStream.h"
#include "folly/ScopeGuard.h"
#include "gtest/gtest.h"
#include "index/IndexStats.h"
#include "index/Meta.h"
#include "index/InvertedIndexTantivy.h"
#include "index/RTreeIndex.h"
#include "index/TextMatchIndex.h"
#include "index/json_stats/JsonKeyStats.h"
#include "index/json_stats/bson_inverted.h"
#include "indexbuilder/IndexCreatorBase.h"
#include "indexbuilder/index_c.h"
#include "knowhere/binaryset.h"
#include "knowhere/index/index_factory.h"
#include "knowhere/operands.h"
#include "knowhere/sparse_utils.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/packed/writer.h"
#include "pb/cgo_msg.pb.h"
#include "pb/common.pb.h"
#include "pb/index_coord.pb.h"
#include "storage/ChunkManager.h"
#include "storage/DataCodec.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileManager.h"
#include "storage/InsertData.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/PayloadReader.h"
#include "storage/ThreadPool.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "test_utils/Constants.h"
#include "test_utils/DataGen.h"
#include "test_utils/storage_test_utils.h"
#include "index/BitmapIndex.h"
#include "index/StringIndexMarisa.h"
#include "index/StringIndexSort.h"
#include "index/VectorDiskIndex.h"
#include "index/VectorIndexValidDataUtils.h"

class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectDOUBLE_Test;
class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectFLOAT_Test;
class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectINT16_Test;
class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectINT32_Test;
class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectINT64_Test;
class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectINT8_Test;
class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectSTRING_Test;
class DiskAnnFileManagerTest_CacheOptFieldToDiskCorrectVARCHAR_Test;

using namespace std;
using namespace milvus;
using namespace milvus::storage;
using namespace knowhere;

class DiskAnnFileManagerTest : public testing::Test {
 public:
    DiskAnnFileManagerTest() {
    }
    ~DiskAnnFileManagerTest() {
    }

    virtual void
    SetUp() {
        auto storage_config = get_default_local_storage_config();
        cm_ = storage::CreateChunkManager(storage_config);
        fs_ = storage::InitArrowFileSystem(storage_config);
    }

 protected:
    ChunkManagerPtr cm_;
    milvus_storage::ArrowFileSystemPtr fs_;
};

namespace {

std::string
GeneratedIndexIdentifierPrefixForTest(const IndexMeta& index_meta) {
    return std::to_string(index_meta.build_id) + "_" +
           std::to_string(index_meta.index_version) + "_" +
           std::to_string(index_meta.segment_id) + "_" +
           std::to_string(index_meta.field_id) + "_";
}

std::vector<std::string>
CollectIdMapMmapDirectories(const std::string& root_path,
                            const IndexMeta& index_meta) {
    std::vector<std::string> directories;
    boost::filesystem::path root(root_path);
    if (!boost::filesystem::exists(root)) {
        return directories;
    }

    const auto index_identifier =
        GeneratedIndexIdentifierPrefixForTest(index_meta);
    for (boost::filesystem::recursive_directory_iterator it(root), end;
         it != end;
         ++it) {
        const auto& path = it->path();
        if (!boost::filesystem::is_directory(path)) {
            continue;
        }
        if (path.string().find(index_identifier) == std::string::npos) {
            continue;
        }
        if (path.filename().string() == milvus::index::ID_MAP_MMAP_DIR) {
            directories.emplace_back(path.string());
        }
    }
    std::sort(directories.begin(), directories.end());
    return directories;
}

// Delegates to a real chunk manager, but fails every write whose path contains
// `fail_substr` with the error a transient object storage failure raises
// (S3Error), so a test can check which code reaches the caller.
class FailingWriteChunkManager : public ChunkManager {
 public:
    FailingWriteChunkManager(ChunkManagerPtr inner,
                             std::string fail_substr,
                             ErrorCode code = ErrorCode::S3Error)
        : inner_(std::move(inner)),
          fail_substr_(std::move(fail_substr)),
          code_(code) {
    }

    bool
    Exist(const std::string& filepath) override {
        return inner_->Exist(filepath);
    }

    uint64_t
    Size(const std::string& filepath) override {
        return inner_->Size(filepath);
    }

    uint64_t
    Read(const std::string& filepath, void* buf, uint64_t len) override {
        return inner_->Read(filepath, buf, len);
    }

    void
    Write(const std::string& filepath, void* buf, uint64_t len) override {
        MaybeFail(filepath);
        inner_->Write(filepath, buf, len);
    }

    uint64_t
    Read(const std::string& filepath,
         uint64_t offset,
         void* buf,
         uint64_t len) override {
        return inner_->Read(filepath, offset, buf, len);
    }

    void
    Write(const std::string& filepath,
          uint64_t offset,
          void* buf,
          uint64_t len) override {
        MaybeFail(filepath);
        inner_->Write(filepath, offset, buf, len);
    }

    std::vector<std::string>
    ListWithPrefix(const std::string& filepath) override {
        return inner_->ListWithPrefix(filepath);
    }

    void
    Remove(const std::string& filepath) override {
        inner_->Remove(filepath);
    }

    std::string
    GetName() const override {
        return inner_->GetName();
    }

    std::string
    GetRootPath() const override {
        return inner_->GetRootPath();
    }

    std::string
    GetBucketName() const override {
        return inner_->GetBucketName();
    }

    int
    FailedWrites() const {
        return failed_writes_.load();
    }

 private:
    void
    MaybeFail(const std::string& filepath) {
        if (filepath.find(fail_substr_) != std::string::npos) {
            ++failed_writes_;
            ThrowInfo(code_,
                      "injected object storage write failure for {}",
                      filepath);
        }
    }

    ChunkManagerPtr inner_;
    std::string fail_substr_;
    ErrorCode code_;
    std::atomic<int> failed_writes_{0};
};

// Adapt a real index upload to the C entry point used by index and text stats jobs.
class UploadIndexCreator : public milvus::indexbuilder::IndexCreatorBase {
 public:
    explicit UploadIndexCreator(
        std::function<milvus::index::IndexStatsPtr()> upload)
        : upload_(std::move(upload)) {
    }

    void
    Build(const milvus::DatasetPtr&, const bool*, int64_t) override {
        ADD_FAILURE() << "only Upload should be called";
    }

    void
    Build() override {
        ADD_FAILURE() << "only Upload should be called";
    }

    BinarySet
    Serialize() override {
        ADD_FAILURE() << "only Upload should be called";
        return {};
    }

    void
    Load(const BinarySet&) override {
        ADD_FAILURE() << "only Upload should be called";
    }

    milvus::index::IndexStatsPtr
    Upload() override {
        return upload_();
    }

 private:
    std::function<milvus::index::IndexStatsPtr()> upload_;
};

void
ExpectUploadCStatus(std::function<milvus::index::IndexStatsPtr()> upload,
                    ErrorCode code) {
    UploadIndexCreator creator(std::move(upload));
    auto result = CreateProtoLayout();
    auto status =
        SerializeIndexAndUpLoad(reinterpret_cast<CIndex>(&creator), result);
    EXPECT_EQ(status.error_code, code) << status.error_msg;
    ReleaseProtoLayout(result);
    if (status.error_code != Success) {
        free(const_cast<char*>(status.error_msg));
    }
}

storage::FileManagerContext
IndexUploadContext(DataType type,
                   int64_t segment_id,
                   const ChunkManagerPtr& cm,
                   const milvus_storage::ArrowFileSystemPtr& fs) {
    FieldDataMeta field_meta = {1, 2, segment_id, 101};
    field_meta.field_schema.set_fieldid(101);
    field_meta.field_schema.set_name("value");
    field_meta.field_schema.set_data_type(
        static_cast<proto::schema::DataType>(type));
    IndexMeta index_meta = {segment_id, 101, segment_id, 1, "index"};
    return storage::FileManagerContext(field_meta, index_meta, cm, fs);
}

}  // namespace

TEST_F(DiskAnnFileManagerTest, AddFileMetaReportsStreamedIndexSize) {
    FieldDataMeta field_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    auto file_manager = std::make_shared<DiskFileManagerImpl>(
        FileManagerContext(field_meta, index_meta, cm_, fs_));

    const auto local_path =
        file_manager->GetLocalIndexObjectPrefix() + "streamed_index";
    const std::string data(4096, 'x');
    auto output = file_manager->OpenOutputStream(local_path);
    output->Write(data.data(), data.size());
    const auto file_size = output->Tell();
    output->Close();
    ASSERT_EQ(file_size, data.size());
    ASSERT_TRUE(file_manager->AddFileMeta({local_path, file_size}));

    const auto& files = file_manager->GetRemotePathsToFileSize();
    ASSERT_EQ(files.size(), 1);
    EXPECT_EQ(files.begin()->second, data.size());
    EXPECT_EQ(cm_->Size(files.begin()->first), data.size());
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), data.size());

    auto stats = milvus::index::IndexStats::NewFromSizeMap(
        file_manager->GetAddedTotalFileSize(), files);
    EXPECT_EQ(stats->GetMemSize(), data.size());
    EXPECT_EQ(stats->GetSerializedSize(), data.size());

    milvus::ProtoLayout layout;
    stats->SerializeAt(&layout);
    const auto* c_layout = reinterpret_cast<const CProto*>(&layout);
    milvus::proto::cgo::IndexStats serialized_stats;
    ASSERT_TRUE(serialized_stats.ParseFromArray(c_layout->proto_blob,
                                                c_layout->proto_size));
    EXPECT_EQ(serialized_stats.mem_size(), data.size());
    ASSERT_EQ(serialized_stats.serialized_index_infos_size(), 1);
    EXPECT_EQ(serialized_stats.serialized_index_infos(0).file_size(),
              data.size());
    cm_->Remove(files.begin()->first);
}

TEST_F(DiskAnnFileManagerTest, AddFileMetaReplacesSizeWithoutDoubleCounting) {
    FieldDataMeta field_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    DiskFileManagerImpl file_manager(
        FileManagerContext(field_meta, index_meta, cm_, fs_));

    const struct {
        const char* file_name;
        size_t file_size;
        size_t expected_total;
    } registrations[] = {
        {"empty", 0, 0},
        {"first", 64, 64},
        {"second", 32, 96},
        {"first", 64, 96},
        {"first", 96, 128},
        {"first", 16, 48},
        {"second", 0, 16},
        {"second", 8, 24},
        {"empty", 0, 24},
    };
    EXPECT_EQ(file_manager.GetAddedTotalFileSize(), 0);
    for (const auto& registration : registrations) {
        SCOPED_TRACE(registration.file_name);
        ASSERT_TRUE(file_manager.AddFileMeta(
            {registration.file_name, registration.file_size}));
        EXPECT_EQ(file_manager.GetAddedTotalFileSize(),
                  registration.expected_total);
        const auto remote_path = file_manager.GetRemoteIndexObjectPrefix() +
                                 "/" + registration.file_name;
        EXPECT_EQ(file_manager.GetRemotePathsToFileSize().at(remote_path),
                  registration.file_size);
    }
    EXPECT_EQ(file_manager.GetRemotePathsToFileSize().size(), 3);
}

TEST_F(DiskAnnFileManagerTest, AddFileMetaCountsAlongsideSlicedUploads) {
    FieldDataMeta field_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    auto file_manager = std::make_shared<DiskFileManagerImpl>(
        FileManagerContext(field_meta, index_meta, cm_, fs_));
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    const auto legacy_path =
        file_manager->GetLocalIndexObjectPrefix() + "legacy_index";
    std::vector<uint8_t> legacy_data(1024, 42);
    local_chunk_manager->CreateFile(legacy_path);
    local_chunk_manager->Write(
        legacy_path, legacy_data.data(), legacy_data.size());
    ASSERT_TRUE(file_manager->AddFile(legacy_path));
    ASSERT_EQ(file_manager->GetAddedTotalFileSize(), legacy_data.size());

    const auto streamed_path =
        file_manager->GetLocalIndexObjectPrefix() + "streamed_index";
    const std::string streamed_data(4096, 'x');
    auto output = file_manager->OpenOutputStream(streamed_path);
    output->Write(streamed_data.data(), streamed_data.size());
    const auto streamed_size = output->Tell();
    output->Close();
    ASSERT_TRUE(file_manager->AddFileMeta({streamed_path, streamed_size}));
    ASSERT_TRUE(file_manager->AddFileMeta({streamed_path, streamed_size}));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(),
              legacy_data.size() + streamed_data.size());

    auto empty_output = file_manager->OpenOutputStream(streamed_path);
    empty_output->Close();
    ASSERT_TRUE(file_manager->AddFileMeta({streamed_path, 0}));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), legacy_data.size());
    const auto& files = file_manager->GetRemotePathsToFileSize();
    ASSERT_EQ(files.size(), 2);
    for (const auto& [path, size] : files) {
        cm_->Remove(path);
    }
}

TEST_F(DiskAnnFileManagerTest, AddFilePositiveParallel) {
    auto lcm = LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    std::string indexFilePath =
        TestLocalPath + "diskann/index_files/1000/index";
    auto exist = lcm->Exist(indexFilePath);
    EXPECT_EQ(exist, false);
    uint64_t index_size = 50 << 20;
    lcm->CreateFile(indexFilePath);
    std::vector<uint8_t> data(index_size);
    lcm->Write(indexFilePath, data.data(), index_size);

    // collection_id: 1, partition_id: 2, segment_id: 3
    // field_id: 100, index_build_id: 1000, index_version: 1
    FieldDataMeta filed_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};

    int64_t slice_size = milvus::FILE_SLICE_SIZE;
    auto diskAnnFileManager = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(filed_data_meta, index_meta, cm_, fs_));
    auto ok = diskAnnFileManager->AddFile(indexFilePath);
    EXPECT_EQ(ok, true);

    auto remote_files_to_size = diskAnnFileManager->GetRemotePathsToFileSize();
    auto num_slice = index_size / slice_size;
    EXPECT_EQ(remote_files_to_size.size(),
              index_size % slice_size == 0 ? num_slice : num_slice + 1);

    std::vector<std::string> remote_files;
    for (auto& file2size : remote_files_to_size) {
        std::cout << file2size.first << std::endl;
        remote_files.emplace_back(file2size.first);
    }
    diskAnnFileManager->CacheIndexToDisk(
        remote_files, milvus::proto::common::LoadPriority::HIGH);
    auto local_files = diskAnnFileManager->GetLocalFilePaths();
    for (auto& file : local_files) {
        auto file_size = lcm->Size(file);
        auto buf = std::unique_ptr<uint8_t[]>(new uint8_t[file_size]);
        lcm->Read(file, buf.get(), file_size);

        auto index = milvus::storage::CreateFieldData(
            storage::DataType::INT8, DataType::NONE, false);
        index->FillFieldData(buf.get(), file_size);
        auto rows = index->get_num_rows();
        auto rawData = static_cast<uint8_t*>(index->Data());

        EXPECT_EQ(rows, index_size);
        EXPECT_EQ(rawData[0], data[0]);
        EXPECT_EQ(rawData[4], data[4]);
    }

    for (auto& file : local_files) {
        cm_->Remove(file);
    }
}

TEST_F(DiskAnnFileManagerTest, AddFileOrThrowKeepsUploadErrorCode) {
    auto lcm = LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    std::string local_dir = TestLocalPath + "diskann/add_file_or_throw/";
    std::string local_file = local_dir + milvus::index::VALID_DATA_KEY;
    lcm->CreateFile(local_file);
    std::vector<uint8_t> data(1024, 1);
    lcm->Write(local_file, data.data(), data.size());

    FieldDataMeta field_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1001, 1, "index"};
    auto failing_cm = std::make_shared<FailingWriteChunkManager>(
        cm_, milvus::index::VALID_DATA_KEY);
    auto file_manager =
        std::make_shared<DiskFileManagerImpl>(storage::FileManagerContext(
            field_data_meta, index_meta, failing_cm, fs_));

    try {
        file_manager->AddFileOrThrow(local_file);
        FAIL() << "expected the injected upload failure to propagate";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::S3Error) << e.what();
    }
    EXPECT_GT(failing_cm->FailedWrites(), 0);
    EXPECT_TRUE(file_manager->GetRemotePathsToFileSize().empty());

    try {
        file_manager->AddFileOrThrow(local_dir + "missing_file");
        FAIL() << "expected a missing local file to fail the upload";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::PathNotExist) << e.what();
    }

    lcm->Remove(local_file);
}

TEST_F(DiskAnnFileManagerTest, TantivyUploadKeepsStorageErrorCode) {
    for (auto code : {ErrorCode::S3Error,
                      ErrorCode::BucketInvalid,
                      ErrorCode::ObjectNotExist}) {
        SCOPED_TRACE(static_cast<int>(code));
        auto failing_cm =
            std::make_shared<FailingWriteChunkManager>(cm_, "", code);
        auto ctx = IndexUploadContext(DataType::INT64,
                                      3600 + static_cast<int64_t>(code),
                                      failing_cm,
                                      fs_);
        milvus::index::InvertedIndexTantivy<int64_t> idx(
            milvus::index::TANTIVY_INDEX_LATEST_VERSION, ctx);
        const int64_t values[] = {1, 2};
        idx.BuildWithRawDataForUT(2, values);
        ExpectUploadCStatus([&] { return idx.Upload(); }, code);
        EXPECT_GT(failing_cm->FailedWrites(), 0);
    }
}

TEST_F(DiskAnnFileManagerTest, RTreeUploadKeepsStorageErrorCode) {
    for (auto code : {ErrorCode::S3Error,
                      ErrorCode::BucketInvalid,
                      ErrorCode::ObjectNotExist}) {
        SCOPED_TRACE(static_cast<int>(code));
        auto failing_cm =
            std::make_shared<FailingWriteChunkManager>(cm_, "", code);
        auto ctx = IndexUploadContext(DataType::GEOMETRY,
                                      3700 + static_cast<int64_t>(code),
                                      failing_cm,
                                      fs_);
        milvus::index::RTreeIndex<std::string> idx(ctx);
        auto geometry = Geometry(GetThreadLocalGEOSContext(), "POINT (1 2)");
        const std::string values[] = {geometry.to_wkb_string()};
        idx.BuildWithRawDataForUT(1, values);
        ExpectUploadCStatus([&] { return idx.Upload(); }, code);
        EXPECT_GT(failing_cm->FailedWrites(), 0);
    }
}

TEST_F(DiskAnnFileManagerTest, TextLogUploadKeepsStorageErrorCode) {
    for (auto code : {ErrorCode::S3Error,
                      ErrorCode::BucketInvalid,
                      ErrorCode::ObjectNotExist}) {
        SCOPED_TRACE(static_cast<int>(code));
        auto failing_cm =
            std::make_shared<FailingWriteChunkManager>(cm_, "", code);
        auto ctx = IndexUploadContext(DataType::VARCHAR,
                                      3800 + static_cast<int64_t>(code),
                                      failing_cm,
                                      fs_);
        milvus::index::TextMatchIndex idx(
            ctx,
            milvus::index::TANTIVY_INDEX_LATEST_VERSION,
            "milvus_tokenizer",
            "{}",
            "");
        std::vector<std::string> values = {"football basketball",
                                           "table tennis"};
        auto field_data =
            storage::CreateFieldData(DataType::VARCHAR, DataType::NONE, false);
        field_data->FillFieldData(values.data(), values.size());
        idx.BuildIndexFromFieldData({field_data}, false);
        ExpectUploadCStatus([&] { return idx.Upload({}); }, code);
        EXPECT_GT(failing_cm->FailedWrites(), 0);
    }
}

TEST_F(DiskAnnFileManagerTest, JsonStatsMetaUploadKeepsStorageErrorCode) {
    for (auto code : {ErrorCode::S3Error,
                      ErrorCode::BucketInvalid,
                      ErrorCode::ObjectNotExist}) {
        SCOPED_TRACE(static_cast<int>(code));
        auto ctx = IndexUploadContext(
            DataType::JSON, 3900 + static_cast<int64_t>(code), cm_, fs_);
        DiskFileManagerImpl paths(ctx);
        auto meta_path =
            paths.GetRemoteJsonStatsMetaPath(JSON_STATS_META_FILE_NAME);
        auto failing_cm =
            std::make_shared<FailingWriteChunkManager>(cm_, meta_path, code);
        ctx.chunkManagerPtr = failing_cm;
        {
            milvus::index::JsonKeyStats idx(ctx, false);
            std::vector<milvus::Json> values;
            values.emplace_back(
                simdjson::padded_string(std::string(R"({"key":1})")));
            auto field_data =
                storage::CreateFieldData(DataType::JSON, DataType::NONE, false);
            field_data->FillFieldData(values.data(), values.size());
            idx.BuildWithFieldData({field_data}, false);
            try {
                idx.Upload();
                FAIL() << "expected the JSON metadata upload to fail";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), code) << error.what();
            }
            EXPECT_GT(failing_cm->FailedWrites(), 0);
        }
        std::filesystem::remove_all(paths.GetRemoteJsonStatsLogPrefix());
    }
}

TEST_F(DiskAnnFileManagerTest, JsonSharedIndexUploadKeepsStorageErrorCode) {
    for (auto code : {ErrorCode::S3Error,
                      ErrorCode::BucketInvalid,
                      ErrorCode::ObjectNotExist}) {
        SCOPED_TRACE(static_cast<int>(code));
        auto failing_cm =
            std::make_shared<FailingWriteChunkManager>(cm_, "", code);
        auto ctx = IndexUploadContext(
            DataType::JSON, 4000 + static_cast<int64_t>(code), failing_cm, fs_);
        DiskFileManagerImpl paths(ctx);
        auto local_path =
            paths.GetLocalTempJsonStatsPrefix() + "/shared_key_index";
        boost::filesystem::create_directories(local_path);
        milvus::index::BsonInvertedIndex idx(
            local_path, 101, ctx, milvus::index::TANTIVY_INDEX_LATEST_VERSION);
        idx.AddRecord("/key", 0, 0);
        idx.BuildIndex();
        try {
            idx.UploadIndex();
            FAIL() << "expected the shared index upload to fail";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), code) << error.what();
        }
        EXPECT_GT(failing_cm->FailedWrites(), 0);
    }
}

TEST_F(DiskAnnFileManagerTest, LogUploadsKeepErrorCodesAndMissingLocalFiles) {
    using UploadLog = void (DiskFileManagerImpl::*)(const std::string&);
    const UploadLog uploads[] = {&DiskFileManagerImpl::AddTextLog,
                                 &DiskFileManagerImpl::AddJsonStatsMetaLog,
                                 &DiskFileManagerImpl::AddJsonSharedIndexLog};
    auto lcm = LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    for (size_t operation = 0; operation < std::size(uploads); ++operation) {
        auto local_file =
            TestLocalPath + "t36_log_upload/" + std::to_string(operation);
        std::vector<uint8_t> data(1024, 1);
        lcm->Write(local_file, data.data(), data.size());
        auto failing_cm = std::make_shared<FailingWriteChunkManager>(cm_, "");
        auto ctx = IndexUploadContext(
            DataType::JSON, 4100 + operation, failing_cm, fs_);
        DiskFileManagerImpl file_manager(ctx);
        try {
            (file_manager.*uploads[operation])(local_file);
            FAIL() << "expected the log upload to fail";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), S3Error) << error.what();
        }
        EXPECT_GT(failing_cm->FailedWrites(), 0);
        EXPECT_TRUE(file_manager.GetRemotePathsToFileSize().empty());
        lcm->Remove(local_file);
        try {
            (file_manager.*uploads[operation])(local_file);
            FAIL() << "expected a missing local file to fail";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), PathNotExist) << error.what();
        }
    }
}

TEST_F(DiskAnnFileManagerTest, IndexUploadCStatusKeepsUnexpectedErrorFallback) {
    ExpectUploadCStatus(
        []() -> milvus::index::IndexStatsPtr {
            throw std::runtime_error("uncoded upload failure");
        },
        UnexpectedError);
}

TEST_F(DiskAnnFileManagerTest, ReadAndWriteWithStream) {
    auto conf = milvus_storage::ArrowFileSystemConfig();
    conf.storage_type = "local";
    conf.root_path = TestLocalPath + "diskann";

    auto result = milvus_storage::CreateArrowFileSystem(conf);
    EXPECT_TRUE(result.ok());
    auto fs = result.ValueOrDie();

    auto lcm = LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    std::string small_index_file_path =
        TestLocalPath + "diskann/index_files/1000/1/2/3/small_index_file";
    std::string large_index_file_path =
        TestLocalPath + "diskann/index_files/1000/1/2/3/large_index_file";
    auto exist = lcm->Exist(large_index_file_path);

    std::string index_file_path =
        TestLocalPath + "diskann/index_files/1000/1/2/3/index_file";
    boost::filesystem::path localPath(index_file_path);
    auto local_file_name = localPath.filename().string();

    EXPECT_EQ(exist, false);
    uint64_t large_index_size = 50 << 20;
    lcm->CreateFile(large_index_file_path);
    std::vector<uint8_t> large_data(large_index_size);
    for (size_t i = 0; i < large_index_size; i++) {
        large_data[i] = i % 255;
    }
    lcm->Write(large_index_file_path, large_data.data(), large_index_size);

    uint64_t small_index_size = 10 << 20;
    lcm->CreateFile(small_index_file_path);
    std::vector<uint8_t> small_data(small_index_size);
    for (size_t i = 0; i < small_index_size; i++) {
        small_data[i] = i % 255;
    }
    lcm->Write(small_index_file_path, small_data.data(), small_index_size);

    // collection_id: 1, partition_id: 2, segment_id: 3
    // field_id: 100, index_build_id: 1000, index_version: 1
    FieldDataMeta filed_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};

    auto diskAnnFileManager = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(filed_data_meta, index_meta, cm_, fs));

    auto os = diskAnnFileManager->OpenOutputStream(index_file_path);
    size_t write_offset = 0;
    os->Write(large_index_size);
    write_offset += sizeof(large_index_size);
    EXPECT_EQ(os->Tell(), write_offset);
    os->Write(large_data.data(), large_index_size);
    write_offset += large_index_size;
    EXPECT_EQ(os->Tell(), write_offset);
    os->Write(small_index_size);
    write_offset += sizeof(small_index_size);
    EXPECT_EQ(os->Tell(), write_offset);
    int fd = open(small_index_file_path.c_str(), O_RDONLY);
    ASSERT_NE(fd, -1);
    os->Write(fd, small_index_size);
    write_offset += small_index_size;
    close(fd);
    EXPECT_EQ(os->Tell(), write_offset);
    os->Close();

    auto is = diskAnnFileManager->OpenInputStream(index_file_path);
    size_t read_offset = 0;
    size_t read_large_index_size;
    is->Read(read_large_index_size);
    read_offset += sizeof(read_large_index_size);
    EXPECT_EQ(read_large_index_size, large_index_size);
    EXPECT_EQ(is->Tell(), read_offset);
    std::vector<uint8_t> read_large_data(read_large_index_size);
    is->Read(read_large_data.data(), read_large_index_size);
    EXPECT_EQ(
        memcmp(
            read_large_data.data(), large_data.data(), read_large_index_size),
        0);
    read_offset += read_large_index_size;
    EXPECT_EQ(is->Tell(), read_offset);
    size_t read_small_index_size;
    is->Read(read_small_index_size);
    read_offset += sizeof(read_small_index_size);
    EXPECT_EQ(read_small_index_size, small_index_size);
    EXPECT_EQ(is->Tell(), read_offset);
    std::string small_index_file_path_read =
        TestLocalPath + "diskann/index_files/1000/1/2/3/small_index_file_read";
    lcm->CreateFile(small_index_file_path_read);
    int fd_read = open(small_index_file_path_read.c_str(), O_WRONLY);
    ASSERT_NE(fd_read, -1);
    is->Read(fd_read, small_index_size);
    close(fd_read);
    std::vector<uint8_t> read_small_data(read_small_index_size);
    lcm->Read(small_index_file_path_read,
              read_small_data.data(),
              read_small_index_size);
    EXPECT_EQ(
        memcmp(
            read_small_data.data(), small_data.data(), read_small_index_size),
        0);
    read_offset += read_small_index_size;
    EXPECT_EQ(is->Tell(), read_offset);

    lcm->Remove(small_index_file_path_read);
    lcm->Remove(large_index_file_path);
    lcm->Remove(small_index_file_path);
}

TEST_F(DiskAnnFileManagerTest, OpenInputStreamUsesBasenameForIndexPath) {
    auto conf = milvus_storage::ArrowFileSystemConfig();
    conf.storage_type = "local";
    conf.root_path = TestLocalPath + "diskann_stream_contract";

    auto result = milvus_storage::CreateArrowFileSystem(conf);
    ASSERT_TRUE(result.ok());
    auto fs = result.ValueOrDie();

    FieldDataMeta field_meta;
    field_meta.collection_id = 100;
    field_meta.partition_id = 20;
    field_meta.segment_id = 30;
    field_meta.field_id = 5;

    IndexMeta index_meta;
    index_meta.segment_id = 30;
    index_meta.field_id = 5;
    index_meta.build_id = 1000;
    index_meta.index_version = 1;
    index_meta.index_store_path_version = milvus::proto::index::
        IndexStorePathVersion::INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED;

    auto fm = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(field_meta, index_meta, cm_, fs));

    const std::string local_path =
        fm->GetLocalIndexObjectPrefix() + "index_data";
    auto output = fm->OpenOutputStream(local_path);
    const uint64_t expected = 0x1020304050607080ULL;
    output->Write(expected);
    output->Close();

    auto input = fm->OpenInputStream("index_v1/100/20/30/1000/1/index_data");
    uint64_t actual = 0;
    input->Read(actual);
    EXPECT_EQ(actual, expected);

    boost::filesystem::remove_all(conf.root_path);
}

TEST_F(DiskAnnFileManagerTest, OpenInputStreamDoesNotUseRemoteParentPath) {
    auto conf = milvus_storage::ArrowFileSystemConfig();
    conf.storage_type = "local";
    conf.root_path = TestLocalPath + "diskann_stream_no_direct";

    auto result = milvus_storage::CreateArrowFileSystem(conf);
    ASSERT_TRUE(result.ok());
    auto fs = result.ValueOrDie();

    FieldDataMeta field_meta;
    field_meta.collection_id = 100;
    field_meta.partition_id = 20;
    field_meta.segment_id = 30;
    field_meta.field_id = 5;

    IndexMeta index_meta;
    index_meta.segment_id = 30;
    index_meta.field_id = 5;
    index_meta.build_id = 1000;
    index_meta.index_version = 1;
    index_meta.index_store_path_version = milvus::proto::index::
        IndexStorePathVersion::INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED;

    auto fm = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(field_meta, index_meta, cm_, fs));

    const std::string local_path =
        fm->GetLocalIndexObjectPrefix() + "index_data";
    auto output = fm->OpenOutputStream(local_path);
    const uint64_t expected = 42;
    output->Write(expected);
    output->Close();

    auto input = fm->OpenInputStream("wrong_parent/path/index_data");
    uint64_t actual = 0;
    input->Read(actual);
    EXPECT_EQ(actual, expected);

    boost::filesystem::remove_all(conf.root_path);
}

TEST_F(DiskAnnFileManagerTest, GetRemoteIndexObjectPrefix_V0BuildRooted) {
    storage::FieldDataMeta field_meta;
    field_meta.collection_id = 100;
    field_meta.partition_id = 20;
    field_meta.segment_id = 30;
    field_meta.field_id = 5;

    storage::IndexMeta index_meta;
    index_meta.segment_id = 30;
    index_meta.field_id = 5;
    index_meta.build_id = 1000;
    index_meta.index_version = 1;
    index_meta.index_store_path_version = milvus::proto::index::
        IndexStorePathVersion::INDEX_STORE_PATH_VERSION_BUILD_ROOTED;

    auto fm = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(field_meta, index_meta, cm_, fs_));

    auto prefix = fm->GetRemoteIndexObjectPrefix();
    EXPECT_TRUE(prefix.find("/index_files/1000/1/20/30") != std::string::npos)
        << "prefix=" << prefix;
    EXPECT_TRUE(prefix.find("/index_v1/") == std::string::npos)
        << "prefix=" << prefix;
}

TEST_F(DiskAnnFileManagerTest, GetRemoteIndexObjectPrefix_V1CollectionRooted) {
    storage::FieldDataMeta field_meta;
    field_meta.collection_id = 100;
    field_meta.partition_id = 20;
    field_meta.segment_id = 30;
    field_meta.field_id = 5;

    storage::IndexMeta index_meta;
    index_meta.segment_id = 30;
    index_meta.field_id = 5;
    index_meta.build_id = 1000;
    index_meta.index_version = 1;
    index_meta.index_store_path_version = milvus::proto::index::
        IndexStorePathVersion::INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED;

    auto fm = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(field_meta, index_meta, cm_, fs_));

    auto prefix = fm->GetRemoteIndexObjectPrefix();
    EXPECT_TRUE(prefix.find("/index_v1/100/20/30/1000/1") != std::string::npos)
        << "prefix=" << prefix;
    const std::string key = "vector_index_data";
    auto composed = prefix + "/" + key;
    EXPECT_TRUE(composed.find("/index_v1/100/20/30/1000/1/") !=
                std::string::npos);
}

TEST_F(DiskAnnFileManagerTest, RejectTopLevelElementNullableScalarArray) {
    FieldDataMeta field{1, 2, 3, 100};
    field.field_schema.set_name("scores");
    field.field_schema.set_data_type(proto::schema::DataType::Array);
    field.field_schema.set_element_type(proto::schema::DataType::Int8);
    field.field_schema.set_element_nullable(true);
    IndexMeta index{3, 100, 1000, 1, "index"};
    storage::FileManagerContext context(field, index, cm_, fs_);
    storage::MemFileManagerImpl manager(context);
    try {
        manager.CacheRawDataToMemory({});
        FAIL() << "expected unsupported ARRAY layout";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::Unsupported);
    }
}

TEST_F(DiskAnnFileManagerTest, V3PackedIndexPathMismatch) {
    FieldDataMeta filed_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    storage::FileManagerContext context(filed_data_meta, index_meta, cm_, fs_);

    milvus::index::ScalarIndexSort<int64_t> index(context);
    std::vector<int64_t> values = {1, 2, 3};
    index.Build(values.size(), values.data());

    auto stats = index.UploadUnified({});
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);

    storage::MemFileManagerImpl file_manager(context);
    std::string expected_path = file_manager.GetRemoteIndexObjectPrefix() +
                                "/milvus_packed_stlsort_index.v3";
    std::string v3_path = files[0];

    EXPECT_EQ(v3_path, expected_path);
}

int
test_worker(const string& s) {
    std::cout << s << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(1));
    std::cout << s << std::endl;
    return 1;
}

int
compute(int a) {
    return a + 10;
}

TEST_F(DiskAnnFileManagerTest, TestThreadPoolBase) {
    auto thread_pool = std::make_shared<milvus::ThreadPool>(10, "test1");
    std::cout << "current thread num" << thread_pool->GetThreadNum()
              << std::endl;
    auto thread_num_1 = thread_pool->GetThreadNum();
    EXPECT_GT(thread_num_1, 0);

    auto fut = thread_pool->Submit(compute, 10);
    auto res = fut.get();
    EXPECT_EQ(res, 20);

    std::vector<std::future<int>> futs;
    for (int i = 0; i < 10; ++i) {
        futs.push_back(thread_pool->Submit(compute, i));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    std::cout << "current thread num" << thread_pool->GetThreadNum()
              << std::endl;

    for (int i = 0; i < 10; ++i) {
        std::cout << futs[i].get() << std::endl;
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(5000));
    std::cout << "current thread num" << thread_pool->GetThreadNum()
              << std::endl;
    auto thread_num_2 = thread_pool->GetThreadNum();
    EXPECT_EQ(thread_num_2, thread_num_1);
}

TEST_F(DiskAnnFileManagerTest, TestThreadPool) {
    auto thread_pool = std::make_shared<milvus::ThreadPool>(10, "test");
    std::vector<std::future<int>> futures;
    auto start = chrono::system_clock::now();
    for (int i = 0; i < 10; i++) {
        futures.push_back(
            thread_pool->Submit(test_worker, "test_id" + std::to_string(i)));
    }
    for (auto& future : futures) {
        EXPECT_EQ(future.get(), 1);
    }
    auto end = chrono::system_clock::now();
    auto duration = chrono::duration_cast<chrono::microseconds>(end - start);
    auto second = double(duration.count()) * chrono::microseconds::period::num /
                  chrono::microseconds::period::den;
    std::cout << "cost time:" << second << std::endl;
}

int
test_exception(string s) {
    if (s == "test_id60") {
        throw SegcoreError(ErrorCode::UnexpectedError, "run time error");
    }
    return 1;
}

TEST_F(DiskAnnFileManagerTest, TestThreadPoolException) {
    try {
        auto thread_pool = std::make_shared<milvus::ThreadPool>(10, "test");
        std::vector<std::future<int>> futures;
        for (int i = 0; i < 10; i++) {
            futures.push_back(thread_pool->Submit(
                test_exception, "test_id" + std::to_string(i)));
        }
        for (auto& future : futures) {
            future.get();
        }
    } catch (std::exception& e) {
        EXPECT_EQ(std::string(e.what()), "run time error");
    }
}

namespace {
class FileSliceSizeGuard {
 public:
    explicit FileSliceSizeGuard(int64_t slice_size)
        : old_slice_size_(milvus::FILE_SLICE_SIZE.load()) {
        milvus::FILE_SLICE_SIZE.store(slice_size);
    }

    ~FileSliceSizeGuard() {
        milvus::FILE_SLICE_SIZE.store(old_slice_size_);
    }

 private:
    int64_t old_slice_size_;
};

const int64_t kOptFieldId = 123456;
const std::string kOptFieldName = "opt_field_name";
const int64_t kOptFieldDataRange = 1000;
// kOptFieldPath computed inline to avoid static initialization order issue
const size_t kEntityCnt = 1000 * 10;
const FieldDataMeta kOptVecFieldDataMeta = {1, 2, 3, 100};
using OffsetT = uint32_t;

auto
StripTrailingPathSeparators(std::string path) -> std::string {
    auto is_path_separator = [](char c) { return c == '/' || c == '\\'; };
    while (!path.empty() && is_path_separator(path.back())) {
        path.pop_back();
    }
    return path;
}

auto
StartsWith(const std::string& value, const std::string& prefix) -> bool {
    return value.rfind(prefix, 0) == 0;
}

auto
CreateFileManager(const ChunkManagerPtr& cm,
                  milvus_storage::ArrowFileSystemPtr fs)
    -> std::shared_ptr<DiskFileManagerImpl> {
    // collection_id: 1, partition_id: 2, segment_id: 3
    // field_id: 100, index_build_id: 1000, index_version: 1
    IndexMeta index_meta = {
        3, 100, 1000, 1, "opt_fields", "field_name", DataType::VECTOR_FLOAT, 1};
    return std::make_shared<DiskFileManagerImpl>(storage::FileManagerContext(
        kOptVecFieldDataMeta, index_meta, cm, std::move(fs)));
}

template <typename T>
auto
PrepareRawFieldData(const int64_t opt_field_data_range) -> std::vector<T> {
    if (opt_field_data_range > std::numeric_limits<T>::max()) {
        throw std::runtime_error("field data range is too large: " +
                                 std::to_string(opt_field_data_range));
    }
    std::vector<T> data(kEntityCnt);
    T field_val = 0;
    for (size_t i = 0; i < kEntityCnt; ++i) {
        data[i] = field_val++;
        if (field_val >= opt_field_data_range) {
            field_val = 0;
        }
    }
    return data;
}

template <>
auto
PrepareRawFieldData<std::string>(const int64_t opt_field_data_range)
    -> std::vector<std::string> {
    if (opt_field_data_range > std::numeric_limits<char>::max()) {
        throw std::runtime_error("field data range is too large: " +
                                 std::to_string(opt_field_data_range));
    }
    std::vector<std::string> data(kEntityCnt);
    char field_val = 0;
    for (size_t i = 0; i < kEntityCnt; ++i) {
        data[i] = std::to_string(field_val);
        field_val++;
        if (field_val >= opt_field_data_range) {
            field_val = 0;
        }
    }
    return data;
}

template <DataType DT, typename NativeType>
auto
PrepareInsertData(const int64_t opt_field_data_range) -> std::string {
    std::vector<NativeType> data =
        PrepareRawFieldData<NativeType>(opt_field_data_range);
    auto field_data =
        storage::CreateFieldData(DT, DataType::NONE, false, 1, kEntityCnt);
    field_data->FillFieldData(data.data(), kEntityCnt);
    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    insert_data.SetFieldDataMeta(kOptVecFieldDataMeta);
    insert_data.SetTimestamps(0, 100);
    auto serialized_data = insert_data.Serialize(storage::StorageType::Remote);

    auto chunk_manager =
        storage::CreateChunkManager(get_default_local_storage_config());

    std::string path =
        TestLocalPath + "diskann/opt_field/" + std::to_string(kOptFieldId);
    boost::filesystem::remove_all(path);
    chunk_manager->Write(path, serialized_data.data(), serialized_data.size());
    return path;
}

template <DataType DT>
auto
PrepareOptionalField(const std::shared_ptr<DiskFileManagerImpl>& file_manager,
                     const std::string& insert_file_path) -> OptFieldT {
    OptFieldT opt_field;
    std::vector<std::string> insert_files;
    insert_files.emplace_back(insert_file_path);
    opt_field[kOptFieldId] = {
        kOptFieldName, DT, DataType::NONE, insert_files};  // 添加element_type
    return opt_field;
}

void
CheckOptFieldCorrectness(
    const std::string& local_file_path,
    const int64_t opt_field_data_range = kOptFieldDataRange) {
    std::ifstream ifs(local_file_path);
    if (!ifs.is_open()) {
        FAIL() << "open file failed: " << local_file_path << std::endl;
        return;
    }
    uint8_t meta_version;
    uint32_t meta_num_of_fields, num_of_unique_field_data;
    int64_t field_id;
    ifs.read(reinterpret_cast<char*>(&meta_version), sizeof(meta_version));
    EXPECT_EQ(meta_version, 0);
    ifs.read(reinterpret_cast<char*>(&meta_num_of_fields),
             sizeof(meta_num_of_fields));
    EXPECT_EQ(meta_num_of_fields, 1);
    ifs.read(reinterpret_cast<char*>(&field_id), sizeof(field_id));
    EXPECT_EQ(field_id, kOptFieldId);
    ifs.read(reinterpret_cast<char*>(&num_of_unique_field_data),
             sizeof(num_of_unique_field_data));
    EXPECT_EQ(num_of_unique_field_data, opt_field_data_range);

    uint32_t expected_single_category_offset_cnt =
        kEntityCnt / opt_field_data_range;
    uint32_t read_single_category_offset_cnt;
    std::vector<OffsetT> single_category_offsets(
        expected_single_category_offset_cnt);
    for (uint32_t i = 0; i < num_of_unique_field_data; ++i) {
        ifs.read(reinterpret_cast<char*>(&read_single_category_offset_cnt),
                 sizeof(read_single_category_offset_cnt));
        ASSERT_EQ(read_single_category_offset_cnt,
                  expected_single_category_offset_cnt);
        ifs.read(reinterpret_cast<char*>(single_category_offsets.data()),
                 read_single_category_offset_cnt * sizeof(OffsetT));

        OffsetT first_offset = 0;
        if (read_single_category_offset_cnt > 0) {
            first_offset = single_category_offsets[0];
        }
        for (size_t j = 1; j < read_single_category_offset_cnt; ++j) {
            ASSERT_EQ(single_category_offsets[j] % opt_field_data_range,
                      first_offset % opt_field_data_range);
        }
    }
}
}  // namespace

TEST_F(DiskAnnFileManagerTest, FilterValidDataDiskFileSlices) {
    std::vector<std::string> files = {"/remote/index/valid_data_0",
                                      "valid_data_12",
                                      "/remote/index/valid_data",
                                      "/remote/index/valid_data_x",
                                      "/remote/index/not_valid_data_0",
                                      "/remote/index/_mem.index.bin",
                                      "/remote/index/valid_data_0_extra",
                                      "/remote/index/valid_data_"};

    auto filtered = milvus::index::FilterValidDataDiskFileSlices(files);

    ASSERT_EQ(filtered.size(), 2);
    EXPECT_EQ(filtered[0], "/remote/index/valid_data_0");
    EXPECT_EQ(filtered[1], "valid_data_12");
}

TEST_F(DiskAnnFileManagerTest, CacheValidDataDiskFileSlices) {
    auto file_manager = CreateFileManager(cm_, fs_);
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_index_prefix = file_manager->GetLocalIndexObjectPrefix();
    if (local_chunk_manager->Exist(local_index_prefix)) {
        local_chunk_manager->RemoveDir(local_index_prefix);
    }
    local_chunk_manager->CreateDir(local_index_prefix);

    auto valid_data_path =
        local_index_prefix + "/" + milvus::index::VALID_DATA_KEY;
    std::vector<uint8_t> payload = {1, 2, 3, 4, 5, 6, 7, 8, 9};
    local_chunk_manager->CreateFile(valid_data_path);
    local_chunk_manager->Write(valid_data_path, payload.data(), payload.size());

    ASSERT_TRUE(file_manager->AddFile(valid_data_path));
    auto remote_paths_to_size = file_manager->GetRemotePathsToFileSize();
    std::vector<std::string> remote_files;
    remote_files.reserve(remote_paths_to_size.size());
    for (const auto& entry : remote_paths_to_size) {
        remote_files.emplace_back(entry.first);
    }

    auto valid_data_files =
        milvus::index::FilterValidDataDiskFileSlices(remote_files);
    ASSERT_EQ(valid_data_files.size(), remote_files.size());

    local_chunk_manager->Remove(valid_data_path);
    ASSERT_FALSE(local_chunk_manager->Exist(valid_data_path));

    file_manager->CacheIndexToDisk(valid_data_files,
                                   milvus::proto::common::LoadPriority::HIGH);

    ASSERT_TRUE(local_chunk_manager->Exist(valid_data_path));
    ASSERT_EQ(local_chunk_manager->Size(valid_data_path), payload.size());
    std::vector<uint8_t> read_payload(payload.size());
    local_chunk_manager->Read(
        valid_data_path, read_payload.data(), read_payload.size());
    EXPECT_EQ(read_payload, payload);

    local_chunk_manager->Remove(valid_data_path);
    for (const auto& remote_file : remote_files) {
        cm_->Remove(remote_file);
    }
}

TEST_F(DiskAnnFileManagerTest, CacheValidDataMultipleDiskFileSlices) {
    FileSliceSizeGuard slice_size_guard(4);

    auto file_manager = CreateFileManager(cm_, fs_);
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_index_prefix = file_manager->GetLocalIndexObjectPrefix();
    if (local_chunk_manager->Exist(local_index_prefix)) {
        local_chunk_manager->RemoveDir(local_index_prefix);
    }
    local_chunk_manager->CreateDir(local_index_prefix);

    auto valid_data_path =
        local_index_prefix + "/" + milvus::index::VALID_DATA_KEY;
    std::vector<uint8_t> payload(45);
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<uint8_t>(i);
    }
    local_chunk_manager->CreateFile(valid_data_path);
    local_chunk_manager->Write(valid_data_path, payload.data(), payload.size());

    ASSERT_TRUE(file_manager->AddFile(valid_data_path));
    auto remote_paths_to_size = file_manager->GetRemotePathsToFileSize();
    ASSERT_EQ(remote_paths_to_size.size(), 12);

    std::vector<std::string> remote_files;
    remote_files.reserve(remote_paths_to_size.size());
    for (const auto& entry : remote_paths_to_size) {
        remote_files.emplace_back(entry.first);
    }

    auto valid_data_files =
        milvus::index::FilterValidDataDiskFileSlices(remote_files);
    ASSERT_EQ(valid_data_files.size(), remote_files.size());
    std::reverse(valid_data_files.begin(), valid_data_files.end());

    local_chunk_manager->Remove(valid_data_path);
    ASSERT_FALSE(local_chunk_manager->Exist(valid_data_path));

    file_manager->CacheIndexToDisk(valid_data_files,
                                   milvus::proto::common::LoadPriority::HIGH);

    ASSERT_TRUE(local_chunk_manager->Exist(valid_data_path));
    ASSERT_EQ(local_chunk_manager->Size(valid_data_path), payload.size());
    std::vector<uint8_t> read_payload(payload.size());
    local_chunk_manager->Read(
        valid_data_path, read_payload.data(), read_payload.size());
    EXPECT_EQ(read_payload, payload);

    local_chunk_manager->Remove(valid_data_path);
    for (const auto& remote_file : remote_files) {
        cm_->Remove(remote_file);
    }
}

TEST_F(DiskAnnFileManagerTest, LoadStreamIndexCachesOnlyValidDataSidecar) {
    FileSliceSizeGuard slice_size_guard(64);

    constexpr int64_t total_count = 3000;
    constexpr int64_t valid_count = 2400;

    FieldDataMeta field_data_meta = {1, 2, 3003, 100};
    field_data_meta.field_schema.set_nullable(true);
    IndexMeta index_meta = {
        3003, 100, 1000, 1, "test", "vec_field", DataType::VECTOR_FLOAT, 128};
    storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, cm_, fs_);
    auto file_manager =
        std::make_shared<DiskFileManagerImpl>(file_manager_context);
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_index_prefix = file_manager->GetLocalIndexObjectPrefix();

    if (local_chunk_manager->Exist(local_index_prefix)) {
        local_chunk_manager->RemoveDir(local_index_prefix);
    }
    local_chunk_manager->CreateDir(local_index_prefix);

    auto valid_data_path =
        local_index_prefix + "/" + milvus::index::VALID_DATA_KEY;
    auto wire_count = static_cast<uint64_t>(total_count);
    auto bitmap_size = milvus::index::GetValidDataBitmapSize(total_count);
    std::vector<uint8_t> valid_data(sizeof(uint64_t) + bitmap_size, 0);
    std::memcpy(valid_data.data(), &wire_count, sizeof(uint64_t));
    for (int64_t i = 0; i < total_count; ++i) {
        if (i % 5 != 0) {
            valid_data[sizeof(uint64_t) + i / 8] |= (1 << (i % 8));
        }
    }
    local_chunk_manager->CreateFile(valid_data_path);
    local_chunk_manager->Write(
        valid_data_path, valid_data.data(), valid_data.size());

    ASSERT_TRUE(file_manager->AddFile(valid_data_path));
    auto remote_paths_to_size = file_manager->GetRemotePathsToFileSize();
    ASSERT_EQ(remote_paths_to_size.size(), (valid_data.size() + 63) / 64);
    ASSERT_GT(remote_paths_to_size.size(), 1);
    std::vector<std::string> index_files = {"remote/index/_mem.index.bin"};
    for (const auto& remote_path_to_size : remote_paths_to_size) {
        index_files.emplace_back(remote_path_to_size.first);
    }
    ASSERT_EQ(milvus::index::FilterValidDataDiskFileSlices(index_files).size(),
              remote_paths_to_size.size());
    auto cache_files =
        milvus::index::GetCacheFilesForDiskIndexLoad(index_files, true);
    ASSERT_EQ(cache_files.size(), remote_paths_to_size.size());

    local_chunk_manager->Remove(valid_data_path);
    ASSERT_FALSE(local_chunk_manager->Exist(valid_data_path));

    file_manager->CacheIndexToDisk(cache_files,
                                   milvus::proto::common::LoadPriority::HIGH);

    EXPECT_FALSE(
        local_chunk_manager->Exist(local_index_prefix + "/_mem.index.bin"));
    ASSERT_TRUE(local_chunk_manager->Exist(valid_data_path));
    ASSERT_EQ(local_chunk_manager->Size(valid_data_path), valid_data.size());
    std::vector<uint8_t> cached_valid_data(valid_data.size());
    local_chunk_manager->Read(
        valid_data_path, cached_valid_data.data(), cached_valid_data.size());
    EXPECT_EQ(cached_valid_data, valid_data);

    uint64_t cached_wire_count = 0;
    std::memcpy(&cached_wire_count, cached_valid_data.data(), sizeof(uint64_t));
    ASSERT_EQ(milvus::index::FromValidDataCount(cached_wire_count),
              total_count);
    auto created = knowhere::IndexFactory::Instance().Create<float>(
        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        knowhere::Version::GetCurrentVersion().VersionNumber());
    ASSERT_TRUE(created.has_value());
    auto loaded = std::move(created.value());
    const auto input = index::MakeNullableLoadInput(
        index::ValidDataView{true,
                             static_cast<size_t>(total_count),
                             cached_valid_data.data() + sizeof(uint64_t)});
    ASSERT_TRUE(input.validity.has_value());
    ASSERT_EQ(loaded.ImportValidity(*input.validity),
              knowhere::Status::success);
    EXPECT_TRUE(loaded.HasValidity().value());
    EXPECT_EQ(loaded.LogicalCount().value(), total_count);
    EXPECT_EQ(loaded.ValidCount().value(), valid_count);
    EXPECT_EQ(file_manager_context.indexMeta.dim, 128);

    local_chunk_manager->Remove(valid_data_path);
    for (const auto& remote_path_to_size : remote_paths_to_size) {
        cm_->Remove(remote_path_to_size.first);
    }
}

TEST_F(DiskAnnFileManagerTest, CacheOptFieldToDiskOptFieldMoreThanOne) {
    auto file_manager = CreateFileManager(cm_, fs_);
    const auto insert_file_path =
        PrepareInsertData<DataType::INT64, int64_t>(kOptFieldDataRange);
    OptFieldT opt_fields =
        PrepareOptionalField<DataType::INT64>(file_manager, insert_file_path);
    opt_fields[kOptFieldId + 1] = {kOptFieldName + "second",
                                   DataType::INT64,
                                   DataType::NONE,
                                   {insert_file_path}};  // 添加element_type
    milvus::Config config;
    config[VEC_OPT_FIELDS] = opt_fields;
    EXPECT_THROW(file_manager->CacheOptFieldToDisk(config), SegcoreError);
}

TEST_F(DiskAnnFileManagerTest, CacheOptFieldToDiskSpaceCorrect) {
    auto file_manager = CreateFileManager(cm_, fs_);
    const auto insert_file_path =
        PrepareInsertData<DataType::INT64, int64_t>(kOptFieldDataRange);
    auto opt_fields =
        PrepareOptionalField<DataType::INT64>(file_manager, insert_file_path);
    milvus::Config config;
    config[VEC_OPT_FIELDS] = opt_fields;
    auto res = file_manager->CacheOptFieldToDisk(config);
    ASSERT_FALSE(res.empty());
    CheckOptFieldCorrectness(res);
}

#define TEST_TYPE(NAME, TYPE, NATIVE_TYPE, RANGE)                            \
    TEST_F(DiskAnnFileManagerTest, CacheOptFieldToDiskCorrect##NAME) {       \
        auto file_manager = CreateFileManager(cm_, fs_);                     \
        auto insert_file_path = PrepareInsertData<TYPE, NATIVE_TYPE>(RANGE); \
        auto opt_fields =                                                    \
            PrepareOptionalField<TYPE>(file_manager, insert_file_path);      \
        milvus::Config config;                                               \
        config[VEC_OPT_FIELDS] = opt_fields;                                 \
        auto res = file_manager->CacheOptFieldToDisk(config);                \
        ASSERT_FALSE(res.empty());                                           \
        CheckOptFieldCorrectness(res, RANGE);                                \
    };

TEST_TYPE(INT8, DataType::INT8, int8_t, 100);
TEST_TYPE(INT16, DataType::INT16, int16_t, kOptFieldDataRange);
TEST_TYPE(INT32, DataType::INT32, int32_t, kOptFieldDataRange);
TEST_TYPE(INT64, DataType::INT64, int64_t, kOptFieldDataRange);
TEST_TYPE(FLOAT, DataType::FLOAT, float, kOptFieldDataRange);
TEST_TYPE(DOUBLE, DataType::DOUBLE, double, kOptFieldDataRange);
TEST_TYPE(STRING, DataType::STRING, std::string, 100);
TEST_TYPE(VARCHAR, DataType::VARCHAR, std::string, 100);

#undef TEST_TYPE

TEST_F(DiskAnnFileManagerTest, CacheOptFieldToDiskOnlyOneCategory) {
    auto file_manager = CreateFileManager(cm_, fs_);
    {
        const auto insert_file_path =
            PrepareInsertData<DataType::INT64, int64_t>(1);
        auto opt_fields = PrepareOptionalField<DataType::INT64>(
            file_manager, insert_file_path);
        milvus::Config config;
        config[VEC_OPT_FIELDS] = opt_fields;
        auto res = file_manager->CacheOptFieldToDisk(config);
        ASSERT_TRUE(res.empty());
    }
}

TEST_F(DiskAnnFileManagerTest, CacheSparseRawDataKeepsLargestBatchDimension) {
    const auto type = DataType::VECTOR_SPARSE_U32_F32;
    FieldDataMeta field_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "test", "sparse", type, 0};
    DiskFileManagerImpl manager(
        storage::FileManagerContext(field_meta, index_meta, cm_, fs_));
    std::vector<std::string> paths;
    for (const uint32_t batch_dim : {17U, 4097U, 33U, 9U}) {
        knowhere::sparse::SparseRow<float> row(1);
        row.set_at(0, batch_dim - 1, 1.0f);
        auto data = storage::CreateFieldData(type, DataType::NONE, false, 1);
        data->FillFieldData(&row, 1);
        auto payload_reader = std::make_shared<storage::PayloadReader>(data);
        storage::InsertData insert(payload_reader);
        insert.SetFieldDataMeta(field_meta);
        insert.SetTimestamps(0, 100);
        auto bytes = insert.Serialize(storage::StorageType::Remote);
        paths.push_back(TestLocalPath + "diskann/sparse_batches/" +
                        std::to_string(paths.size()));
        cm_->Write(paths.back(), bytes.data(), bytes.size());
    }
    milvus::Config config;
    config[INSERT_FILES_KEY] = paths;
    const auto cached =
        manager.CacheRawDataToDisk<knowhere::sparse_u32_f32>(config);
    EXPECT_EQ(cached.dim, 4097);
    auto local = LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    uint32_t header[2] = {};
    local->Read(cached.path, 0, header, sizeof(header));
    EXPECT_EQ(header[0], paths.size());
    EXPECT_EQ(header[1], 4097U);
    local->Remove(cached.path);
    for (const auto& path : paths) {
        cm_->Remove(path);
    }
}

TEST_F(DiskAnnFileManagerTest, CacheRawDataToDiskNullableVector) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 1000;

    struct VectorTypeInfo {
        DataType data_type;
        std::string type_name;
        size_t element_size;
        bool is_sparse;
    };

    std::vector<VectorTypeInfo> vector_types = {
        {DataType::VECTOR_FLOAT, "FLOAT", sizeof(float), false},
        {DataType::VECTOR_FLOAT16, "FLOAT16", sizeof(knowhere::fp16), false},
        {DataType::VECTOR_BFLOAT16, "BFLOAT16", sizeof(knowhere::bf16), false},
        {DataType::VECTOR_INT8, "INT8", sizeof(int8_t), false},
        {DataType::VECTOR_BINARY, "BINARY", dim / 8, false},
        {DataType::VECTOR_SPARSE_U32_F32, "SPARSE", 0, true}};

    for (const auto& vec_type : vector_types) {
        for (int null_percent : {0, 20, 100}) {
            int64_t valid_count = num_rows * (100 - null_percent) / 100;

            std::vector<uint8_t> valid_data((num_rows + 7) / 8, 0);
            for (int64_t i = 0; i < valid_count; ++i) {
                valid_data[i >> 3] |= (1 << (i & 0x07));
            }

            FieldDataPtr field_data;
            std::vector<uint8_t> vec_data;
            std::unique_ptr<knowhere::sparse::SparseRow<float>[]> sparse_vecs;

            if (vec_type.is_sparse) {
                const int64_t sparse_dim = 1000;
                const float sparse_density = 0.1;
                sparse_vecs = milvus::segcore::GenerateRandomSparseFloatVector(
                    valid_count, sparse_dim, sparse_density);

                field_data =
                    storage::CreateFieldData(DataType::VECTOR_SPARSE_U32_F32,
                                             DataType::NONE,
                                             true,
                                             sparse_dim,
                                             num_rows);
                auto field_data_impl = std::dynamic_pointer_cast<
                    milvus::FieldData<milvus::SparseFloatVector>>(field_data);
                field_data_impl->FillFieldData(
                    sparse_vecs.get(), valid_data.data(), num_rows, 0);
            } else {
                if (vec_type.data_type == DataType::VECTOR_BINARY) {
                    vec_data.resize(valid_count * dim / 8);
                } else {
                    vec_data.resize(valid_count * dim * vec_type.element_size);
                }
                for (size_t i = 0; i < vec_data.size(); ++i) {
                    vec_data[i] = static_cast<uint8_t>(i % 256);
                }

                field_data = storage::CreateFieldData(
                    vec_type.data_type, DataType::NONE, true, dim);

                if (vec_type.data_type == DataType::VECTOR_FLOAT) {
                    auto impl = std::dynamic_pointer_cast<
                        milvus::FieldData<milvus::FloatVector>>(field_data);
                    impl->FillFieldData(
                        vec_data.data(), valid_data.data(), num_rows, 0);
                } else if (vec_type.data_type == DataType::VECTOR_FLOAT16) {
                    auto impl = std::dynamic_pointer_cast<
                        milvus::FieldData<milvus::Float16Vector>>(field_data);
                    impl->FillFieldData(
                        vec_data.data(), valid_data.data(), num_rows, 0);
                } else if (vec_type.data_type == DataType::VECTOR_BFLOAT16) {
                    auto impl = std::dynamic_pointer_cast<
                        milvus::FieldData<milvus::BFloat16Vector>>(field_data);
                    impl->FillFieldData(
                        vec_data.data(), valid_data.data(), num_rows, 0);
                } else if (vec_type.data_type == DataType::VECTOR_INT8) {
                    auto impl = std::dynamic_pointer_cast<
                        milvus::FieldData<milvus::Int8Vector>>(field_data);
                    impl->FillFieldData(
                        vec_data.data(), valid_data.data(), num_rows, 0);
                } else if (vec_type.data_type == DataType::VECTOR_BINARY) {
                    auto impl = std::dynamic_pointer_cast<
                        milvus::FieldData<milvus::BinaryVector>>(field_data);
                    impl->FillFieldData(
                        vec_data.data(), valid_data.data(), num_rows, 0);
                }
            }

            ASSERT_EQ(field_data->get_num_rows(), num_rows);
            ASSERT_EQ(field_data->get_valid_rows(), valid_count);

            auto payload_reader =
                std::make_shared<milvus::storage::PayloadReader>(field_data);
            storage::InsertData insert_data(payload_reader);
            FieldDataMeta field_data_meta = {
                collection_id, partition_id, segment_id, field_id};
            insert_data.SetFieldDataMeta(field_data_meta);
            insert_data.SetTimestamps(0, 100);

            auto serialized_data =
                insert_data.Serialize(storage::StorageType::Remote);

            std::string insert_file_path = TestLocalPath + "diskann/nullable_" +
                                           vec_type.type_name + "_" +
                                           std::to_string(null_percent);
            boost::filesystem::remove_all(insert_file_path);
            cm_->Write(insert_file_path,
                       serialized_data.data(),
                       serialized_data.size());

            if (vec_type.is_sparse) {
                int64_t file_size = cm_->Size(insert_file_path);
                std::vector<uint8_t> buffer(file_size);
                cm_->Read(insert_file_path, buffer.data(), file_size);

                std::shared_ptr<uint8_t[]> serialized_data_ptr(
                    buffer.data(), [&](uint8_t*) {});
                auto new_insert_data = storage::DeserializeFileData(
                    serialized_data_ptr, buffer.size());
                ASSERT_EQ(new_insert_data->GetCodecType(),
                          storage::InsertDataType);

                auto new_payload = new_insert_data->GetFieldData();
                ASSERT_TRUE(new_payload->get_data_type() ==
                            DataType::VECTOR_SPARSE_U32_F32);
                ASSERT_EQ(new_payload->get_num_rows(), num_rows)
                    << "num_rows mismatch for " << vec_type.type_name
                    << " with null_percent=" << null_percent;
                ASSERT_EQ(new_payload->get_valid_rows(), valid_count)
                    << "valid_rows mismatch for " << vec_type.type_name
                    << " with null_percent=" << null_percent;
                ASSERT_TRUE(new_payload->IsNullable());

                for (int i = 0; i < num_rows; ++i) {
                    if (i < valid_count) {
                        ASSERT_TRUE(new_payload->is_valid(i))
                            << "Row " << i
                            << " should be valid for null_percent="
                            << null_percent;

                        auto original = &sparse_vecs[i];
                        auto new_vec =
                            static_cast<const knowhere::sparse::SparseRow<
                                milvus::SparseValueType>*>(
                                new_payload->RawValue(i));
                        ASSERT_EQ(original->size(), new_vec->size())
                            << "Size mismatch at row " << i
                            << " for null_percent=" << null_percent;

                        for (size_t j = 0; j < original->size(); ++j) {
                            ASSERT_EQ((*original)[j].id, (*new_vec)[j].id)
                                << "ID mismatch at row " << i << ", element "
                                << j << " for null_percent=" << null_percent;
                            ASSERT_EQ((*original)[j].val, (*new_vec)[j].val)
                                << "Value mismatch at row " << i << ", element "
                                << j << " for null_percent=" << null_percent;
                        }
                    } else {
                        ASSERT_FALSE(new_payload->is_valid(i))
                            << "Row " << i
                            << " should be null for null_percent="
                            << null_percent;
                    }
                }
            } else {
                IndexMeta index_meta = {segment_id,
                                        field_id,
                                        1000,
                                        1,
                                        "test",
                                        "vec_field",
                                        vec_type.data_type,
                                        dim};
                auto file_manager = std::make_shared<DiskFileManagerImpl>(
                    storage::FileManagerContext(
                        field_data_meta, index_meta, cm_, fs_));

                milvus::Config config;
                config[INSERT_FILES_KEY] =
                    std::vector<std::string>{insert_file_path};

                std::string local_data_path;
                if (vec_type.data_type == DataType::VECTOR_FLOAT) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<float>(config).path;
                } else if (vec_type.data_type == DataType::VECTOR_INT8) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<int8_t>(config).path;
                } else if (vec_type.data_type == DataType::VECTOR_FLOAT16) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<knowhere::fp16>(config)
                            .path;
                } else if (vec_type.data_type == DataType::VECTOR_BFLOAT16) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<knowhere::bf16>(config)
                            .path;
                } else if (vec_type.data_type == DataType::VECTOR_BINARY) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<uint8_t>(config).path;
                }

                ASSERT_FALSE(local_data_path.empty())
                    << "Failed for " << vec_type.type_name
                    << " with null_percent=" << null_percent;

                auto local_chunk_manager =
                    LocalChunkManagerSingleton::GetInstance().GetChunkManager();
                uint32_t read_num_rows = 0;
                uint32_t read_dim = 0;
                local_chunk_manager->Read(
                    local_data_path, 0, &read_num_rows, sizeof(read_num_rows));
                local_chunk_manager->Read(local_data_path,
                                          sizeof(read_num_rows),
                                          &read_dim,
                                          sizeof(read_dim));

                EXPECT_EQ(read_num_rows, valid_count)
                    << "Mismatch for " << vec_type.type_name
                    << " with null_percent=" << null_percent;
                EXPECT_EQ(read_dim, dim);

                size_t bytes_per_vector =
                    (vec_type.data_type == DataType::VECTOR_BINARY)
                        ? (dim / 8)
                        : (dim * vec_type.element_size);
                auto data_size = read_num_rows * bytes_per_vector;
                std::vector<uint8_t> buffer(data_size);
                local_chunk_manager->Read(
                    local_data_path,
                    sizeof(read_num_rows) + sizeof(read_dim),
                    buffer.data(),
                    data_size);

                EXPECT_EQ(buffer.size(), vec_data.size())
                    << "Data size mismatch for " << vec_type.type_name;
                for (size_t i = 0; i < std::min(buffer.size(), vec_data.size());
                     ++i) {
                    EXPECT_EQ(buffer[i], vec_data[i])
                        << "Data mismatch at byte " << i << " for "
                        << vec_type.type_name
                        << " with null_percent=" << null_percent;
                }

                local_chunk_manager->Remove(local_data_path);
            }

            cm_->Remove(insert_file_path);
        }
    }
}

TEST_F(DiskAnnFileManagerTest, LocalPathGenerationIsPerFileManager) {
    auto fm1 = CreateFileManager(cm_, fs_);
    auto fm2 = CreateFileManager(cm_, fs_);

    EXPECT_NE(fm1->GetLocalIndexObjectPrefix(),
              fm2->GetLocalIndexObjectPrefix());
    EXPECT_NE(fm1->GetLocalTempIndexObjectPrefix(),
              fm2->GetLocalTempIndexObjectPrefix());
    EXPECT_NE(fm1->GetLocalTextIndexPrefix(), fm2->GetLocalTextIndexPrefix());
    EXPECT_NE(fm1->GetLocalTempTextIndexPrefix(),
              fm2->GetLocalTempTextIndexPrefix());
    EXPECT_NE(fm1->GetLocalJsonStatsPrefix(), fm2->GetLocalJsonStatsPrefix());
    EXPECT_NE(fm1->GetLocalTempJsonStatsPrefix(),
              fm2->GetLocalTempJsonStatsPrefix());
    EXPECT_NE(fm1->GetLocalNgramIndexPrefix(), fm2->GetLocalNgramIndexPrefix());
    EXPECT_NE(fm1->GetLocalTempNgramIndexPrefix(),
              fm2->GetLocalTempNgramIndexPrefix());
    EXPECT_NE(fm1->GetLocalRawDataObjectPrefix(),
              fm2->GetLocalRawDataObjectPrefix());

    EXPECT_EQ(fm1->GetRemoteIndexObjectPrefix(),
              fm2->GetRemoteIndexObjectPrefix());
    EXPECT_EQ(fm1->GetRemoteTextLogPrefix(), fm2->GetRemoteTextLogPrefix());
}

TEST_F(DiskAnnFileManagerTest, LocalPathGenerationUsesLeafFolderName) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto file_manager = CreateFileManager(cm_, fs_);
    auto generated_prefix = file_manager->GetLocalIndexObjectPrefix();
    auto legacy_prefix = GenIndexPathPrefix(local_chunk_manager,
                                            1000,
                                            1,
                                            kOptVecFieldDataMeta.segment_id,
                                            kOptVecFieldDataMeta.field_id,
                                            false);

    auto generated_path =
        boost::filesystem::path(StripTrailingPathSeparators(generated_prefix));
    auto legacy_path =
        boost::filesystem::path(StripTrailingPathSeparators(legacy_prefix));

    EXPECT_EQ(generated_path.parent_path(), legacy_path.parent_path());
    EXPECT_TRUE(StartsWith(generated_path.filename().string(),
                           legacy_path.filename().string() + "_"));
    EXPECT_FALSE(StartsWith(generated_prefix, legacy_prefix));

    auto legacy_file = legacy_prefix + "old_generation/index_data";
    auto generated_file = generated_prefix + "index_data";
    local_chunk_manager->CreateFile(legacy_file);
    local_chunk_manager->CreateFile(generated_file);
    ASSERT_TRUE(local_chunk_manager->Exist(legacy_file));
    ASSERT_TRUE(local_chunk_manager->Exist(generated_file));

    local_chunk_manager->RemoveDir(legacy_prefix);
    EXPECT_FALSE(local_chunk_manager->Exist(legacy_file));
    EXPECT_TRUE(local_chunk_manager->Exist(generated_file));
}

TEST_F(DiskAnnFileManagerTest, FileCleanupKeepsOtherGeneration) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();

    std::string fm1_file;
    std::string fm2_file;
    {
        auto fm1 = CreateFileManager(cm_, fs_);
        auto fm2 = CreateFileManager(cm_, fs_);
        fm1_file = fm1->GetLocalIndexObjectPrefix() + "index_data";
        fm2_file = fm2->GetLocalIndexObjectPrefix() + "index_data";

        local_chunk_manager->CreateFile(fm1_file);
        local_chunk_manager->CreateFile(fm2_file);
        EXPECT_TRUE(local_chunk_manager->Exist(fm1_file));
        EXPECT_TRUE(local_chunk_manager->Exist(fm2_file));

        fm1.reset();
        EXPECT_FALSE(local_chunk_manager->Exist(fm1_file));
        EXPECT_TRUE(local_chunk_manager->Exist(fm2_file));
    }

    EXPECT_FALSE(local_chunk_manager->Exist(fm2_file));
}

TEST_F(DiskAnnFileManagerTest,
       FileCleanupKeepsOtherGenerationAcrossAllLocalPrefixes) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();

    std::vector<std::string> fm2_files;
    {
        auto fm1 = CreateFileManager(cm_, fs_);
        auto fm2 = CreateFileManager(cm_, fs_);

        const std::vector<std::pair<std::string, std::string>> fm1_files = {
            {fm1->GetLocalIndexObjectPrefix() + "index_data",
             fm2->GetLocalIndexObjectPrefix() + "index_data"},
            {fm1->GetLocalTextIndexPrefix() + "text_log_data",
             fm2->GetLocalTextIndexPrefix() + "text_log_data"},
            {fm1->GetLocalJsonStatsSharedIndexPrefix() + "shared_index_data",
             fm2->GetLocalJsonStatsSharedIndexPrefix() + "shared_index_data"},
            {fm1->GetLocalJsonStatsPrefix() + "meta.json",
             fm2->GetLocalJsonStatsPrefix() + "meta.json"},
            {fm1->GetLocalNgramIndexPrefix() + "ngram_index_data",
             fm2->GetLocalNgramIndexPrefix() + "ngram_index_data"},
            {fm1->GetLocalRawDataObjectPrefix() + "raw_data",
             fm2->GetLocalRawDataObjectPrefix() + "raw_data"},
        };

        for (const auto& [fm1_file, fm2_file] : fm1_files) {
            local_chunk_manager->CreateFile(fm1_file);
            local_chunk_manager->CreateFile(fm2_file);
            ASSERT_TRUE(local_chunk_manager->Exist(fm1_file));
            ASSERT_TRUE(local_chunk_manager->Exist(fm2_file));
            fm2_files.push_back(fm2_file);
        }

        fm1.reset();
        for (const auto& [fm1_file, fm2_file] : fm1_files) {
            EXPECT_FALSE(local_chunk_manager->Exist(fm1_file));
            EXPECT_TRUE(local_chunk_manager->Exist(fm2_file));
        }
    }

    for (const auto& fm2_file : fm2_files) {
        EXPECT_FALSE(local_chunk_manager->Exist(fm2_file));
    }
}

TEST_F(DiskAnnFileManagerTest, DirectoryLeaseDefersCleanupUntilRelease) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto file_manager = CreateFileManager(cm_, fs_);
    auto local_index_prefix = file_manager->GetLocalIndexObjectPrefix();
    auto local_index_file = local_index_prefix + "index_data";

    {
        auto lease =
            file_manager->AcquireLocalDirWriteLease(local_index_prefix);
        ASSERT_TRUE(lease);
        local_chunk_manager->CreateFile(local_index_file);
        ASSERT_TRUE(local_chunk_manager->Exist(local_index_file));

        file_manager->RemoveIndexFiles();
        EXPECT_TRUE(local_chunk_manager->Exist(local_index_file));
    }

    EXPECT_FALSE(local_chunk_manager->Exist(local_index_file));
}

TEST_F(DiskAnnFileManagerTest, RawDataDirectoryLeaseDefersCleanupUntilRelease) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto file_manager = CreateFileManager(cm_, fs_);
    auto local_raw_data_prefix = file_manager->GetLocalRawDataObjectPrefix();
    auto local_raw_data_file = local_raw_data_prefix + "raw_data";

    {
        auto lease =
            file_manager->AcquireLocalDirWriteLease(local_raw_data_prefix);
        ASSERT_TRUE(lease);
        local_chunk_manager->CreateFile(local_raw_data_file);
        ASSERT_TRUE(local_chunk_manager->Exist(local_raw_data_file));

        file_manager->RemoveRawDataFiles();
        EXPECT_TRUE(local_chunk_manager->Exist(local_raw_data_file));
    }

    EXPECT_FALSE(local_chunk_manager->Exist(local_raw_data_file));
}

TEST_F(DiskAnnFileManagerTest, DirectoryLeaseRejectsNewWritersAfterCleanup) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto file_manager = CreateFileManager(cm_, fs_);
    auto local_index_prefix = file_manager->GetLocalIndexObjectPrefix();
    auto local_index_file = local_index_prefix + "index_data";

    {
        auto lease =
            file_manager->AcquireLocalDirWriteLease(local_index_prefix);
        ASSERT_TRUE(lease);
        local_chunk_manager->CreateFile(local_index_file);
        ASSERT_TRUE(local_chunk_manager->Exist(local_index_file));

        file_manager->RemoveIndexFiles();
        EXPECT_THROW(
            {
                auto blocked =
                    file_manager->AcquireLocalDirWriteLease(local_index_prefix);
                (void)blocked;
            },
            SegcoreError);
    }

    EXPECT_THROW(
        {
            auto blocked =
                file_manager->AcquireLocalDirWriteLease(local_index_prefix);
            (void)blocked;
        },
        SegcoreError);
    EXPECT_FALSE(local_chunk_manager->Exist(local_index_file));
}

TEST_F(DiskAnnFileManagerTest,
       RawDataDirectoryLeaseRejectsNewWritersAfterCleanup) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto file_manager = CreateFileManager(cm_, fs_);
    auto local_raw_data_prefix = file_manager->GetLocalRawDataObjectPrefix();
    auto local_raw_data_file = local_raw_data_prefix + "raw_data";

    {
        auto lease =
            file_manager->AcquireLocalDirWriteLease(local_raw_data_prefix);
        ASSERT_TRUE(lease);
        local_chunk_manager->CreateFile(local_raw_data_file);
        ASSERT_TRUE(local_chunk_manager->Exist(local_raw_data_file));

        file_manager->RemoveRawDataFiles();
        EXPECT_THROW(
            {
                auto blocked = file_manager->AcquireLocalDirWriteLease(
                    local_raw_data_prefix);
                (void)blocked;
            },
            SegcoreError);
    }

    EXPECT_THROW(
        {
            auto blocked =
                file_manager->AcquireLocalDirWriteLease(local_raw_data_prefix);
            (void)blocked;
        },
        SegcoreError);
    EXPECT_FALSE(local_chunk_manager->Exist(local_raw_data_file));
}

TEST_F(DiskAnnFileManagerTest, FileCleanup) {
    std::string local_index_file_path;
    std::string local_text_index_file_path;
    std::string local_json_stats_file_path;

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();

    {
        auto file_manager = CreateFileManager(cm_, fs_);

        auto random_file_suffix = std::to_string(rand());
        local_text_index_file_path =
            file_manager->GetLocalTextIndexPrefix() + random_file_suffix;
        local_index_file_path =
            file_manager->GetLocalIndexObjectPrefix() + random_file_suffix;
        local_json_stats_file_path =
            file_manager->GetLocalJsonStatsPrefix() + random_file_suffix;

        local_chunk_manager->CreateFile(local_text_index_file_path);
        local_chunk_manager->CreateFile(local_index_file_path);
        local_chunk_manager->CreateFile(local_json_stats_file_path);

        // verify these files exist
        EXPECT_TRUE(
            file_manager->IsExisted(local_text_index_file_path).value());
        EXPECT_TRUE(file_manager->IsExisted(local_index_file_path).value());
        EXPECT_TRUE(
            file_manager->IsExisted(local_json_stats_file_path).value());
    }

    // verify these files not exist
    EXPECT_FALSE(local_chunk_manager->Exist(local_text_index_file_path));
    EXPECT_FALSE(local_chunk_manager->Exist(local_index_file_path));
    EXPECT_FALSE(local_chunk_manager->Exist(local_json_stats_file_path));
}

TEST_F(DiskAnnFileManagerTest, CacheRawDataToDiskValidDataFile) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 100;
    const int64_t null_percent = 20;  // 20% null
    const int64_t valid_count = num_rows * (100 - null_percent) / 100;

    std::vector<uint8_t> valid_data((num_rows + 7) / 8, 0);
    for (int64_t i = 0; i < valid_count; ++i) {
        valid_data[i >> 3] |= (1 << (i & 0x07));
    }

    std::vector<float> vec_data(valid_count * dim);
    for (size_t i = 0; i < vec_data.size(); ++i) {
        vec_data[i] = static_cast<float>(i % 100);
    }

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, true, dim);
    auto field_data_impl =
        std::dynamic_pointer_cast<milvus::FieldData<milvus::FloatVector>>(
            field_data);
    field_data_impl->FillFieldData(
        vec_data.data(), valid_data.data(), num_rows, 0);

    ASSERT_EQ(field_data->get_num_rows(), num_rows);
    ASSERT_EQ(field_data->get_valid_rows(), valid_count);
    ASSERT_TRUE(field_data->IsNullable());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    FieldDataMeta field_data_meta = {
        collection_id, partition_id, segment_id, field_id};
    field_data_meta.field_schema.set_nullable(true);
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_data = insert_data.Serialize(storage::StorageType::Remote);

    std::string insert_file_path = TestLocalPath + "diskann/valid_data_test";
    boost::filesystem::remove_all(insert_file_path);
    cm_->Write(
        insert_file_path, serialized_data.data(), serialized_data.size());

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1000,
                            1,
                            "test",
                            "vec_field",
                            DataType::VECTOR_FLOAT,
                            dim};
    auto file_manager = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_));

    std::string valid_data_path =
        TestLocalPath + "diskann/valid_data_test_output";
    boost::filesystem::remove_all(valid_data_path);

    milvus::Config config;
    config[INSERT_FILES_KEY] = std::vector<std::string>{insert_file_path};
    config[index::VALID_DATA_PATH_KEY] = valid_data_path;

    auto cached_data = file_manager->CacheRawDataToDisk<float>(config);
    const auto& local_data_path = cached_data.path;
    ASSERT_FALSE(local_data_path.empty());

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();

    ASSERT_TRUE(local_chunk_manager->Exist(valid_data_path))
        << "valid_data file should be created for nullable field";

    uint64_t read_total_num_rows = 0;
    local_chunk_manager->Read(
        valid_data_path, 0, &read_total_num_rows, sizeof(uint64_t));
    EXPECT_EQ(read_total_num_rows, num_rows)
        << "total_num_rows should match original num_rows";

    size_t bitmap_size = (num_rows + 7) / 8;
    std::vector<uint8_t> read_bitmap(bitmap_size);
    local_chunk_manager->Read(
        valid_data_path, sizeof(uint64_t), read_bitmap.data(), bitmap_size);

    EXPECT_EQ(cached_data.rows, valid_count);
    EXPECT_EQ(cached_data.dim, dim);
    EXPECT_EQ(cached_data.valid_data_count, read_total_num_rows);
    EXPECT_EQ(cached_data.validity, read_bitmap);

    // Verify bitmap content
    for (int64_t i = 0; i < num_rows; ++i) {
        bool expected_valid = (i < valid_count);
        bool actual_valid = (read_bitmap[i / 8] >> (i % 8)) & 1;
        EXPECT_EQ(actual_valid, expected_valid)
            << "Validity mismatch at row " << i;
    }

    local_chunk_manager->Remove(local_data_path);
    local_chunk_manager->Remove(valid_data_path);
    cm_->Remove(insert_file_path);
}

enum class SparseDiskBuildCase { AllNullBinlog, MixedBinlog, AllNullDataset };

class NullableSparseDiskBuildTest
    : public DiskAnnFileManagerTest,
      public testing::WithParamInterface<SparseDiskBuildCase> {};

TEST_P(NullableSparseDiskBuildTest, BuildAndLoadWithUnknownDimension) {
    const auto build_case = GetParam();
    const bool all_null = build_case != SparseDiskBuildCase::MixedBinlog;
    const char* index_type = "SPARSE_INVERTED_INDEX_TIERED";
    if (!knowhere::IndexFactory::GetIndexFeatures().count(index_type)) {
        if (!all_null) {
            GTEST_SKIP() << "Tiered sparse index unavailable";
        }
        // The disk wrapper handles all-null segments using only the ID map.
        index_type = knowhere::IndexEnum::INDEX_SPARSE_INVERTED_INDEX;
    }
    constexpr int64_t logical_rows = 9;
    constexpr int64_t dim = 30109;
    constexpr auto type = DataType::VECTOR_SPARSE_U32_F32;
    const int64_t segment_id = 3100 + static_cast<int>(build_case);
    FieldDataMeta field_meta = {1, 2, segment_id, 100};
    field_meta.field_schema.set_data_type(ToProtoDataType(type));
    field_meta.field_schema.set_nullable(true);
    IndexMeta index_meta = {
        segment_id, 100, 1000, 1, "test", "sparse", type, -1};
    storage::FileManagerContext context(field_meta, index_meta, cm_, fs_);
    const auto version = knowhere::Version::GetMaximumVersion().VersionNumber();
    using SparseDiskIndex =
        milvus::index::VectorDiskAnnIndex<knowhere::sparse_u32_f32>;

    const uint8_t valid[] = {static_cast<uint8_t>(all_null ? 0 : 0b10010), 0};
    const auto path = TestLocalPath + "diskann/nullable_sparse/" +
                      std::to_string(segment_id) + "/1";
    std::vector<std::string> files;
    auto cleanup = folly::makeGuard([&] {
        if (build_case != SparseDiskBuildCase::AllNullDataset) {
            cm_->Remove(path);
        }
        for (const auto& file : files) {
            cm_->Remove(file);
        }
    });
    {
        SparseDiskIndex built(
            DataType::NONE, index_type, knowhere::metric::IP, version, context);
        milvus::Config config;
        config[milvus::index::METRIC_TYPE] = knowhere::metric::IP;
        if (build_case == SparseDiskBuildCase::AllNullDataset) {
            auto dataset = knowhere::GenDataSet(0, 0, nullptr);
            dataset->SetIsSparse(true);
            dataset->SetIdMapData(
                knowhere::IdMapData::FromValidBitmap(valid, logical_rows));
            built.BuildWithDataset(dataset, config);
        } else {
            knowhere::sparse::SparseRow<float> rows[] = {
                knowhere::sparse::SparseRow<float>(1),
                knowhere::sparse::SparseRow<float>(1)};
            rows[0].set_at(0, dim - 1, 1.0F);
            rows[1].set_at(0, 2, 1.0F);
            auto data = storage::CreateFieldData(type, DataType::NONE, true, 1);
            data->FillFieldData(
                all_null ? nullptr : rows, valid, logical_rows, 0);
            auto reader = std::make_shared<storage::PayloadReader>(data);
            storage::InsertData insert(reader);
            insert.SetFieldDataMeta(field_meta);
            insert.SetTimestamps(0, 100);
            auto bytes = insert.Serialize(storage::StorageType::Remote);
            cm_->Write(path, bytes.data(), bytes.size());
            config[DIM_KEY] = -1;
            config[INSERT_FILES_KEY] = std::vector<std::string>{path};
            built.Prepare(config);
            ASSERT_TRUE(built.TryReserveBuild(config));
            built.Build(config);
        }
        if (all_null) {
            EXPECT_EQ(built.GetDim(), 0);
        }
        files = built.Upload(config)->GetIndexFiles();
    }
    if (all_null) {
        ASSERT_EQ(files.size(), 1);
        EXPECT_TRUE(milvus::index::IsValidDataDiskFileSlice(files.front()));
    }
    knowhere::sparse::SparseRow<float> row(1);
    row.set_at(0, dim - 1, 1.0F);
    auto query = knowhere::GenDataSet(1, dim, &row);
    query->SetIsSparse(true);
    for (bool omit_dim : {false, true}) {
        SCOPED_TRACE(omit_dim);
        milvus::Config config;
        config["index_files"] = files;
        config[milvus::index::METRIC_TYPE] = knowhere::metric::IP;
        if (!omit_dim) {
            config[DIM_KEY] = -1;
        }
        SparseDiskIndex loaded(
            DataType::NONE, index_type, knowhere::metric::IP, version, context);
        loaded.Load(milvus::tracer::TraceContext{}, config);
        EXPECT_EQ(loaded.GetDim(), all_null ? 0 : dim);
        ASSERT_TRUE(loaded.HasValidData());
        EXPECT_EQ(loaded.GetLogicalCount(), logical_rows);
        EXPECT_EQ(loaded.GetValidCount(), all_null ? 0 : 2);
        for (int64_t i = 0; i < logical_rows; ++i) {
            EXPECT_EQ(loaded.IsRowValid(i), !all_null && (i == 1 || i == 4));
        }
        SearchInfo info;
        info.metric_type_ = knowhere::metric::IP;
        info.topk_ = 1;
        SearchResult result;
        loaded.Query(query, info, milvus::BitsetView{}, nullptr, result);
        ASSERT_EQ(result.seg_offsets_.size(), 1);
        EXPECT_EQ(result.seg_offsets_.front(),
                  all_null ? INVALID_SEG_OFFSET : 1);
    }
}

INSTANTIATE_TEST_SUITE_P(NullableSegments,
                         NullableSparseDiskBuildTest,
                         testing::Values(SparseDiskBuildCase::AllNullBinlog,
                                         SparseDiskBuildCase::MixedBinlog,
                                         SparseDiskBuildCase::AllNullDataset));

TEST_F(DiskAnnFileManagerTest, BuildAllNullNullableDiskVectorIndexFromDataset) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3001;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 100;

    FieldDataMeta field_data_meta = {
        collection_id, partition_id, segment_id, field_id};
    field_data_meta.field_schema.set_nullable(true);

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1000,
                            1,
                            "test",
                            "vec_field",
                            DataType::VECTOR_FLOAT,
                            dim};
    storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, cm_, fs_);
    milvus::index::VectorDiskAnnIndex<float> index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    std::unique_ptr<bool[]> valid_data(new bool[num_rows]);
    std::fill_n(valid_data.get(), num_rows, false);

    std::vector<float> vec_data(dim, 0.0f);
    auto dataset = knowhere::GenDataSet(0, dim, vec_data.data());
    dataset->SetIdMapData(
        knowhere::IdMapData::FromValidData(valid_data.get(), num_rows));

    milvus::Config config;
    config[DIM_KEY] = dim;
    config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = "1";

    index.BuildWithDataset(dataset, config);

    ASSERT_TRUE(index.HasValidData());
    EXPECT_EQ(index.GetLogicalCount(), num_rows);
    EXPECT_EQ(index.GetValidCount(), 0);
    EXPECT_EQ(index.GetDim(), dim);

    auto stats = index.Upload(config);
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);
    EXPECT_NE(files[0].find(milvus::index::VALID_DATA_KEY), std::string::npos);

    for (const auto& file : files) {
        cm_->Remove(file);
    }
}

TEST_F(DiskAnnFileManagerTest,
       BuildAllNullNullableDiskVectorIndexFailsWhenValidDataUploadFails) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3101;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 100;

    FieldDataMeta field_data_meta = {
        collection_id, partition_id, segment_id, field_id};
    field_data_meta.field_schema.set_nullable(true);

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1000,
                            1,
                            "test",
                            "vec_field",
                            DataType::VECTOR_FLOAT,
                            dim};
    auto failing_cm = std::make_shared<FailingWriteChunkManager>(
        cm_, milvus::index::VALID_DATA_KEY);
    storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, failing_cm, fs_);
    milvus::index::VectorDiskAnnIndex<float> index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    std::unique_ptr<bool[]> valid_data(new bool[num_rows]);
    std::fill_n(valid_data.get(), num_rows, false);

    std::vector<float> vec_data(dim, 0.0f);
    auto dataset = knowhere::GenDataSet(0, dim, vec_data.data());
    dataset->SetIdMapData(
        knowhere::IdMapData::FromValidData(valid_data.get(), num_rows));

    milvus::Config config;
    config[DIM_KEY] = dim;
    config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = "1";

    try {
        index.BuildWithDataset(dataset, config);
        FAIL() << "expected the valid_data upload failure to fail the build";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::S3Error) << e.what();
    }
    EXPECT_GT(failing_cm->FailedWrites(), 0);
}

TEST_F(DiskAnnFileManagerTest, NullableDiskVectorLoadsIsolateMmapDirectories) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3003;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 1000;

    FieldDataMeta field_data_meta = {
        collection_id, partition_id, segment_id, field_id};
    field_data_meta.field_schema.set_nullable(true);

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1001,
                            1,
                            "test",
                            "vec_field",
                            DataType::VECTOR_FLOAT,
                            dim};
    storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, cm_, fs_);
    milvus::index::VectorDiskAnnIndex<float> index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    std::unique_ptr<bool[]> valid_data(new bool[num_rows]);
    int64_t valid_count = 0;
    for (int64_t i = 0; i < num_rows; ++i) {
        valid_data[i] = (i % 10 != 0);
        if (valid_data[i]) {
            ++valid_count;
        }
    }

    std::vector<float> vec_data(static_cast<size_t>(valid_count * dim));
    for (size_t i = 0; i < vec_data.size(); ++i) {
        vec_data[i] = static_cast<float>(i % 100);
    }
    auto dataset = knowhere::GenDataSet(valid_count, dim, vec_data.data());
    dataset->SetIdMapData(
        knowhere::IdMapData::FromValidData(valid_data.get(), num_rows));

    milvus::Config config;
    config[DIM_KEY] = dim;
    config[milvus::index::DISK_ANN_MAX_DEGREE] = std::to_string(24);
    config[milvus::index::DISK_ANN_SEARCH_LIST_SIZE] = std::to_string(56);
    config[milvus::index::DISK_ANN_PQ_CODE_BUDGET] = std::to_string(0.001);
    config[milvus::index::DISK_ANN_BUILD_DRAM_BUDGET] = std::to_string(2);
    config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = "1";
    config[milvus::index::ENABLE_MMAP_I2O_MAP] = true;
    config[milvus::index::ENABLE_MMAP_O2I_MAP] = true;

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    const auto mmap_directories_before_build =
        CollectIdMapMmapDirectories(local_chunk_manager->GetRootPath(),
                                    index_meta)
            .size();

    index.BuildWithDataset(dataset, config);

    ASSERT_TRUE(index.HasValidData());
    EXPECT_EQ(index.GetLogicalCount(), num_rows);
    EXPECT_EQ(index.GetValidCount(), valid_count);

    const auto mmap_directories_after_build = CollectIdMapMmapDirectories(
        local_chunk_manager->GetRootPath(), index_meta);
    // The native backend may release mapping arrays after consuming them.
    // Each index still owns a separate directory for nullable mapping mmap.
    EXPECT_EQ(mmap_directories_after_build.size(),
              mmap_directories_before_build + 1);
    for (int64_t row = 0; row < num_rows; ++row) {
        EXPECT_EQ(index.IsRowValid(row), valid_data[row]);
    }

    auto stats = index.Upload(config);
    auto files = stats->GetIndexFiles();
    ASSERT_GT(files.size(), 1);

    milvus::Config load_config;
    load_config[DIM_KEY] = dim;
    load_config[milvus::index::DISK_ANN_LOAD_THREAD_NUM] = "1";
    load_config["index_files"] = files;
    load_config[milvus::index::ENABLE_MMAP_I2O_MAP] = true;
    load_config[milvus::index::ENABLE_MMAP_O2I_MAP] = true;

    const auto mmap_directories_before_load = CollectIdMapMmapDirectories(
        local_chunk_manager->GetRootPath(), index_meta);

    milvus::index::VectorDiskAnnIndex<float> loaded_index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    loaded_index.Load(milvus::tracer::TraceContext{}, load_config);
    ASSERT_TRUE(loaded_index.HasValidData());
    EXPECT_EQ(loaded_index.GetLogicalCount(), num_rows);
    EXPECT_EQ(loaded_index.GetValidCount(), valid_count);

    const auto mmap_directories_after_load = CollectIdMapMmapDirectories(
        local_chunk_manager->GetRootPath(), index_meta);
    EXPECT_EQ(mmap_directories_after_load.size(),
              mmap_directories_before_load.size() + 1);
    EXPECT_TRUE(std::includes(mmap_directories_after_load.begin(),
                              mmap_directories_after_load.end(),
                              mmap_directories_before_load.begin(),
                              mmap_directories_before_load.end()));
    for (int64_t row = 0; row < num_rows; ++row) {
        EXPECT_EQ(loaded_index.IsRowValid(row), valid_data[row]);
    }

    for (const auto& file : files) {
        cm_->Remove(file);
    }
}

TEST_F(DiskAnnFileManagerTest, LoadAllNullNullableDiskVectorIndexFromDataset) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3002;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 100;

    FieldDataMeta field_data_meta = {
        collection_id, partition_id, segment_id, field_id};
    field_data_meta.field_schema.set_nullable(true);

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1000,
                            1,
                            "test",
                            "vec_field",
                            DataType::VECTOR_FLOAT,
                            dim};
    storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, cm_, fs_);

    std::vector<std::string> files;
    {
        milvus::index::VectorDiskAnnIndex<float> index(
            DataType::NONE,
            knowhere::IndexEnum::INDEX_DISKANN,
            knowhere::metric::L2,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            file_manager_context);

        std::unique_ptr<bool[]> valid_data(new bool[num_rows]);
        std::fill_n(valid_data.get(), num_rows, false);

        std::vector<float> vec_data(dim, 0.0f);
        auto dataset = knowhere::GenDataSet(0, dim, vec_data.data());
        dataset->SetIdMapData(
            knowhere::IdMapData::FromValidData(valid_data.get(), num_rows));

        milvus::Config config;
        config[DIM_KEY] = dim;
        config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = "1";

        index.BuildWithDataset(dataset, config);
        auto stats = index.Upload(config);
        files = stats->GetIndexFiles();
    }

    ASSERT_EQ(files.size(), 1);
    EXPECT_NE(files[0].find(milvus::index::VALID_DATA_KEY), std::string::npos);

    milvus::Config load_config;
    load_config[DIM_KEY] = dim;
    load_config[milvus::index::DISK_ANN_LOAD_THREAD_NUM] = "1";
    load_config["index_files"] = files;

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    const auto mmap_directory_count_before_load =
        CollectIdMapMmapDirectories(local_chunk_manager->GetRootPath(),
                                    index_meta)
            .size();

    {
        auto generic_mmap_load_config = load_config;
        generic_mmap_load_config[milvus::index::ENABLE_MMAP] = true;

        milvus::index::VectorDiskAnnIndex<float> loaded_index(
            DataType::NONE,
            knowhere::IndexEnum::INDEX_DISKANN,
            knowhere::metric::L2,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            file_manager_context);

        loaded_index.Load(milvus::tracer::TraceContext{},
                          generic_mmap_load_config);
        ASSERT_TRUE(loaded_index.HasValidData());
        EXPECT_EQ(loaded_index.GetLogicalCount(), num_rows);
        EXPECT_EQ(loaded_index.GetValidCount(), 0);
        EXPECT_EQ(loaded_index.GetDim(), dim);
    }

    EXPECT_EQ(CollectIdMapMmapDirectories(local_chunk_manager->GetRootPath(),
                                          index_meta)
                  .size(),
              mmap_directory_count_before_load);

    auto id_map_mmap_load_config = load_config;
    id_map_mmap_load_config[milvus::index::ENABLE_MMAP_I2O_MAP] = true;
    id_map_mmap_load_config[milvus::index::ENABLE_MMAP_O2I_MAP] = true;

    milvus::index::VectorDiskAnnIndex<float> loaded_index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    loaded_index.Load(milvus::tracer::TraceContext{}, id_map_mmap_load_config);
    ASSERT_TRUE(loaded_index.HasValidData());
    EXPECT_EQ(loaded_index.GetLogicalCount(), num_rows);
    EXPECT_EQ(loaded_index.GetValidCount(), 0);
    EXPECT_EQ(loaded_index.GetDim(), dim);
    for (const auto& directory : CollectIdMapMmapDirectories(
             local_chunk_manager->GetRootPath(), index_meta)) {
        EXPECT_TRUE(boost::filesystem::is_empty(directory)) << directory;
    }

    for (const auto& file : files) {
        cm_->Remove(file);
    }
}

TEST_F(DiskAnnFileManagerTest, BuildAllValidEmptyEmbListDiskIndexFromBinlog) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3004;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 3;

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, false, dim);
    auto vector_array_data =
        std::dynamic_pointer_cast<milvus::FieldData<milvus::VectorArray>>(
            field_data);
    ASSERT_NE(vector_array_data, nullptr);

    std::vector<milvus::VectorArray> empty_lists;
    empty_lists.reserve(num_rows);
    for (int64_t i = 0; i < num_rows; ++i) {
        empty_lists.emplace_back(nullptr, 0, dim, DataType::VECTOR_FLOAT);
    }
    vector_array_data->FillFieldData(empty_lists.data(), num_rows);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(collection_id,
                                        partition_id,
                                        segment_id,
                                        field_id,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        false);
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_data = insert_data.Serialize(storage::StorageType::Remote);

    std::string insert_file_path =
        TestLocalPath + "diskann/empty_emb_list_binlog";
    boost::filesystem::remove_all(insert_file_path);
    cm_->Write(
        insert_file_path, serialized_data.data(), serialized_data.size());

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1000,
                            1,
                            "test",
                            "vector_array_field",
                            DataType::VECTOR_ARRAY,
                            dim};
    storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, cm_, fs_);
    milvus::index::VectorDiskAnnIndex<float> index(
        DataType::VECTOR_FLOAT,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::MAX_SIM_L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    milvus::Config config;
    config[INSERT_FILES_KEY] = std::vector<std::string>{insert_file_path};
    config[DIM_KEY] = dim;
    config[milvus::index::METRIC_TYPE] = knowhere::metric::MAX_SIM_L2;
    config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = "1";

    index.Build(config);

    EXPECT_EQ(index.Count(), 0);
    EXPECT_TRUE(index.HasRawData());
    EXPECT_EQ(index.GetDim(), dim);

    std::vector<float> vec_data(dim, 0.0f);
    auto query_dataset = knowhere::GenDataSet(0, dim, vec_data.data());
    std::vector<size_t> query_offsets(num_rows + 1, 0);
    query_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                       const_cast<const size_t*>(query_offsets.data()));
    query_dataset->Set(knowhere::meta::EMB_LIST_COUNT, num_rows);
    query_dataset->Set(knowhere::meta::NQ, num_rows);

    SearchInfo search_info;
    search_info.metric_type_ = knowhere::metric::MAX_SIM_L2;
    search_info.topk_ = 2;

    SearchResult search_result;
    index.Query(query_dataset,
                search_info,
                milvus::BitsetView{},
                nullptr,
                search_result);
    EXPECT_EQ(search_result.total_nq_, num_rows);
    ASSERT_EQ(search_result.seg_offsets_.size(), num_rows * search_info.topk_);
    for (auto offset : search_result.seg_offsets_) {
        EXPECT_EQ(offset, INVALID_SEG_OFFSET);
    }

    auto stats = index.Upload(config);
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);
    EXPECT_NE(files[0].find("empty_emb_list_offsets"), std::string::npos);

    // Existing empty-list artifacts carry no metric. A reader opened with
    // an ordinary element metric must still return no hits.
    for (const auto* metric : {knowhere::metric::L2,
                               knowhere::metric::IP,
                               knowhere::metric::COSINE}) {
        SCOPED_TRACE(metric);
        milvus::index::VectorDiskAnnIndex<float> legacy(
            DataType::VECTOR_FLOAT,
            knowhere::IndexEnum::INDEX_DISKANN,
            metric,
            knowhere::Version::GetCurrentVersion().VersionNumber(),
            file_manager_context);
        auto load_config = config;
        load_config[milvus::index::INDEX_FILES] = files;
        load_config[milvus::index::METRIC_TYPE] = metric;
        load_config[milvus::index::DISK_ANN_LOAD_THREAD_NUM] = "1";
        legacy.Load(milvus::BinarySet{}, load_config);
        EXPECT_EQ(legacy.Count(), 0);
        EXPECT_EQ(legacy.GetDim(), dim);
        auto element_query = knowhere::GenDataSet(1, dim, vec_data.data());
        SearchInfo element_search;
        element_search.search_params_ = {
            {milvus::index::DISK_ANN_QUERY_LIST, 8}};
        element_search.metric_type_ = metric;
        element_search.topk_ = 2;
        SearchResult element_result;
        legacy.Query(element_query,
                     element_search,
                     milvus::BitsetView{},
                     nullptr,
                     element_result);
        EXPECT_EQ(element_result.total_nq_, 1);
        ASSERT_EQ(element_result.seg_offsets_.size(), element_search.topk_);
        for (auto offset : element_result.seg_offsets_) {
            EXPECT_EQ(offset, INVALID_SEG_OFFSET);
        }
    }

    for (const auto& file : files) {
        cm_->Remove(file);
    }
    cm_->Remove(insert_file_path);
}

TEST_F(DiskAnnFileManagerTest,
       BuildAllValidEmptyEmbListDiskIndexFailsWhenOffsetsUploadFails) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3104;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 3;

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_ARRAY, DataType::VECTOR_FLOAT, false, dim);
    auto vector_array_data =
        std::dynamic_pointer_cast<milvus::FieldData<milvus::VectorArray>>(
            field_data);
    ASSERT_NE(vector_array_data, nullptr);

    std::vector<milvus::VectorArray> empty_lists;
    empty_lists.reserve(num_rows);
    for (int64_t i = 0; i < num_rows; ++i) {
        empty_lists.emplace_back(nullptr, 0, dim, DataType::VECTOR_FLOAT);
    }
    vector_array_data->FillFieldData(empty_lists.data(), num_rows);

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    auto field_data_meta =
        milvus::segcore::gen_field_meta(collection_id,
                                        partition_id,
                                        segment_id,
                                        field_id,
                                        DataType::VECTOR_ARRAY,
                                        DataType::VECTOR_FLOAT,
                                        false);
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_data = insert_data.Serialize(storage::StorageType::Remote);

    std::string insert_file_path =
        TestLocalPath + "diskann/empty_emb_list_upload_fail_binlog";
    boost::filesystem::remove_all(insert_file_path);
    cm_->Write(
        insert_file_path, serialized_data.data(), serialized_data.size());

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1000,
                            1,
                            "test",
                            "vector_array_field",
                            DataType::VECTOR_ARRAY,
                            dim};
    auto failing_cm = std::make_shared<FailingWriteChunkManager>(
        cm_, "empty_emb_list_offsets");
    storage::FileManagerContext file_manager_context(
        field_data_meta, index_meta, failing_cm, fs_);
    milvus::index::VectorDiskAnnIndex<float> index(
        DataType::VECTOR_FLOAT,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    milvus::Config config;
    config[INSERT_FILES_KEY] = std::vector<std::string>{insert_file_path};
    config[DIM_KEY] = dim;
    config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = "1";

    try {
        index.Build(config);
        FAIL() << "expected the empty-offset upload failure to fail the build";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::S3Error) << e.what();
    }
    EXPECT_GT(failing_cm->FailedWrites(), 0);

    cm_->Remove(insert_file_path);
}

TEST_F(DiskAnnFileManagerTest, CacheRawDataToDiskNoValidDataForNonNullable) {
    const int64_t collection_id = 1;
    const int64_t partition_id = 2;
    const int64_t segment_id = 3;
    const int64_t field_id = 100;
    const int64_t dim = 128;
    const int64_t num_rows = 100;

    std::vector<float> vec_data(num_rows * dim);
    for (size_t i = 0; i < vec_data.size(); ++i) {
        vec_data[i] = static_cast<float>(i % 100);
    }

    auto field_data = storage::CreateFieldData(
        DataType::VECTOR_FLOAT, DataType::NONE, false, dim);
    field_data->FillFieldData(vec_data.data(), num_rows);

    ASSERT_EQ(field_data->get_num_rows(), num_rows);
    ASSERT_FALSE(field_data->IsNullable());

    auto payload_reader =
        std::make_shared<milvus::storage::PayloadReader>(field_data);
    storage::InsertData insert_data(payload_reader);
    FieldDataMeta field_data_meta = {
        collection_id, partition_id, segment_id, field_id};
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_data = insert_data.Serialize(storage::StorageType::Remote);

    std::string insert_file_path = TestLocalPath + "diskann/non_nullable_test";
    boost::filesystem::remove_all(insert_file_path);
    cm_->Write(
        insert_file_path, serialized_data.data(), serialized_data.size());

    IndexMeta index_meta = {segment_id,
                            field_id,
                            1000,
                            1,
                            "test",
                            "vec_field",
                            DataType::VECTOR_FLOAT,
                            dim};
    auto file_manager = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_));

    std::string valid_data_path =
        TestLocalPath + "diskann/non_nullable_valid_data";
    boost::filesystem::remove_all(valid_data_path);

    milvus::Config config;
    config[INSERT_FILES_KEY] = std::vector<std::string>{insert_file_path};
    config[index::VALID_DATA_PATH_KEY] = valid_data_path;

    auto cached_data = file_manager->CacheRawDataToDisk<float>(config);
    const auto& local_data_path = cached_data.path;
    ASSERT_FALSE(local_data_path.empty());
    EXPECT_EQ(cached_data.valid_data_count, 0);
    EXPECT_TRUE(cached_data.validity.empty());

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();

    EXPECT_FALSE(local_chunk_manager->Exist(valid_data_path))
        << "valid_data file should NOT be created for non-nullable field";

    local_chunk_manager->Remove(local_data_path);
    cm_->Remove(insert_file_path);
}

TEST_F(DiskAnnFileManagerTest, ScalarIndexSortV3Roundtrip) {
    FieldDataMeta filed_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    storage::FileManagerContext context(filed_data_meta, index_meta, cm_, fs_);

    const size_t N = 1000;
    std::vector<int64_t> values(N);
    for (size_t i = 0; i < N; ++i) {
        values[i] = static_cast<int64_t>(i * 3);
    }

    milvus::index::ScalarIndexSort<int64_t> build_index(context);
    build_index.Build(N, values.data());
    ASSERT_EQ(build_index.Count(), static_cast<int64_t>(N));

    auto stats = build_index.UploadUnified({});
    ASSERT_NE(stats, nullptr);
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);

    milvus::index::ScalarIndexSort<int64_t> load_index(context);
    milvus::Config load_config;
    load_config[milvus::index::INDEX_FILES] =
        std::vector<std::string>{files[0]};
    load_config[milvus::index::ENABLE_MMAP] = false;
    load_index.LoadUnified(load_config);

    EXPECT_EQ(load_index.Count(), static_cast<int64_t>(N));

    {
        std::vector<int64_t> query_vals = {0, 3, 6};
        auto bitset = load_index.In(query_vals.size(), query_vals.data());
        EXPECT_TRUE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        EXPECT_TRUE(bitset[2]);
        EXPECT_FALSE(bitset[3]);
    }

    {
        auto bitset =
            load_index.Range(static_cast<int64_t>(6), milvus::OpType::LessThan);
        EXPECT_TRUE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        EXPECT_FALSE(bitset[2]);
    }

    {
        auto bitset = load_index.Range(
            static_cast<int64_t>(3), true, static_cast<int64_t>(9), false);
        EXPECT_FALSE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        EXPECT_TRUE(bitset[2]);
        EXPECT_FALSE(bitset[3]);
    }

    for (size_t i = 0; i < N; ++i) {
        auto val = load_index.Reverse_Lookup(i);
        ASSERT_TRUE(val.has_value());
        EXPECT_EQ(val.value(), values[i]);
    }
}

TEST_F(DiskAnnFileManagerTest, BitmapIndexV3Roundtrip) {
    FieldDataMeta filed_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    storage::FileManagerContext context(filed_data_meta, index_meta, cm_, fs_);

    const size_t N = 1000;
    std::vector<int64_t> values(N);
    for (size_t i = 0; i < N; ++i) {
        values[i] = static_cast<int64_t>(i % 100);
    }

    milvus::index::BitmapIndex<int64_t> build_index(context);
    build_index.Build(N, values.data());
    ASSERT_EQ(build_index.Count(), static_cast<int64_t>(N));

    auto stats = build_index.UploadUnified({});
    ASSERT_NE(stats, nullptr);
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);

    milvus::index::BitmapIndex<int64_t> load_index(context);
    milvus::Config load_config;
    load_config[milvus::index::INDEX_FILES] =
        std::vector<std::string>{files[0]};
    load_config[milvus::index::ENABLE_MMAP] = false;
    load_index.LoadUnified(load_config);

    EXPECT_EQ(load_index.Count(), static_cast<int64_t>(N));

    {
        std::vector<int64_t> query_vals = {0, 1};
        auto bitset = load_index.In(query_vals.size(), query_vals.data());
        for (size_t i = 0; i < N; ++i) {
            if (values[i] == 0 || values[i] == 1) {
                EXPECT_TRUE(bitset[i]) << "offset " << i;
            } else {
                EXPECT_FALSE(bitset[i]) << "offset " << i;
            }
        }
    }
}

TEST_F(DiskAnnFileManagerTest, StringIndexMarisaV3Roundtrip) {
    FieldDataMeta filed_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    storage::FileManagerContext context(filed_data_meta, index_meta, cm_, fs_);

    const size_t N = 500;
    std::vector<std::string> values(N);
    for (size_t i = 0; i < N; ++i) {
        char buf[16];
        snprintf(buf, sizeof(buf), "str_%03zu", i);
        values[i] = buf;
    }

    milvus::index::StringIndexMarisa build_index(context);
    build_index.Build(N, values.data());
    ASSERT_EQ(build_index.Count(), static_cast<int64_t>(N));

    auto stats = build_index.UploadUnified({});
    ASSERT_NE(stats, nullptr);
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);

    milvus::index::StringIndexMarisa load_index(context);
    milvus::Config load_config;
    load_config[milvus::index::INDEX_FILES] =
        std::vector<std::string>{files[0]};
    load_config[milvus::index::ENABLE_MMAP] = false;
    load_index.LoadUnified(load_config);

    EXPECT_EQ(load_index.Count(), static_cast<int64_t>(N));

    {
        std::vector<std::string> query_vals = {"str_000", "str_001"};
        auto bitset = load_index.In(query_vals.size(), query_vals.data());
        EXPECT_TRUE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        for (size_t i = 2; i < N; ++i) {
            EXPECT_FALSE(bitset[i]) << "offset " << i;
        }
    }
}

TEST_F(DiskAnnFileManagerTest, StringIndexSortV3Roundtrip) {
    FieldDataMeta filed_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    storage::FileManagerContext context(filed_data_meta, index_meta, cm_, fs_);

    const size_t N = 500;
    std::vector<std::string> values(N);
    for (size_t i = 0; i < N; ++i) {
        char buf[16];
        snprintf(buf, sizeof(buf), "str_%03zu", i);
        values[i] = buf;
    }

    milvus::index::StringIndexSort build_index(context);
    build_index.Build(N, values.data());
    ASSERT_EQ(build_index.Count(), static_cast<int64_t>(N));

    auto stats = build_index.UploadUnified({});
    ASSERT_NE(stats, nullptr);
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);

    milvus::index::StringIndexSort load_index(context);
    milvus::Config load_config;
    load_config[milvus::index::INDEX_FILES] =
        std::vector<std::string>{files[0]};
    load_config[milvus::index::ENABLE_MMAP] = false;
    load_index.LoadUnified(load_config);

    EXPECT_EQ(load_index.Count(), static_cast<int64_t>(N));

    {
        std::vector<std::string> query_vals = {"str_000", "str_001"};
        auto bitset = load_index.In(query_vals.size(), query_vals.data());
        EXPECT_TRUE(bitset[0]);
        EXPECT_TRUE(bitset[1]);
        for (size_t i = 2; i < N; ++i) {
            EXPECT_FALSE(bitset[i]) << "offset " << i;
        }
    }

    {
        auto val = load_index.Reverse_Lookup(0);
        ASSERT_TRUE(val.has_value());
        EXPECT_EQ(val.value(), "str_000");
    }
}

TEST_F(DiskAnnFileManagerTest,
       GetFieldDatasFromStorageV2ElementNullableRequiresArrayType) {
    const std::string root =
        "/tmp/storage-v2-elem-null-" + std::to_string(getpid()) + "-" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count());
    auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(root); });
    std::filesystem::create_directories(root + "/102");

    auto cfg = get_default_local_storage_config();
    cfg.root_path = root;
    auto fs = storage::InitArrowFileSystem(cfg);

    FieldMeta meta(FieldName("reviews[body]"),
                   FieldId(102),
                   DataType::ARRAY,
                   DataType::VARCHAR,
                   /*nullable=*/true,
                   /*element_nullable=*/true,
                   std::nullopt);

    auto strings = std::make_shared<arrow::StringBuilder>();
    auto list_type = arrow::list(arrow::field("item", arrow::utf8(), true));
    arrow::ListBuilder builder(
        arrow::default_memory_pool(), strings, list_type);
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(strings->Append("new york").ok());
    ASSERT_TRUE(strings->AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(strings->AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    auto arrow_field = arrow::field("102", array->type(), true)
                           ->WithMetadata(arrow::key_value_metadata(
                               {milvus_storage::ARROW_FIELD_ID_KEY}, {"102"}));
    auto arrow_schema = arrow::schema({arrow_field});
    const std::string file_path = root + "/102/0";
    std::vector<std::string> paths{file_path};
    std::vector<std::vector<int>> column_groups{{0}};
    milvus_storage::StorageConfig storage_config;
    auto writer_res = milvus_storage::PackedRecordBatchWriter::Make(
        fs, paths, arrow_schema, storage_config, column_groups);
    ASSERT_TRUE(writer_res.ok()) << writer_res.status().ToString();
    auto writer = writer_res.ValueOrDie();
    ASSERT_TRUE(
        writer->Write(arrow::RecordBatch::Make(arrow_schema, 4, {array})).ok());
    ASSERT_TRUE(writer->Close().ok());

    std::vector<std::vector<std::string>> remote_files{{file_path}};

    // Only an absent column may be skipped. A present column must cover
    // exactly the segment, including null and empty rows.
    auto read_for_index = [&](int64_t field_id, int64_t expected_rows) {
        milvus::proto::schema::FieldSchema schema;
        schema.set_fieldid(field_id);
        schema.set_name("reviews[body]");
        schema.set_data_type(milvus::proto::schema::DataType::Array);
        schema.set_element_type(milvus::proto::schema::DataType::VarChar);
        schema.set_nullable(true);
        schema.set_element_nullable(true);
        auto cm = storage::CreateChunkManager(cfg);
        FileManagerContext ctx(FieldDataMeta{1, 2, 3, field_id, schema},
                               IndexMeta{3, field_id, 9510, 1},
                               cm,
                               fs);
        auto manager = std::make_shared<MemFileManagerImpl>(ctx);
        milvus::Config config;
        config[STORAGE_VERSION_KEY] = STORAGE_V2;
        config[SEGMENT_INSERT_FILES_KEY] = remote_files;
        config[INDEX_NUM_ROWS_KEY] = expected_rows;
        config[DATA_TYPE_KEY] = DataType::ARRAY;
        config[ELEMENT_TYPE_KEY] = DataType::VARCHAR;
        return CacheRawDataAndFillMissing(manager, config);
    };
    EXPECT_EQ(read_for_index(102, 4).size(), 1);
    for (const auto [id, rows] :
         {std::pair{103, 4}, std::pair{102, 3}, std::pair{102, 5}}) {
        try {
            read_for_index(id, rows);
            FAIL() << "unexpected build input for field " << id;
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(),
                      id == 103 ? DataIsEmpty : DataFormatBroken);
        }
    }

    // A file with schema but no row groups is present, not a historical
    // segment that predates the field.
    std::vector<std::string> empty_paths{root + "/102/1"};
    auto empty_writer = milvus_storage::PackedRecordBatchWriter::Make(
        fs, empty_paths, arrow_schema, storage_config, column_groups);
    ASSERT_TRUE(empty_writer.ok()) << empty_writer.status().ToString();
    ASSERT_TRUE(empty_writer.ValueOrDie()->Close().ok());
    remote_files = {empty_paths};
    try {
        read_for_index(102, 4);
        FAIL() << "accepted present field with zero rows";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), DataFormatBroken) << e.what();
    }
    remote_files = {paths};

    // Without array_type, scalar index build still rejects element-nullable
    // arrays with NotImplemented.
    bool threw_not_implemented = false;
    try {
        (void)GetFieldDatasFromStorageV2(
            remote_files, 102, DataType::ARRAY, DataType::VARCHAR, 1, fs);
    } catch (const SegcoreError& e) {
        threw_not_implemented = e.get_error_code() == ErrorCode::NotImplemented;
    }
    EXPECT_TRUE(threw_not_implemented);

    // With array_type supplied, StorageV2 decodes FieldData<ArrayValue>.
    auto batches = GetFieldDatasFromStorageV2(remote_files,
                                              102,
                                              DataType::ARRAY,
                                              DataType::VARCHAR,
                                              1,
                                              fs,
                                              meta.get_array_type_schema());
    ASSERT_EQ(batches.size(), 1);
    const auto& batch = batches[0];
    ASSERT_EQ(batch->get_num_rows(), 4);
    EXPECT_TRUE(batch->IsNullable());
    EXPECT_TRUE(batch->is_valid(0));
    EXPECT_TRUE(batch->is_valid(1));
    EXPECT_TRUE(batch->is_valid(2));
    EXPECT_FALSE(batch->is_valid(3));

    const auto* row0 = static_cast<const ArrayValue*>(batch->RawValue(0));
    ASSERT_NE(row0, nullptr);
    const auto proto0 = row0->output_data();
    ASSERT_EQ(proto0.string_data().data_size(), 2);
    EXPECT_EQ(proto0.string_data().data(0), "new york");
    ASSERT_EQ(proto0.valid_data_size(), 2);
    EXPECT_TRUE(proto0.valid_data(0));
    EXPECT_FALSE(proto0.valid_data(1));

    const auto* row1 = static_cast<const ArrayValue*>(batch->RawValue(1));
    ASSERT_NE(row1, nullptr);
    const auto proto1 = row1->output_data();
    ASSERT_EQ(proto1.string_data().data_size(), 1);
    ASSERT_EQ(proto1.valid_data_size(), 1);
    EXPECT_FALSE(proto1.valid_data(0));

    const auto* row2 = static_cast<const ArrayValue*>(batch->RawValue(2));
    ASSERT_NE(row2, nullptr);
    EXPECT_EQ(row2->size(), 0);
    const auto* row3 = static_cast<const ArrayValue*>(batch->RawValue(3));
    ASSERT_NE(row3, nullptr);
    EXPECT_TRUE(row3->is_null());
}
