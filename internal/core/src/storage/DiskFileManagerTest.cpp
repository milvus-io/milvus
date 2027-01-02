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

#include <arrow/result.h>
#include <boost/filesystem/operations.hpp>
#include <boost/filesystem/path.hpp>
#include <cxxabi.h>
#include <fcntl.h>
#include <folly/ScopeGuard.h>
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
#include <future>
#include <initializer_list>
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

#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/VectorTrait.h"
#include "common/protobuf_utils.h"
#include "filemanager/InputStream.h"
#include "filemanager/OutputStream.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "knowhere/binaryset.h"
#include "knowhere/index/index_factory.h"
#include "knowhere/object.h"
#include "knowhere/operands.h"
#include "milvus-storage/filesystem/fs.h"
#include "pb/common.pb.h"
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
#include "test_utils/TmpPath.h"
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

namespace {

std::string
GetLocalStorageV2Path(const storage::FileManagerContext& context,
                      const std::string& remote_path) {
    return boost::filesystem::path(remote_path)
        .lexically_relative(context.chunkManagerPtr->GetRootPath())
        .string();
}

void
ExpectMatchingRows(const TargetBitmap& bitmap,
                   size_t row_count,
                   std::initializer_list<size_t> matching_rows) {
    std::vector<bool> expected(row_count, false);
    for (auto row : matching_rows) {
        ASSERT_LT(row, row_count);
        expected[row] = true;
    }

    ASSERT_EQ(bitmap.size(), row_count);
    EXPECT_EQ(bitmap.count(), matching_rows.size());
    for (size_t row = 0; row < row_count; ++row) {
        EXPECT_EQ(bitmap[row], expected[row]) << "offset " << row;
    }
}

void
VerifyStringSortPatternMatches(milvus::index::StringIndexSort& index,
                               size_t row_count) {
    using milvus::proto::plan::OpType;

    ExpectMatchingRows(
        index.PatternMatch("app%ion", OpType::Match), row_count, {1, 7});
    ExpectMatchingRows(
        index.PatternMatch("%ana%", OpType::Match), row_count, {3});
    ExpectMatchingRows(
        index.PatternMatch("a\\%b", OpType::Match), row_count, {8});
    ExpectMatchingRows(index.PatternMatch("app", OpType::PrefixMatch),
                       row_count,
                       {0, 1, 2, 7});
    ExpectMatchingRows(
        index.PatternMatch("ion", OpType::PostfixMatch), row_count, {1, 7});
    ExpectMatchingRows(
        index.PatternMatch("cat", OpType::InnerMatch), row_count, {1, 5, 7});
}

void
RunStringSortV3PatternMatchRoundtrip(const storage::FileManagerContext& context,
                                     milvus::Config load_config) {
    const std::vector<std::string> values = {
        "apple",
        "application",
        "apply",
        "banana",
        "band",
        "category",
        "dog",
        "application",
        "a%b",
        "application",
    };
    const bool valid_data[] = {
        true, true, true, true, true, true, true, true, true, false};

    milvus::index::StringIndexSort build_index(context);
    build_index.Build(values.size(), values.data(), valid_data);

    auto stats = build_index.UploadUnified({});
    ASSERT_NE(stats, nullptr);
    auto files = stats->GetIndexFiles();
    ASSERT_EQ(files.size(), 1);
    auto local_index_path = GetLocalStorageV2Path(context, files.front());
    auto cleanup_index_file = folly::makeGuard(
        [path = local_index_path]() { (void)unlink(path.c_str()); });

    load_config[milvus::index::INDEX_FILES] =
        std::vector<std::string>{files.front()};
    milvus::index::StringIndexSort load_index(context);
    load_index.LoadUnified(load_config);

    ASSERT_EQ(load_index.Count(), static_cast<int64_t>(values.size()));
    VerifyStringSortPatternMatches(load_index, values.size());
}

// Delegates to a real chunk manager, but fails every write whose path contains
// `fail_substr` with the error a transient object storage failure raises
// (S3Error), so a test can check which code reaches the caller.
class FailingWriteChunkManager : public ChunkManager {
 public:
    FailingWriteChunkManager(ChunkManagerPtr inner, std::string fail_substr)
        : inner_(std::move(inner)), fail_substr_(std::move(fail_substr)) {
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
            ThrowInfo(ErrorCode::S3Error,
                      "injected object storage write failure for {}",
                      filepath);
        }
    }

    ChunkManagerPtr inner_;
    std::string fail_substr_;
    std::atomic<int> failed_writes_{0};
};

}  // namespace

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

TEST_F(DiskAnnFileManagerTest, AddFileMetaAccountsForStreamedBytes) {
    FieldDataMeta field_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1000, 1, "index"};
    auto file_manager = std::make_shared<DiskFileManagerImpl>(
        storage::FileManagerContext(field_data_meta, index_meta, cm_, fs_));

    FileMeta file_meta;
    file_meta.file_path = "index_files/streamed.index";
    file_meta.file_size = 1024;
    ASSERT_TRUE(file_manager->AddFileMeta(file_meta));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), 1024);
    auto files = file_manager->GetRemotePathsToFileSize();
    ASSERT_EQ(files.size(), 1);
    EXPECT_EQ(files.begin()->second, 1024);

    ASSERT_TRUE(file_manager->AddFileMeta(file_meta));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), 1024);

    file_meta.file_size = 2048;
    ASSERT_TRUE(file_manager->AddFileMeta(file_meta));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), 2048);

    file_meta.file_path = "index_files/another.index";
    file_meta.file_size = 4096;
    ASSERT_TRUE(file_manager->AddFileMeta(file_meta));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), 6144);

    file_meta.file_path = "index_files/streamed.index";
    file_meta.file_size = 512;
    ASSERT_TRUE(file_manager->AddFileMeta(file_meta));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), 4608);

    file_meta.file_size = 0;
    ASSERT_TRUE(file_manager->AddFileMeta(file_meta));
    EXPECT_EQ(file_manager->GetAddedTotalFileSize(), 4096);
    files = file_manager->GetRemotePathsToFileSize();
    ASSERT_EQ(files.size(), 2);
    EXPECT_EQ(
        files.at(file_manager->GetRemoteIndexPrefix() + "/streamed.index"), 0);
    EXPECT_EQ(files.at(file_manager->GetRemoteIndexPrefix() + "/another.index"),
              4096);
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

TEST_F(DiskAnnFileManagerTest, LocalStorageV2PrefixUsesStorageRoot) {
    FieldDataMeta field_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 2000, 1, "index"};
    storage::FileManagerContext context(field_data_meta, index_meta, cm_, fs_);
    auto file_manager = std::make_shared<DiskFileManagerImpl>(context);

    milvus::test::TmpPath tmp_cwd;
    auto old_cwd = boost::filesystem::current_path();
    boost::filesystem::current_path(tmp_cwd.get());
    auto restore_cwd = folly::makeGuard(
        [old_cwd]() { boost::filesystem::current_path(old_cwd); });

    const auto storage_root = boost::filesystem::path(cm_->GetRootPath());
    ASSERT_NE(tmp_cwd.get(), storage_root);

    const std::string index_name = "milvus_packed_inverted_index.v3";
    const std::string index_payload = "local-v3-index-payload";
    auto index_stream = file_manager->OpenOutputStream(index_name, true);
    ASSERT_EQ(index_stream->Write(index_payload.data(), index_payload.size()),
              index_payload.size());
    index_stream->Close();

    const auto index_path = storage_root / "index_files" / "2000" / "1" /
                            "2" / "3" / index_name;
    EXPECT_TRUE(boost::filesystem::exists(index_path));
    EXPECT_FALSE(boost::filesystem::exists(tmp_cwd.get() / "index_files"));

    auto index_input = file_manager->OpenInputStream(index_name, true);
    std::string read_index(index_payload.size(), '\0');
    ASSERT_EQ(index_input->Read(read_index.data(), read_index.size()),
              index_payload.size());
    EXPECT_EQ(read_index, index_payload);

    const std::string text_log_name = "milvus_packed_text_log.v3";
    const std::string text_log_payload = "local-v3-text-log-payload";
    auto text_log_stream =
        file_manager->OpenOutputStream(text_log_name, false);
    ASSERT_EQ(text_log_stream->Write(text_log_payload.data(),
                                     text_log_payload.size()),
              text_log_payload.size());
    text_log_stream->Close();

    const auto text_log_path = storage_root / "text_log" / "2000" / "1" /
                               "1" / "2" / "3" / "100" / text_log_name;
    EXPECT_TRUE(boost::filesystem::exists(text_log_path));
    EXPECT_FALSE(boost::filesystem::exists(tmp_cwd.get() / "text_log"));

    auto text_log_input = file_manager->OpenInputStream(text_log_name, false);
    std::string read_text_log(text_log_payload.size(), '\0');
    ASSERT_EQ(
        text_log_input->Read(read_text_log.data(), read_text_log.size()),
        text_log_payload.size());
    EXPECT_EQ(read_text_log, text_log_payload);

    boost::filesystem::remove(index_path);
    boost::filesystem::remove(text_log_path);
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
const char* kStreamLoadTestIndexType = "STREAM_LOAD_TEST_DISKANN";
// kOptFieldPath computed inline to avoid static initialization order issue
const size_t kEntityCnt = 1000 * 10;
const FieldDataMeta kOptVecFieldDataMeta = {1, 2, 3, 100};
using OffsetT = uint32_t;

class StreamLoadTestIndexNode : public knowhere::IndexNode {
 public:
    explicit StreamLoadTestIndexNode(const int32_t& version,
                                     const knowhere::Object& object)
        : knowhere::IndexNode(version) {
    }

    knowhere::Status
    Train(const knowhere::DataSetPtr dataset,
          std::shared_ptr<knowhere::Config> cfg,
          bool use_knowhere_build_pool = true) override {
        return knowhere::Status::success;
    }

    knowhere::Status
    Add(const knowhere::DataSetPtr dataset,
        std::shared_ptr<knowhere::Config> cfg,
        bool use_knowhere_build_pool = true) override {
        return knowhere::Status::success;
    }

    knowhere::expected<knowhere::DataSetPtr>
    Search(const knowhere::DataSetPtr dataset,
           std::unique_ptr<knowhere::Config> cfg,
           const knowhere::BitsetView& bitset,
           milvus::OpContext* op_context = nullptr) const override {
        return knowhere::expected<knowhere::DataSetPtr>::Err(
            knowhere::Status::not_implemented, "not implemented");
    }

    knowhere::expected<knowhere::DataSetPtr>
    GetVectorByIds(const knowhere::DataSetPtr dataset,
                   milvus::OpContext* op_context = nullptr) const override {
        return knowhere::expected<knowhere::DataSetPtr>::Err(
            knowhere::Status::not_implemented, "not implemented");
    }

    bool
    HasRawData(const std::string& metric_type) const override {
        return false;
    }

    knowhere::expected<knowhere::DataSetPtr>
    GetIndexMeta(std::unique_ptr<knowhere::Config> cfg) const override {
        return knowhere::expected<knowhere::DataSetPtr>::Err(
            knowhere::Status::not_implemented, "not implemented");
    }

    knowhere::Status
    Serialize(knowhere::BinarySet& binset) const override {
        return knowhere::Status::success;
    }

    knowhere::Status
    Deserialize(const knowhere::BinarySet& binset,
                std::shared_ptr<knowhere::Config> config) override {
        return knowhere::Status::success;
    }

    knowhere::Status
    DeserializeFromFile(const std::string& filename,
                        std::shared_ptr<knowhere::Config> config) override {
        return knowhere::Status::success;
    }

    std::unique_ptr<knowhere::BaseConfig>
    CreateConfig() const override {
        return std::make_unique<knowhere::BaseConfig>();
    }

    int64_t
    Dim() const override {
        return 128;
    }

    int64_t
    Size() const override {
        return 0;
    }

    int64_t
    Count() const override {
        return 0;
    }

    std::string
    Type() const override {
        return kStreamLoadTestIndexType;
    }

    bool
    LoadIndexWithStream() override {
        return true;
    }
};

[[maybe_unused]] const knowhere::IndexFactory& kStreamLoadTestIndexFactory =
    knowhere::IndexFactory::Instance().Register<knowhere::fp32>(
        kStreamLoadTestIndexType,
        [](const int32_t& version, const knowhere::Object& object) {
            auto index = knowhere::Index<StreamLoadTestIndexNode>::Create(
                version, object);
            return knowhere::Index<knowhere::IndexNode>(std::move(index));
        },
        knowhere::feature::FLOAT32 | knowhere::feature::DISK);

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
    auto wire_count = milvus::index::ToValidDataCount(total_count);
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

    local_chunk_manager->Remove(valid_data_path);
    ASSERT_FALSE(local_chunk_manager->Exist(valid_data_path));

    milvus::index::VectorDiskAnnIndex<float> loaded_index(
        DataType::NONE,
        kStreamLoadTestIndexType,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    milvus::Config load_config;
    load_config[DIM_KEY] = 128;
    load_config["index_files"] = index_files;
    loaded_index.Load(milvus::tracer::TraceContext{}, load_config);

    EXPECT_FALSE(
        local_chunk_manager->Exist(local_index_prefix + "/_mem.index.bin"));
    ASSERT_TRUE(local_chunk_manager->Exist(valid_data_path));
    ASSERT_TRUE(loaded_index.GetOffsetMapping().IsEnabled());
    EXPECT_EQ(loaded_index.GetOffsetMapping().GetTotalCount(), total_count);
    EXPECT_EQ(loaded_index.GetOffsetMapping().GetValidCount(), valid_count);
    EXPECT_EQ(loaded_index.GetDim(), 128);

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

            std::string insert_file_path = "/tmp/diskann/nullable_" +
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
                        file_manager->CacheRawDataToDisk<float>(config);
                } else if (vec_type.data_type == DataType::VECTOR_INT8) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<int8_t>(config);
                } else if (vec_type.data_type == DataType::VECTOR_FLOAT16) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<knowhere::fp16>(
                            config);
                } else if (vec_type.data_type == DataType::VECTOR_BFLOAT16) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<knowhere::bf16>(
                            config);
                } else if (vec_type.data_type == DataType::VECTOR_BINARY) {
                    local_data_path =
                        file_manager->CacheRawDataToDisk<uint8_t>(config);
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
    auto local_index_path = GetLocalStorageV2Path(context, files.front());
    auto cleanup_index_file = folly::makeGuard(
        [path = local_index_path]() { (void)unlink(path.c_str()); });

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

TEST_F(DiskAnnFileManagerTest, StringIndexSortV3PatternMatchMemoryRoundtrip) {
    FieldDataMeta field_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1001, 1, "index"};
    storage::FileManagerContext context(field_data_meta, index_meta, cm_, fs_);

    milvus::Config load_config;
    load_config[milvus::index::ENABLE_MMAP] = false;
    load_config[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::HIGH;
    RunStringSortV3PatternMatchRoundtrip(context, std::move(load_config));
}

TEST_F(DiskAnnFileManagerTest,
       StringIndexSortV3PatternMatchMmapLowPriorityRoundtrip) {
    FieldDataMeta field_data_meta = {1, 2, 3, 100};
    IndexMeta index_meta = {3, 100, 1002, 1, "index"};
    storage::FileManagerContext context(field_data_meta, index_meta, cm_, fs_);

    milvus::Config load_config;
    load_config[milvus::index::ENABLE_MMAP] = true;
    load_config[milvus::index::MMAP_FILE_PATH] =
        TestLocalPath + "string_sort_v3_pattern_match_low_mmap.idx";
    load_config[milvus::LOAD_PRIORITY] =
        milvus::proto::common::LoadPriority::LOW;
    RunStringSortV3PatternMatchRoundtrip(context, std::move(load_config));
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
    insert_data.SetFieldDataMeta(field_data_meta);
    insert_data.SetTimestamps(0, 100);

    auto serialized_data = insert_data.Serialize(storage::StorageType::Remote);

    std::string insert_file_path = "/tmp/diskann/valid_data_test";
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

    std::string valid_data_path = "/tmp/diskann/valid_data_test_output";
    boost::filesystem::remove_all(valid_data_path);

    milvus::Config config;
    config[INSERT_FILES_KEY] = std::vector<std::string>{insert_file_path};
    config[index::VALID_DATA_PATH_KEY] = valid_data_path;

    auto local_data_path = file_manager->CacheRawDataToDisk<float>(config);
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
        index.UpdateValidData(valid_data.get(), num_rows);

        std::vector<float> vec_data(dim, 0.0f);
        auto dataset = knowhere::GenDataSet(0, dim, vec_data.data());

        milvus::Config config;
        config[DIM_KEY] = dim;
        config[milvus::index::DISK_ANN_BUILD_THREAD_NUM] = "1";

        index.BuildWithDataset(dataset, config);
        auto stats = index.Upload(config);
        files = stats->GetIndexFiles();
    }

    ASSERT_EQ(files.size(), 1);
    EXPECT_NE(files[0].find(milvus::index::VALID_DATA_KEY), std::string::npos);

    milvus::index::VectorDiskAnnIndex<float> loaded_index(
        DataType::NONE,
        knowhere::IndexEnum::INDEX_DISKANN,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber(),
        file_manager_context);

    milvus::Config load_config;
    load_config[DIM_KEY] = dim;
    load_config[milvus::index::DISK_ANN_LOAD_THREAD_NUM] = "1";
    load_config["index_files"] = files;

    loaded_index.Load(milvus::tracer::TraceContext{}, load_config);
    ASSERT_TRUE(loaded_index.GetOffsetMapping().IsEnabled());
    EXPECT_EQ(loaded_index.GetOffsetMapping().GetTotalCount(), num_rows);
    EXPECT_EQ(loaded_index.GetOffsetMapping().GetValidCount(), 0);
    EXPECT_EQ(loaded_index.GetDim(), dim);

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
    index.UpdateValidData(valid_data.get(), num_rows);

    std::vector<float> vec_data(dim, 0.0f);
    auto dataset = knowhere::GenDataSet(0, dim, vec_data.data());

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

    std::string insert_file_path = "/tmp/diskann/non_nullable_test";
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

    std::string valid_data_path = "/tmp/diskann/non_nullable_valid_data";
    boost::filesystem::remove_all(valid_data_path);

    milvus::Config config;
    config[INSERT_FILES_KEY] = std::vector<std::string>{insert_file_path};
    config[index::VALID_DATA_PATH_KEY] = valid_data_path;

    auto local_data_path = file_manager->CacheRawDataToDisk<float>(config);
    ASSERT_FALSE(local_data_path.empty());

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();

    EXPECT_FALSE(local_chunk_manager->Exist(valid_data_path))
        << "valid_data file should NOT be created for non-nullable field";

    local_chunk_manager->Remove(local_data_path);
    cm_->Remove(insert_file_path);
}
