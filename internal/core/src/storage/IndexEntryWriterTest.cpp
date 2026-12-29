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

#include <folly/futures/Future.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/ManualExecutor.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <folly/executors/InlineExecutor.h>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "folly/CancellationToken.h"
#include "folly/ScopeGuard.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "common/Common.h"
#include "common/EasyAssert.h"
#include "common/Utils.h"
#include "filemanager/InputStream.h"
#include "test_utils/Constants.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryEncryptedLocalWriter.h"
#include "storage/IndexEntryReader.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalFileIOPool.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/PluginLoader.h"
#include "storage/RemoteInputStream.h"
#include "storage/RemoteOutputStream.h"
#include "storage/ThreadPools.h"

using namespace milvus::storage;
using milvus::LoadSchedulingPriority;
using milvus::cachinglayer::LoadAdmissionController;

namespace {

class IndexEntryStreamConfigGuard {
 public:
    IndexEntryStreamConfigGuard()
        : budget_(LoadAdmissionController::GetInstance()),
          capacity_bytes_(budget_.CapacityBytes()),
          capacity_slots_(budget_.CapacitySlots()) {
    }

    ~IndexEntryStreamConfigGuard() {
        budget_.SetCapacityBytes(capacity_bytes_);
        budget_.SetCapacitySlots(capacity_slots_);
    }

 private:
    LoadAdmissionController& budget_;
    size_t capacity_bytes_;
    size_t capacity_slots_;
};

constexpr size_t kMockTagSize = 4;
constexpr char kMockTag[kMockTagSize] = {'M', 'O', 'C', 'K'};

// Simple XOR-based mock cipher for testing (NOT for production use!)
class MockEncryptor : public plugin::IEncryptor {
 public:
    explicit MockEncryptor(uint8_t key) : key_(key) {
    }

    std::string
    Encrypt(const std::string& plaintext) const override {
        return Encrypt(plaintext.data(), plaintext.size());
    }

    std::string
    Encrypt(std::string_view plaintext) const override {
        return Encrypt(plaintext.data(), plaintext.size());
    }

    std::string
    Encrypt(const void* data, size_t len) const override {
        // Mimics an AEAD: a fixed tag is encrypted together with the payload so
        // that decrypting with the wrong key fails loudly instead of returning
        // garbage. The ciphertext must NOT carry its own key - the DEK can only
        // come from the EDEK persisted next to the data.
        std::string result;
        result.reserve(kMockTagSize + len);
        for (size_t i = 0; i < kMockTagSize; i++) {
            result.push_back(static_cast<char>(kMockTag[i] ^ key_));
        }
        const auto* src = static_cast<const uint8_t*>(data);
        for (size_t i = 0; i < len; i++) {
            result.push_back(static_cast<char>(src[i] ^ key_));
        }
        return result;
    }

    std::string
    GetKey() const override {
        return std::string(1, static_cast<char>(key_));
    }

 private:
    uint8_t key_;
};

class MockDecryptor : public plugin::IDecryptor {
 public:
    explicit MockDecryptor(uint8_t key) : key_(key) {
    }

    std::string
    Decrypt(const std::string& ciphertext) const override {
        return Decrypt(ciphertext.data(), ciphertext.size());
    }

    std::string
    Decrypt(std::string_view ciphertext) const override {
        return Decrypt(ciphertext.data(), ciphertext.size());
    }

    std::string
    Decrypt(const void* data, size_t len) const override {
        if (len < kMockTagSize) {
            throw std::runtime_error("Decryption failed: ciphertext too short");
        }
        const auto* src = static_cast<const uint8_t*>(data);
        for (size_t i = 0; i < kMockTagSize; i++) {
            if (static_cast<uint8_t>(src[i] ^ key_) !=
                static_cast<uint8_t>(kMockTag[i])) {
                // Same failure mode as a real AEAD fed the wrong DEK.
                throw std::runtime_error(
                    "Decryption failed: mock authentication tag mismatch");
            }
        }
        std::string result;
        result.reserve(len - kMockTagSize);
        for (size_t i = kMockTagSize; i < len; i++) {
            result.push_back(static_cast<char>(src[i] ^ key_));
        }
        return result;
    }

    std::string
    GetKey() const override {
        return std::string(1, static_cast<char>(key_));
    }

 private:
    uint8_t key_;
};

class MockCipherPlugin : public plugin::ICipherPlugin {
 public:
    std::string
    getPluginName() const override {
        return "CipherPlugin";
    }

    void
    Update(int64_t, int64_t, const std::string&) override {
    }

    // Mint a fresh DEK on every call, exactly like the production cipher
    // plugin does. Whoever encrypts must persist the matching EDEK, otherwise
    // the data can never be decrypted again.
    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptor(int64_t, int64_t) const override {
        // 1..255, never 0: a zero XOR key would turn encryption into a no-op.
        auto key = static_cast<uint8_t>(1 + next_key_.fetch_add(1) % 255);
        return {std::make_shared<MockEncryptor>(key),
                std::string(1, static_cast<char>(key))};
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptor(int64_t, int64_t, const std::string& edek) const override {
        if (edek.size() != 1) {
            throw std::runtime_error(
                "Get decryptor failed: mock edek must carry exactly one key");
        }
        return std::make_shared<MockDecryptor>(static_cast<uint8_t>(edek[0]));
    }

    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptorForKeyset(int64_t ez_id,
                          int64_t coll_id,
                          const std::string&) override {
        return GetEncryptor(ez_id, coll_id);
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptorForKeyset(int64_t ez_id,
                          int64_t coll_id,
                          const std::string&,
                          const std::string& edek) const override {
        return GetDecryptor(ez_id, coll_id, edek);
    }

 private:
    mutable std::atomic<uint32_t> next_key_{0};
};

class ExpandingMockEncryptor : public plugin::IEncryptor {
 public:
    std::string
    Encrypt(const std::string& plaintext) const override {
        return Encrypt(plaintext.data(), plaintext.size());
    }

    std::string
    Encrypt(std::string_view plaintext) const override {
        return Encrypt(plaintext.data(), plaintext.size());
    }

    std::string
    Encrypt(const void*, size_t len) const override {
        return std::string(4 * len + 17, 'E');
    }

    std::string
    GetKey() const override {
        return {};
    }
};

class ExpandingMockCipherPlugin : public plugin::ICipherPlugin {
 public:
    std::string
    getPluginName() const override {
        return "ExpandingCipherPlugin";
    }

    void
    Update(int64_t, int64_t, const std::string&) override {
    }

    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptor(int64_t, int64_t) const override {
        return {std::make_shared<ExpandingMockEncryptor>(), "expanding_edek"};
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptor(int64_t, int64_t, const std::string&) const override {
        return nullptr;
    }

    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptorForKeyset(int64_t ez_id,
                          int64_t coll_id,
                          const std::string&) override {
        return GetEncryptor(ez_id, coll_id);
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptorForKeyset(int64_t ez_id,
                          int64_t coll_id,
                          const std::string&,
                          const std::string& safe_key) const override {
        return GetDecryptor(ez_id, coll_id, safe_key);
    }
};

class DelayedFailingInputStream : public milvus::InputStream {
 public:
    struct Rule {
        size_t offset;
        std::chrono::milliseconds delay;
        bool fail;
        std::function<void()> before_read{};
    };

    DelayedFailingInputStream(std::shared_ptr<milvus::InputStream> base,
                              std::vector<Rule> rules)
        : base_(std::move(base)), rules_(std::move(rules)) {
    }

    size_t
    Size() const override {
        return base_->Size();
    }

    bool
    Seek(int64_t offset) override {
        return base_->Seek(offset);
    }

    size_t
    Tell() const override {
        return base_->Tell();
    }

    bool
    Eof() const override {
        return base_->Eof();
    }

    size_t
    Read(void* ptr, size_t size) override {
        return base_->Read(ptr, size);
    }

    size_t
    ReadAt(void* ptr, size_t offset, size_t size) override {
        for (const auto& rule : rules_) {
            if (rule.offset == offset) {
                if (rule.before_read) {
                    rule.before_read();
                }
                std::this_thread::sleep_for(rule.delay);
                if (rule.fail) {
                    return 0;
                }
                break;
            }
        }
        return base_->ReadAt(ptr, offset, size);
    }

    size_t
    Read(int fd, size_t size) override {
        return base_->Read(fd, size);
    }

 private:
    std::shared_ptr<milvus::InputStream> base_;
    std::vector<Rule> rules_;
};

class RecordingInputStream : public milvus::InputStream {
 public:
    struct ReadRange {
        size_t offset;
        size_t size;
    };

    explicit RecordingInputStream(std::shared_ptr<milvus::InputStream> base)
        : base_(std::move(base)) {
    }

    const std::vector<ReadRange>&
    ReadRanges() const {
        return read_ranges_;
    }

    size_t
    Size() const override {
        return base_->Size();
    }

    bool
    Seek(int64_t offset) override {
        return base_->Seek(offset);
    }

    size_t
    Tell() const override {
        return base_->Tell();
    }

    bool
    Eof() const override {
        return base_->Eof();
    }

    size_t
    Read(void* ptr, size_t size) override {
        return base_->Read(ptr, size);
    }

    size_t
    ReadAt(void* ptr, size_t offset, size_t size) override {
        read_ranges_.push_back({offset, size});
        return base_->ReadAt(ptr, offset, size);
    }

    size_t
    Read(int fd, size_t size) override {
        return base_->Read(fd, size);
    }

 private:
    std::shared_ptr<milvus::InputStream> base_;
    std::vector<ReadRange> read_ranges_;
};

class TrackingDelayedInputStream : public milvus::InputStream {
 public:
    TrackingDelayedInputStream(std::shared_ptr<milvus::InputStream> base,
                               size_t tracked_read_size,
                               std::chrono::milliseconds delay)
        : base_(std::move(base)),
          tracked_read_size_(tracked_read_size),
          delay_(delay) {
    }

    void
    EnableTracking() {
        tracking_enabled_.store(true);
    }

    size_t
    MaxActiveReads() const {
        return max_active_reads_.load();
    }

    size_t
    Size() const override {
        return base_->Size();
    }

    bool
    Seek(int64_t offset) override {
        return base_->Seek(offset);
    }

    size_t
    Tell() const override {
        return base_->Tell();
    }

    bool
    Eof() const override {
        return base_->Eof();
    }

    size_t
    Read(void* ptr, size_t size) override {
        return base_->Read(ptr, size);
    }

    size_t
    ReadAt(void* ptr, size_t offset, size_t size) override {
        if (!tracking_enabled_.load() || size != tracked_read_size_) {
            return base_->ReadAt(ptr, offset, size);
        }

        auto active = active_reads_.fetch_add(1) + 1;
        UpdateMaxActiveReads(active);
        std::this_thread::sleep_for(delay_);
        try {
            auto bytes_read = base_->ReadAt(ptr, offset, size);
            active_reads_.fetch_sub(1);
            return bytes_read;
        } catch (...) {
            active_reads_.fetch_sub(1);
            throw;
        }
    }

    size_t
    Read(int fd, size_t size) override {
        return base_->Read(fd, size);
    }

 private:
    void
    UpdateMaxActiveReads(size_t active) {
        auto current = max_active_reads_.load();
        while (active > current &&
               !max_active_reads_.compare_exchange_weak(current, active)) {
        }
    }

    std::shared_ptr<milvus::InputStream> base_;
    size_t tracked_read_size_;
    std::chrono::milliseconds delay_;
    std::atomic<bool> tracking_enabled_{false};
    std::atomic<size_t> active_reads_{0};
    std::atomic<size_t> max_active_reads_{0};
};

}  // namespace

namespace {

std::string
GetRootPath() {
    return TestLocalPath + "index_writer_test";
}
const std::string kV3FilePath = "test_v3_index";

std::vector<uint8_t>
GeneratePattern(size_t size) {
    std::vector<uint8_t> data(size);
    for (size_t i = 0; i < size; ++i) {
        data[i] = static_cast<uint8_t>(i % 256);
    }
    return data;
}

void
VerifyPattern(const std::vector<uint8_t>& data, size_t expected_size) {
    ASSERT_EQ(data.size(), expected_size);
    for (size_t i = 0; i < expected_size; ++i) {
        ASSERT_EQ(data[i], static_cast<uint8_t>(i % 256))
            << "Mismatch at byte " << i;
    }
}

}  // namespace

class IndexEntryWriterV3Test : public testing::Test {
 public:
    void
    SetUp() override {
        auto conf = milvus_storage::ArrowFileSystemConfig();
        conf.storage_type = "local";
        conf.root_path = GetRootPath();
        auto result = milvus_storage::CreateArrowFileSystem(conf);
        ASSERT_TRUE(result.ok()) << result.status().ToString();
        fs_ = result.ValueOrDie();
    }

    void
    TearDown() override {
        if (fs_) {
            fs_->DeleteDirContents("");
        }
    }

 protected:
    std::shared_ptr<milvus::OutputStream>
    CreateOutputStream(const std::string& path) {
        auto result = fs_->OpenOutputStream(path);
        EXPECT_TRUE(result.ok()) << result.status().ToString();
        return std::make_shared<RemoteOutputStream>(
            std::move(result.ValueOrDie()));
    }

    std::shared_ptr<milvus::InputStream>
    CreateInputStream(const std::string& path) {
        auto result = fs_->OpenInputFile(path);
        EXPECT_TRUE(result.ok()) << result.status().ToString();
        return std::make_shared<RemoteInputStream>(
            std::move(result.ValueOrDie()));
    }

    int64_t
    GetFileSize(const std::string& path) {
        auto info = fs_->GetFileInfo(path);
        EXPECT_TRUE(info.ok()) << info.status().ToString();
        return info.ValueOrDie().size();
    }

    milvus_storage::ArrowFileSystemPtr fs_;
};

TEST_F(IndexEntryWriterV3Test, SmallMemoryEntryRoundtrip) {
    const std::string file_path = kV3FilePath + "_small";
    const size_t entry_size =
        512 * 1024;  // 512 KB, well under 1MB cache threshold
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        EXPECT_EQ(writer.IsEncrypted(), std::optional<bool>(false));
        writer.WriteEntry("small_entry", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    auto entry = reader->ReadEntry("small_entry");
    VerifyPattern(entry.data, entry_size);
}

TEST_F(IndexEntryWriterV3Test, LargeMemoryEntryRoundtrip) {
    const std::string file_path = kV3FilePath + "_large";
    const size_t entry_size =
        17 * 1024 * 1024;  // 17 MB, exceeds 16MB threshold
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("large_entry", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    auto entry = reader->ReadEntry("large_entry");
    VerifyPattern(entry.data, entry_size);
}

TEST_F(IndexEntryWriterV3Test, FdEntryRoundtrip) {
    const std::string file_path = kV3FilePath + "_fd";
    const size_t entry_size = 2 * 1024 * 1024;  // 2 MB
    auto data = GeneratePattern(entry_size);

    std::string tmp_relative = "fd_source.bin";
    std::string tmp_absolute = GetRootPath() + "/" + tmp_relative;
    {
        auto tmp_out = CreateOutputStream(tmp_relative);
        tmp_out->Write(data.data(), data.size());
        tmp_out->Close();
    }

    int fd = ::open(tmp_absolute.c_str(), O_RDONLY);
    ASSERT_NE(fd, -1) << "Failed to open temp file: " << strerror(errno);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("fd_entry", fd, entry_size);
        writer.Finish();
    }
    ::close(fd);

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    auto entry = reader->ReadEntry("fd_entry");
    VerifyPattern(entry.data, entry_size);
}

TEST_F(IndexEntryWriterV3Test, MultipleEntriesRoundtrip) {
    const std::string file_path = kV3FilePath + "_multi";
    const size_t meta_size = 128;
    const size_t data_size = 4 * 1024 * 1024;  // 4 MB

    auto meta_data = GeneratePattern(meta_size);
    auto index_data = GeneratePattern(data_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("META", meta_data.data(), meta_data.size());
        writer.WriteEntry("DATA", index_data.data(), index_data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    auto meta_entry = reader->ReadEntry("META");
    VerifyPattern(meta_entry.data, meta_size);

    auto data_entry = reader->ReadEntry("DATA");
    VerifyPattern(data_entry.data, data_size);
}

TEST_F(IndexEntryWriterV3Test, DuplicateNameThrows) {
    const std::string file_path = kV3FilePath + "_dup";
    auto data = GeneratePattern(64);

    auto output = CreateOutputStream(file_path);
    IndexEntryDirectStreamWriter writer(output);
    writer.WriteEntry("entry", data.data(), data.size());

    EXPECT_THROW(writer.WriteEntry("entry", data.data(), data.size()),
                 milvus::SegcoreError);
}

TEST_F(IndexEntryWriterV3Test, ReadEntryToFile) {
    const std::string file_path = kV3FilePath + "_tofile";
    const size_t entry_size = 1024 * 1024;  // 1 MB
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("file_entry", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::string local_file = GetRootPath() + "/read_entry_output.bin";
    reader->ReadEntryToFile("file_entry", local_file);

    std::ifstream ifs(local_file, std::ios::binary | std::ios::ate);
    ASSERT_TRUE(ifs.is_open());
    size_t read_size = ifs.tellg();
    ASSERT_EQ(read_size, entry_size);

    ifs.seekg(0);
    std::vector<uint8_t> read_data(read_size);
    ifs.read(reinterpret_cast<char*>(read_data.data()), read_size);
    VerifyPattern(read_data, entry_size);

    ::unlink(local_file.c_str());
}

TEST_F(IndexEntryWriterV3Test, ReadEntriesToFiles) {
    const std::string file_path = kV3FilePath + "_tofiles";
    const size_t size_a = 256 * 1024;
    const size_t size_b = 512 * 1024;

    auto data_a = GeneratePattern(size_a);
    auto data_b = GeneratePattern(size_b);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("entry_a", data_a.data(), data_a.size());
        writer.WriteEntry("entry_b", data_b.data(), data_b.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::string file_a = GetRootPath() + "/output_a.bin";
    std::string file_b = GetRootPath() + "/output_b.bin";

    std::vector<std::pair<std::string, std::string>> pairs = {
        {"entry_a", file_a}, {"entry_b", file_b}};
    reader->ReadEntriesToFiles(pairs);

    auto verify_file = [](const std::string& path, size_t expected_size) {
        std::ifstream ifs(path, std::ios::binary | std::ios::ate);
        ASSERT_TRUE(ifs.is_open()) << "Failed to open: " << path;
        size_t read_size = ifs.tellg();
        ASSERT_EQ(read_size, expected_size);
        ifs.seekg(0);
        std::vector<uint8_t> buf(read_size);
        ifs.read(reinterpret_cast<char*>(buf.data()), read_size);
        VerifyPattern(buf, expected_size);
    };

    verify_file(file_a, size_a);
    verify_file(file_b, size_b);

    ::unlink(file_a.c_str());
    ::unlink(file_b.c_str());
}

TEST_F(IndexEntryWriterV3Test, DirectoryEntries) {
    const std::string file_path = kV3FilePath + "_names";
    auto data = GeneratePattern(64);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("alpha", data.data(), data.size());
        writer.WriteEntry("beta", data.data(), data.size());
        writer.WriteEntry("gamma", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    const auto& entries = reader->Directory().Entries();
    ASSERT_EQ(entries.size(), 4);
    EXPECT_EQ(entries[0].name, "__meta__");
    EXPECT_EQ(entries[1].name, "alpha");
    EXPECT_EQ(entries[2].name, "beta");
    EXPECT_EQ(entries[3].name, "gamma");
}

TEST_F(IndexEntryWriterV3Test, EntryNotFound) {
    const std::string file_path = kV3FilePath + "_notfound";
    auto data = GeneratePattern(64);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("exists", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    EXPECT_THROW(reader->ReadEntry("does_not_exist"), milvus::SegcoreError);
}

TEST_F(IndexEntryWriterV3Test, SmallEntryCache) {
    const std::string file_path = kV3FilePath + "_cache";
    const size_t entry_size = 256;  // well under 1MB cache threshold
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("cached_entry", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    auto entry1 = reader->ReadEntry("cached_entry");
    auto entry2 = reader->ReadEntry("cached_entry");

    ASSERT_EQ(entry1.data.size(), entry2.data.size());
    EXPECT_EQ(
        std::memcmp(entry1.data.data(), entry2.data.data(), entry1.data.size()),
        0);
    VerifyPattern(entry1.data, entry_size);
}

TEST_F(IndexEntryWriterV3Test, GetTotalBytesWritten) {
    const std::string file_path = kV3FilePath + "_totalbytes";
    const size_t entry_size = 1024;
    auto data = GeneratePattern(entry_size);

    auto output = CreateOutputStream(file_path);
    IndexEntryDirectStreamWriter writer(output);
    writer.WriteEntry("entry", data.data(), data.size());
    writer.Finish();

    size_t total = writer.GetTotalBytesWritten();
    EXPECT_GT(total, entry_size);

    int64_t actual_file_size = GetFileSize(file_path);
    EXPECT_EQ(total, static_cast<size_t>(actual_file_size));
}

TEST_F(IndexEntryWriterV3Test, WriteAfterFinishThrows) {
    const std::string file_path = kV3FilePath + "_afterfinish";
    auto data = GeneratePattern(64);

    auto output = CreateOutputStream(file_path);
    IndexEntryDirectStreamWriter writer(output);
    writer.WriteEntry("entry", data.data(), data.size());
    writer.Finish();

    EXPECT_THROW(writer.WriteEntry("another", data.data(), data.size()),
                 milvus::SegcoreError);
}

TEST_F(IndexEntryWriterV3Test, MixedSizeEntries) {
    const std::string file_path = kV3FilePath + "_mixed";
    const size_t tiny_size = 48;
    const size_t large_size = 17 * 1024 * 1024;  // 17 MB

    auto tiny_data = GeneratePattern(tiny_size);
    auto large_data = GeneratePattern(large_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("tiny_meta", tiny_data.data(), tiny_data.size());
        writer.WriteEntry("large_data", large_data.data(), large_data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    const auto& entries = reader->Directory().Entries();
    ASSERT_EQ(entries.size(), 3);
    EXPECT_EQ(entries[0].name, "__meta__");
    EXPECT_EQ(entries[1].name, "large_data");
    EXPECT_EQ(entries[2].name, "tiny_meta");

    auto tiny_entry = reader->ReadEntry("tiny_meta");
    VerifyPattern(tiny_entry.data, tiny_size);

    auto large_entry = reader->ReadEntry("large_data");
    VerifyPattern(large_entry.data, large_size);
}

TEST_F(IndexEntryWriterV3Test, SetMetaRoundtrip) {
    const std::string file_path = kV3FilePath + "_meta";
    auto data = GeneratePattern(256);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.PutMeta("index_type", std::string("bitmap"));
        writer.PutMeta("build_id", 42);
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    // Verify __meta__ entry is present
    EXPECT_TRUE(reader->Directory().HasEntry("__meta__"));

    // Read and verify the meta content via GetMeta
    EXPECT_EQ(reader->IndexMeta().at("index_type").get<std::string>(),
              "bitmap");
    EXPECT_EQ(reader->IndexMeta().at("build_id").get<int>(), 42);

    // Regular data entry should still be readable
    auto data_entry = reader->ReadEntry("data");
    VerifyPattern(data_entry.data, 256);
}

TEST_F(IndexEntryWriterV3Test, EmptyMetaRoundtrip) {
    const std::string file_path = kV3FilePath + "_emptymeta";
    auto data = GeneratePattern(128);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("entry", data.data(), data.size());
        // No PutMeta calls - meta_json_ defaults to empty JSON object
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    // __meta__ entry should exist with empty JSON object "{}"
    auto meta_entry = reader->ReadEntry("__meta__");
    std::string meta_str(reinterpret_cast<const char*>(meta_entry.data.data()),
                         meta_entry.data.size());
    EXPECT_EQ(meta_str, "{}");

    auto data_entry = reader->ReadEntry("entry");
    VerifyPattern(data_entry.data, 128);
}

TEST_F(IndexEntryWriterV3Test, ReadEntriesToFilesMultiRangeParallel) {
    // Test ReadEntriesToFiles with multiple large entries, each requiring
    // multiple ranges (> 16MB each). This tests the parallel download path
    // where all ranges from all entries are submitted at once.
    const std::string file_path = kV3FilePath + "_multirange";

    // Each entry > 16MB to require multiple ranges
    const size_t size_a = 35 * 1024 * 1024;  // 35 MB = 3 ranges
    const size_t size_b = 50 * 1024 * 1024;  // 50 MB = 4 ranges
    const size_t size_c = 20 * 1024 * 1024;  // 20 MB = 2 ranges
    // Total: 9 parallel range tasks across 3 entries

    auto data_a = GeneratePattern(size_a);
    auto data_b = GeneratePattern(size_b);
    auto data_c = GeneratePattern(size_c);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("entry_a", data_a.data(), data_a.size());
        writer.WriteEntry("entry_b", data_b.data(), data_b.size());
        writer.WriteEntry("entry_c", data_c.data(), data_c.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::string file_a = GetRootPath() + "/multirange_a.bin";
    std::string file_b = GetRootPath() + "/multirange_b.bin";
    std::string file_c = GetRootPath() + "/multirange_c.bin";

    std::vector<std::pair<std::string, std::string>> pairs = {
        {"entry_a", file_a}, {"entry_b", file_b}, {"entry_c", file_c}};
    reader->ReadEntriesToFiles(pairs);

    auto verify_file = [](const std::string& path, size_t expected_size) {
        std::ifstream ifs(path, std::ios::binary | std::ios::ate);
        ASSERT_TRUE(ifs.is_open()) << "Failed to open: " << path;
        size_t read_size = ifs.tellg();
        ASSERT_EQ(read_size, expected_size);
        ifs.seekg(0);
        std::vector<uint8_t> buf(read_size);
        ifs.read(reinterpret_cast<char*>(buf.data()), read_size);
        VerifyPattern(buf, expected_size);
    };

    verify_file(file_a, size_a);
    verify_file(file_b, size_b);
    verify_file(file_c, size_c);

    ::unlink(file_a.c_str());
    ::unlink(file_b.c_str());
    ::unlink(file_c.c_str());
}

// =============================================================================
// Edge Case Tests: Directory Table and Meta Entry size boundaries
// =============================================================================

TEST_F(IndexEntryWriterV3Test, LargeDirectoryTableNeedsSecondIO) {
    // Create many entries with long names to make directory table > 64KB
    // This tests the second IO path in ReadFooterAndDirectory()
    const std::string file_path = kV3FilePath + "_largedir";
    auto small_data = GeneratePattern(64);

    // Each entry in directory table is roughly:
    // {"name":"...", "offset":N, "size":N, "crc32":"XXXXXXXX"}
    // ~60 bytes per entry + name length
    // Need ~1100 entries with 50-char names to exceed 64KB
    const size_t num_entries = 1200;
    const std::string name_prefix =
        "entry_with_a_very_long_name_to_inflate_dir_";

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        for (size_t i = 0; i < num_entries; i++) {
            std::string name = name_prefix + std::to_string(i);
            writer.WriteEntry(name, small_data.data(), small_data.size());
        }
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    const auto& entries = reader->Directory().Entries();
    // +1 for __meta__
    ASSERT_EQ(entries.size(), num_entries + 1);

    // Verify a few entries
    auto entry0 = reader->ReadEntry(name_prefix + "0");
    VerifyPattern(entry0.data, 64);

    auto entry_last = reader->ReadEntry(name_prefix + "1199");
    VerifyPattern(entry_last.data, 64);
}

TEST_F(IndexEntryWriterV3Test, ReadDirectoryReadsOnlyFileTail) {
    const std::string file_path = kV3FilePath + "_inspect_tail_only";
    auto data = GeneratePattern(1024);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input =
        std::make_shared<RecordingInputStream>(CreateInputStream(file_path));
    auto file_size = input->Size();
    auto [directory, encryption] =
        ReadIndexEntryDirectory(input, file_size, {});

    EXPECT_FALSE(encryption.has_value());
    ASSERT_EQ(input->ReadRanges().size(), 1);
    auto tail_size = std::min<size_t>(file_size, 64 * 1024);
    EXPECT_EQ(input->ReadRanges()[0].offset, file_size - tail_size);
    EXPECT_EQ(input->ReadRanges()[0].size, tail_size);
}

TEST_F(IndexEntryWriterV3Test, ReadDirectoryDoesNotPrefetchLargeMeta) {
    const std::string file_path = kV3FilePath + "_inspect_large_meta";
    auto data = GeneratePattern(1024);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.PutMeta("large_field", std::string(70 * 1024, 'X'));
        writer.Finish();
    }

    auto input =
        std::make_shared<RecordingInputStream>(CreateInputStream(file_path));
    auto file_size = input->Size();
    auto [directory, encryption] =
        ReadIndexEntryDirectory(input, file_size, {});

    EXPECT_FALSE(encryption.has_value());
    auto non_magic_reads = std::count_if(
        input->ReadRanges().begin(),
        input->ReadRanges().end(),
        [](const RecordingInputStream::ReadRange& range) {
            return range.offset != 0 || range.size != MILVUS_V3_MAGIC_SIZE;
        });
    EXPECT_EQ(non_magic_reads, 1);
}

TEST_F(IndexEntryWriterV3Test, LargeMetaLoadsSeparatelyFromDirectory) {
    // Directory table fits in the first 64KB. The large meta entry is read
    // separately by ReadEntry instead of being prefetched with the directory.
    const std::string file_path = kV3FilePath + "_largemetasmalldir";

    // Keep the directory small while making the meta larger than the initial
    // tail read.
    auto data = GeneratePattern(1024);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());

        // Add a large meta value (~70KB of repeated string)
        std::string large_value(70 * 1024, 'X');
        writer.PutMeta("large_field", large_value);
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    // Verify meta can be read
    auto meta_value = reader->IndexMeta().at("large_field").get<std::string>();
    ASSERT_EQ(meta_value.size(), 70 * 1024);
    ASSERT_EQ(meta_value, std::string(70 * 1024, 'X'));

    // Verify data entry
    auto entry = reader->ReadEntry("data");
    VerifyPattern(entry.data, 1024);
}

TEST_F(IndexEntryWriterV3Test, LargeMetaEntryMultiRange) {
    // Meta entry > 16MB requires multiple range reads
    const std::string file_path = kV3FilePath + "_hugemetamultirange";

    auto data = GeneratePattern(256);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());

        // Create meta with ~20MB of data (will need 2 ranges to read)
        std::string huge_value(20 * 1024 * 1024, 'Y');
        writer.PutMeta("huge_field", huge_value);
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    // Verify large meta
    auto meta_value = reader->IndexMeta().at("huge_field").get<std::string>();
    ASSERT_EQ(meta_value.size(), 20 * 1024 * 1024);
    ASSERT_EQ(meta_value[0], 'Y');
    ASSERT_EQ(meta_value[meta_value.size() - 1], 'Y');

    // Verify data entry
    auto entry = reader->ReadEntry("data");
    VerifyPattern(entry.data, 256);
}

// =============================================================================
// Encrypted Entry Tests (using MockCipherPlugin)
// =============================================================================

class IndexEntryEncryptedV3Test : public IndexEntryWriterV3Test {
 protected:
    void
    SetUp() override {
        IndexEntryWriterV3Test::SetUp();
        mock_cipher_ = std::make_shared<MockCipherPlugin>();
        // The read path resolves the cipher plugin through the loader
        // singleton, so the same mock must be visible there.
        PluginLoader::GetInstance().registerPluginForTest(mock_cipher_);
    }

    void
    TearDown() override {
        PluginLoader::GetInstance().unregisterPluginForTest("CipherPlugin");
        IndexEntryWriterV3Test::TearDown();
    }

    // Reads an entry back through the public reader, using nothing but what
    // the file itself persisted. This is what lets these tests catch a writer
    // that encrypts with a DEK whose EDEK was never stored.
    void
    VerifyEncryptedEntry(const std::string& file_path,
                         const std::string& entry_name,
                         size_t expected_size) {
        auto input = CreateInputStream(file_path);
        int64_t file_size = GetFileSize(file_path);
        auto reader = IndexEntryReader::Open(input, file_size, 100);
        auto entry = reader->ReadEntry(entry_name);
        ASSERT_EQ(entry.data.size(), expected_size);
        VerifyPattern(entry.data, expected_size);
    }

    std::shared_ptr<MockCipherPlugin> mock_cipher_;
};

TEST_F(IndexEntryEncryptedV3Test, UnifiedWriterRequiresCipherPlugin) {
    auto& loader = PluginLoader::GetInstance();
    FileManagerContext context({100, 2, 3, 101},
                               {3, 101, 1000, 1},
                               std::make_shared<LocalChunkManager>("remote"),
                               fs_);
    context.set_plugin_context(
        loader.registerCipherPluginContext(1, 100, "key"));
    MemFileManagerImpl manager(context);
    loader.unregisterPluginForTest("CipherPlugin");

    for (bool is_index : {true, false}) {
        const auto prefix = is_index ? manager.GetRemoteIndexObjectPrefix()
                                     : manager.GetRemoteTextLogPrefix();
        try {
            manager.CreateIndexEntryWriterUnified(kV3FilePath, is_index);
            ADD_FAILURE() << "opened a plaintext writer for an encrypted index";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::ConfigInvalid);
        }
        auto info = fs_->GetFileInfo(prefix + "/" + kV3FilePath);
        ASSERT_TRUE(info.ok());
        EXPECT_EQ(info.ValueOrDie().type(), arrow::fs::FileType::NotFound);
    }
}

TEST_F(IndexEntryEncryptedV3Test, UnifiedWriterRoundtrip) {
    constexpr int64_t kEzId = 1;
    FileManagerContext context({100, 2, 3, 101},
                               {3, 101, 1000, 1},
                               std::make_shared<LocalChunkManager>("remote"),
                               fs_);
    const auto data = GeneratePattern(1024);
    for (bool encrypted : {false, true}) {
        const auto path =
            kV3FilePath + (encrypted ? "_unified_encrypted" : "_unified_plain");
        if (encrypted) {
            context.set_plugin_context(
                PluginLoader::GetInstance().registerCipherPluginContext(
                    kEzId, 100, "key"));
        }
        MemFileManagerImpl manager(context);
        const auto prefix = manager.GetRemoteIndexObjectPrefix();
        ASSERT_TRUE(fs_->CreateDir(prefix, true).ok());
        auto writer = manager.CreateIndexEntryWriterUnified(path);
        EXPECT_EQ(dynamic_cast<IndexEntryEncryptedLocalWriter*>(writer.get()) !=
                      nullptr,
                  encrypted);
        writer->WriteEntry("data", data.data(), data.size());
        writer->Finish();
        auto input = manager.OpenInputStream(path);
        const auto encryption =
            ReadIndexEntryDirectory(input, input->Size(), {}).second;
        ASSERT_EQ(encryption.has_value(), encrypted);
        if (encrypted) {
            EXPECT_EQ(encryption->ez_id, kEzId);
            EXPECT_FALSE(encryption->edek.empty());
        }
        auto reader = IndexEntryReader::Open(input, input->Size(), 100);
        EXPECT_EQ(reader->ReadEntry("data").data, data);
    }
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedDirectorySliceBounds) {
    const auto path = kV3FilePath + "_bounds";
    const auto data = GeneratePattern(kStreamSliceAlignment + 1);
    {
        IndexEntryEncryptedLocalWriter writer(path,
                                              fs_,
                                              mock_cipher_,
                                              1,
                                              100,
                                              GetRootPath(),
                                              kStreamSliceAlignment);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    // The first data slice starts at zero and the last meta slice ends
    // exactly at the directory. Both endpoints are valid.
    VerifyEncryptedEntry(path, "data", data.size());
    auto input = CreateInputStream(path);
    EXPECT_NO_THROW(ReadIndexEntryDirectory(input, input->Size(), {}));
    std::vector<uint8_t> bytes(input->Size());
    ASSERT_EQ(input->ReadAt(bytes.data(), 0, bytes.size()), bytes.size());
    input.reset();

    auto* footer = bytes.data() + bytes.size() - MILVUS_V3_FOOTER_SIZE;
    uint32_t dir_size;
    std::memcpy(&dir_size, footer + 28, sizeof(dir_size));
    auto* dir = footer - dir_size;
    const uint64_t region = dir - bytes.data() - MILVUS_V3_MAGIC_SIZE;
    auto directory = nlohmann::json::parse(dir, footer);
    auto& slices = directory.at("entries").at(0).at("slices");
    ASSERT_EQ(slices.size(), 2);

    // Mutate a non-meta slice. Open must reject it before any payload read.
    const auto expect_broken = [](auto read) {
        try {
            read();
            ADD_FAILURE() << "accepted an invalid encrypted slice";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::DataFormatBroken);
        }
    };
    constexpr auto max = std::numeric_limits<uint64_t>::max();
    for (const auto& slice : {SliceMeta{0, 0},
                              SliceMeta{region, 1},
                              SliceMeta{region - 1, 2},
                              SliceMeta{region + 1, 1},
                              SliceMeta{max, 2},
                              SliceMeta{1, max}}) {
        SCOPED_TRACE(::testing::Message() << slice.offset << "+" << slice.size);
        slices.back() = {{"offset", slice.offset}, {"size", slice.size}};
        const auto json = directory.dump();
        dir_size = static_cast<uint32_t>(json.size());
        std::memcpy(footer + 28, &dir_size, sizeof(dir_size));
        auto output = CreateOutputStream(path);
        output->Write(bytes.data(), dir - bytes.data());
        output->Write(json.data(), json.size());
        output->Write(footer, MILVUS_V3_FOOTER_SIZE);
        output->Close();

        const auto size = GetFileSize(path);
        expect_broken([&] {
            IndexEntryReader::Open(CreateInputStream(path), size, 100);
        });
        expect_broken([&] {
            ReadIndexEntryDirectory(CreateInputStream(path), size, {});
        });
    }
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedSmallEntryRoundtrip) {
    const std::string file_path = kV3FilePath + "_enc_small";
    const size_t entry_size = 1024;
    auto data = GeneratePattern(entry_size);

    const size_t slice_size = kStreamSliceAlignment;

    {
        // Note: remote_path should be relative to fs root
        IndexEntryEncryptedLocalWriter writer(file_path,
                                              fs_,
                                              mock_cipher_,
                                              /*ez_id=*/1,
                                              /*collection_id=*/100,
                                              GetRootPath(),
                                              slice_size);
        EXPECT_EQ(writer.IsEncrypted(), std::optional<bool>(true));
        writer.WriteEntry("enc_entry", data.data(), data.size());
        writer.Finish();
    }

    // Verify file was created
    auto info = fs_->GetFileInfo(file_path);
    ASSERT_TRUE(info.ok());
    EXPECT_GT(info.ValueOrDie().size(), entry_size);  // ciphertext > plaintext

    VerifyEncryptedEntry(file_path, "enc_entry", entry_size);
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedWriterCreatesMissingTempDir) {
    const std::string file_path = kV3FilePath + "_enc_missing_tmpdir";
    const std::string missing_tmp = GetRootPath() + "/missing_enc_tmp";
    std::filesystem::remove_all(missing_tmp);
    ASSERT_FALSE(std::filesystem::exists(missing_tmp));
    auto cleanup = folly::makeGuard([&missing_tmp]() {
        std::error_code ec;
        std::filesystem::remove_all(missing_tmp, ec);
    });

    const size_t slice_size = kStreamSliceAlignment;
    auto data = GeneratePattern(1024);
    {
        IndexEntryEncryptedLocalWriter writer(file_path,
                                              fs_,
                                              mock_cipher_,
                                              /*ez_id=*/1,
                                              /*collection_id=*/100,
                                              missing_tmp,
                                              slice_size);
        writer.WriteEntry("enc_entry", data.data(), data.size());
        writer.Finish();
    }

    EXPECT_TRUE(std::filesystem::is_directory(missing_tmp));
    VerifyEncryptedEntry(file_path, "enc_entry", 1024);
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedWriterRejectsUnalignedSliceSize) {
    const std::string file_path = kV3FilePath + "_enc_unaligned_slice";
    EXPECT_THROW(IndexEntryEncryptedLocalWriter writer(file_path,
                                                       fs_,
                                                       mock_cipher_,
                                                       /*ez_id=*/1,
                                                       /*collection_id=*/100,
                                                       GetRootPath(),
                                                       1024),
                 milvus::SegcoreError);
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedMultiSliceEntry) {
    // Entry larger than slice_size, requiring multiple slices
    const std::string file_path = kV3FilePath + "_enc_multislice";
    const size_t slice_size = kStreamSliceAlignment;
    const size_t entry_size = 5 * slice_size + 100;
    auto data = GeneratePattern(entry_size);

    {
        IndexEntryEncryptedLocalWriter writer(file_path,
                                              fs_,
                                              mock_cipher_,
                                              /*ez_id=*/1,
                                              /*collection_id=*/100,
                                              GetRootPath(),
                                              slice_size);
        writer.WriteEntry("large_enc", data.data(), data.size());
        writer.Finish();
    }

    auto info = fs_->GetFileInfo(file_path);
    ASSERT_TRUE(info.ok());
    EXPECT_GT(info.ValueOrDie().size(), entry_size);

    VerifyEncryptedEntry(file_path, "large_enc", entry_size);
}

TEST_F(IndexEntryEncryptedV3Test, DirectoryPreservesCiphertextSizes) {
    IndexEntryStreamConfigGuard guard;
    const std::string file_path = kV3FilePath + "_enc_stream_load_info";
    const size_t slice_size = kStreamSliceAlignment;
    const size_t entry_size = 2 * slice_size + 100;
    auto data = GeneratePattern(entry_size);
    auto expanding_cipher = std::make_shared<ExpandingMockCipherPlugin>();

    {
        IndexEntryEncryptedLocalWriter writer(file_path,
                                              fs_,
                                              expanding_cipher,
                                              /*ez_id=*/1,
                                              /*collection_id=*/100,
                                              GetRootPath(),
                                              slice_size);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    auto [directory, encryption] =
        ReadIndexEntryDirectory(input, input->Size(), {});
    ASSERT_TRUE(encryption.has_value());
    const auto& slices =
        std::get<EncryptedEntrySource>(directory.At("data").source).slices;
    ASSERT_EQ(slices.size(), 3);
    EXPECT_EQ(slices[0].remote_bytes, 4 * slice_size + 17);
    EXPECT_EQ(slices[1].remote_bytes, 4 * slice_size + 17);
    EXPECT_EQ(slices[2].remote_bytes, 4 * 100 + 17);
    EXPECT_EQ(directory.At("data").plaintext_size, entry_size);
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedMultipleEntriesMultiSlice) {
    // Multiple entries, each requiring multiple slices
    const std::string file_path = kV3FilePath + "_enc_multi_multi";
    const size_t slice_size = kStreamSliceAlignment;

    const size_t size_a = 3 * slice_size + 500;
    const size_t size_b = 2 * slice_size + 100;
    const size_t size_c = 5 * slice_size;

    auto data_a = GeneratePattern(size_a);
    auto data_b = GeneratePattern(size_b);
    auto data_c = GeneratePattern(size_c);

    {
        IndexEntryEncryptedLocalWriter writer(file_path,
                                              fs_,
                                              mock_cipher_,
                                              /*ez_id=*/1,
                                              /*collection_id=*/100,
                                              GetRootPath(),
                                              slice_size);
        writer.WriteEntry("entry_a", data_a.data(), data_a.size());
        writer.WriteEntry("entry_b", data_b.data(), data_b.size());
        writer.WriteEntry("entry_c", data_c.data(), data_c.size());
        writer.Finish();
    }

    auto info = fs_->GetFileInfo(file_path);
    ASSERT_TRUE(info.ok());
    EXPECT_GT(info.ValueOrDie().size(), size_a + size_b + size_c);

    VerifyEncryptedEntry(file_path, "entry_a", size_a);
    VerifyEncryptedEntry(file_path, "entry_b", size_b);
    VerifyEncryptedEntry(file_path, "entry_c", size_c);
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedLargeMetaMultiSlice) {
    // Large meta entry requiring multiple slices
    const std::string file_path = kV3FilePath + "_enc_largemeta";
    const size_t slice_size = kStreamSliceAlignment;

    auto data = GeneratePattern(256);

    {
        IndexEntryEncryptedLocalWriter writer(file_path,
                                              fs_,
                                              mock_cipher_,
                                              /*ez_id=*/1,
                                              /*collection_id=*/100,
                                              GetRootPath(),
                                              slice_size);
        writer.WriteEntry("data", data.data(), data.size());

        // Meta is larger than one slice.
        std::string meta_value(5000, 'M');
        writer.PutMeta("large_meta", meta_value);
        writer.Finish();
    }

    auto info = fs_->GetFileInfo(file_path);
    ASSERT_TRUE(info.ok());

    VerifyEncryptedEntry(file_path, "data", 256);

    auto input = CreateInputStream(file_path);
    auto reader = IndexEntryReader::Open(input, GetFileSize(file_path), 100);
    EXPECT_EQ(reader->IndexMeta().at("large_meta").get<std::string>(),
              std::string(5000, 'M'));
}

TEST_F(IndexEntryEncryptedV3Test, EncryptedFdEntryMultiSlice) {
    // Test fd-based entry with multiple slices
    const std::string file_path = kV3FilePath + "_enc_fd";
    const size_t slice_size = kStreamSliceAlignment;
    const size_t entry_size = 4 * slice_size + 200;
    auto data = GeneratePattern(entry_size);

    // Write source file
    std::string tmp_relative = "enc_fd_source.bin";
    std::string tmp_absolute = GetRootPath() + "/" + tmp_relative;
    {
        auto tmp_out = CreateOutputStream(tmp_relative);
        tmp_out->Write(data.data(), data.size());
        tmp_out->Close();
    }

    int fd = ::open(tmp_absolute.c_str(), O_RDONLY);
    ASSERT_NE(fd, -1);

    {
        IndexEntryEncryptedLocalWriter writer(file_path,
                                              fs_,
                                              mock_cipher_,
                                              /*ez_id=*/1,
                                              /*collection_id=*/100,
                                              GetRootPath(),
                                              slice_size);
        writer.WriteEntry("fd_entry", fd, entry_size);
        writer.Finish();
    }
    ::close(fd);

    auto info = fs_->GetFileInfo(file_path);
    ASSERT_TRUE(info.ok());
    EXPECT_GT(info.ValueOrDie().size(), entry_size);

    ::unlink(tmp_absolute.c_str());

    VerifyEncryptedEntry(file_path, "fd_entry", entry_size);
}

// ---- ReadEntryStream tests ----

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamLarge) {
    const std::string file_path = kV3FilePath + "_stream_large";
    const size_t entry_size = 4 * 1024 * 1024;  // 4MB
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("test_data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::vector<uint8_t> reassembled;
    size_t slice_count = 0;
    reader->ReadEntryStream(
        "test_data",
        [&](const uint8_t* d, size_t len) {
            reassembled.insert(reassembled.end(), d, d + len);
            slice_count++;
        },
        1 * 1024 * 1024);  // 1MB slices

    ASSERT_EQ(reassembled.size(), entry_size);
    VerifyPattern(reassembled, entry_size);
    ASSERT_EQ(slice_count, 4);  // 4MB / 1MB = 4 slices
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamSmall) {
    const std::string file_path = kV3FilePath + "_stream_small";
    const size_t entry_size = 1024;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("small_data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::vector<uint8_t> reassembled;
    size_t slice_count = 0;
    reader->ReadEntryStream("small_data", [&](const uint8_t* d, size_t len) {
        reassembled.insert(reassembled.end(), d, d + len);
        slice_count++;
    });

    ASSERT_EQ(reassembled.size(), entry_size);
    VerifyPattern(reassembled, entry_size);
    ASSERT_EQ(slice_count, 1);  // single slice (1KB < default slice size)
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamRejectsInvalidSliceSize) {
    const std::string file_path = kV3FilePath + "_stream_invalid_slice";
    const size_t entry_size = kMinStreamSliceSize;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    EXPECT_THROW(reader->ReadEntryStream(
                     "data", [](const uint8_t*, size_t) {}, 0),
                 milvus::SegcoreError);
    EXPECT_THROW(
        reader->ReadEntryStream(
            "data", [](const uint8_t*, size_t) {}, kMinStreamSliceSize - 1),
        milvus::SegcoreError);
    EXPECT_THROW(
        reader->ReadEntryStream(
            "data", [](const uint8_t*, size_t) {}, kMinStreamSliceSize + 1),
        milvus::SegcoreError);
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamUsesDefaultSliceSize) {
    IndexEntryStreamConfigGuard guard;
    const size_t slice_size = DEFAULT_INDEX_FILE_SLICE_SIZE;
    auto& budget = LoadAdmissionController::GetInstance();
    const auto max_task_transient_bytes =
        EntryStreamTransientBytes(MaxEntryStreamTaskBytes(), false);
    const auto unbounded_total = std::numeric_limits<size_t>::max();

    ASSERT_EQ(DefaultStreamSliceSize(), slice_size);
    milvus::SetLoadTransientBudgetBytes(0);
    ASSERT_EQ(budget.CapacityBytes(), 0);
    const auto pool_bound_transient_bytes =
        EntryStreamMaxTransientBytes(unbounded_total, max_task_transient_bytes);
    ASSERT_NE(pool_bound_transient_bytes, unbounded_total);
    ASSERT_LT(
        pool_bound_transient_bytes,
        static_cast<size_t>(std::numeric_limits<int64_t>::max()) - slice_size);
    const size_t oversized_budget = pool_bound_transient_bytes + slice_size;
    milvus::SetLoadTransientBudgetBytes(static_cast<int64_t>(oversized_budget));
    ASSERT_EQ(budget.CapacityBytes(), oversized_budget);
    ASSERT_EQ(
        EntryStreamMaxTransientBytes(unbounded_total, max_task_transient_bytes),
        pool_bound_transient_bytes);

    const size_t configured_budget = 3 * slice_size;
    milvus::SetLoadTransientBudgetBytes(
        static_cast<int64_t>(configured_budget));
    ASSERT_EQ(budget.CapacityBytes(), configured_budget);
    ASSERT_EQ(
        EntryStreamMaxTransientBytes(unbounded_total, max_task_transient_bytes),
        configured_budget);

    const std::string file_path = kV3FilePath + "_stream_configured_default";
    const size_t tail_size = kTailMergeGrace + 17;
    const size_t entry_size = 2 * slice_size + tail_size;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::vector<size_t> slice_sizes;
    std::vector<uint8_t> reassembled;
    reader->ReadEntryStream("data", [&](const uint8_t* d, size_t len) {
        slice_sizes.push_back(len);
        reassembled.insert(reassembled.end(), d, d + len);
    });

    ASSERT_EQ(reassembled, data);
    ASSERT_EQ(slice_sizes,
              (std::vector<size_t>{slice_size, slice_size, tail_size}));
}

TEST_F(IndexEntryWriterV3Test, EncryptedEntryStreamUsesThreeBufferPoolBound) {
    IndexEntryStreamConfigGuard guard;
    milvus::SetLoadTransientBudgetBytes(0);

    const auto max_tasks = static_cast<size_t>(
        std::max(milvus::ComputeThreadPoolMaxThreads(
                     milvus::HIGH_PRIORITY_THREAD_CORE_COEFFICIENT.load()),
                 milvus::ComputeThreadPoolMaxThreads(
                     milvus::LOW_PRIORITY_THREAD_CORE_COEFFICIENT.load())));
    const auto per_task_bound =
        EntryStreamTransientBytes(MaxEntryStreamTaskBytes(), true);
    const auto encrypted_pool_bound =
        milvus::SaturatingMultiply(max_tasks, per_task_bound);

    EXPECT_EQ(EntryStreamMaxTransientBytes(std::numeric_limits<size_t>::max(),
                                           per_task_bound),
              encrypted_pool_bound);
}

TEST_F(IndexEntryWriterV3Test, EncryptedEntryStreamAccountsForPlaintextCopies) {
    constexpr size_t stream_bytes = 8 * 1024 * 1024;

    EXPECT_EQ(EntryStreamTransientBytes(stream_bytes, false), stream_bytes);
    EXPECT_EQ(EntryStreamTransientBytes(stream_bytes, true), 3 * stream_bytes);
    EXPECT_EQ(
        EntryStreamTransientBytes(std::numeric_limits<size_t>::max(), true),
        std::numeric_limits<size_t>::max());
}

TEST_F(IndexEntryWriterV3Test,
       PlainEntryFileStreamAccountsForAlignedWriteCopy) {
    constexpr size_t stream_bytes = 8 * 1024 * 1024;

    EXPECT_EQ(
        milvus::SaturatingMultiply(stream_bytes, kFileStreamBufferMultiplier),
        2 * stream_bytes);
    EXPECT_EQ(milvus::SaturatingMultiply(MaxEntryStreamTaskBytes(),
                                         kFileStreamBufferMultiplier),
              2 * (DefaultStreamSliceSize() + kTailMergeGrace));
    EXPECT_EQ(milvus::SaturatingMultiply(std::numeric_limits<size_t>::max(),
                                         kFileStreamBufferMultiplier),
              std::numeric_limits<size_t>::max());
}

TEST_F(IndexEntryWriterV3Test,
       EncryptedEntryStreamIncludesOversizedSingleTask) {
    IndexEntryStreamConfigGuard guard;
    const auto slice_size = DefaultStreamSliceSize();
    milvus::SetLoadTransientBudgetBytes(static_cast<int64_t>(slice_size));

    const auto per_task_bound =
        EntryStreamTransientBytes(MaxEntryStreamTaskBytes(), true);
    EXPECT_EQ(EntryStreamMaxTransientBytes(std::numeric_limits<size_t>::max(),
                                           per_task_bound),
              per_task_bound);
}

TEST_F(IndexEntryWriterV3Test, PlainEntryStreamIncludesOversizedSingleTask) {
    IndexEntryStreamConfigGuard guard;
    milvus::SetLoadTransientBudgetBytes(1 * 1024 * 1024);

    const auto per_task_bound =
        EntryStreamTransientBytes(MaxEntryStreamTaskBytes(), false);
    EXPECT_EQ(EntryStreamMaxTransientBytes(std::numeric_limits<size_t>::max(),
                                           per_task_bound),
              per_task_bound);
}

TEST_F(IndexEntryWriterV3Test, PlainEntryStreamPoolBoundCountsTailPerTask) {
    IndexEntryStreamConfigGuard guard;
    milvus::SetLoadTransientBudgetBytes(0);
    const auto configured_tasks = static_cast<size_t>(
        std::max(milvus::ComputeThreadPoolMaxThreads(
                     milvus::HIGH_PRIORITY_THREAD_CORE_COEFFICIENT.load()),
                 milvus::ComputeThreadPoolMaxThreads(
                     milvus::LOW_PRIORITY_THREAD_CORE_COEFFICIENT.load())));
    const auto per_task_bound =
        EntryStreamTransientBytes(MaxEntryStreamTaskBytes(), false);

    EXPECT_EQ(EntryStreamMaxTransientBytes(std::numeric_limits<size_t>::max(),
                                           per_task_bound),
              milvus::SaturatingMultiply(configured_tasks, per_task_bound));
}

TEST_F(IndexEntryWriterV3Test, EntryStreamPoolBoundUsesLiveWorkerFloor) {
    IndexEntryStreamConfigGuard guard;
    milvus::SetLoadTransientBudgetBytes(0);
    const auto configured_tasks = static_cast<size_t>(
        std::max(milvus::ComputeThreadPoolMaxThreads(
                     milvus::HIGH_PRIORITY_THREAD_CORE_COEFFICIENT.load()),
                 milvus::ComputeThreadPoolMaxThreads(
                     milvus::LOW_PRIORITY_THREAD_CORE_COEFFICIENT.load())));
    const auto live_workers = configured_tasks + 1;
    const auto per_task_bound =
        EntryStreamTransientBytes(MaxEntryStreamTaskBytes(), false);

    EXPECT_EQ(
        EntryStreamMaxTransientBytes(
            std::numeric_limits<size_t>::max(), per_task_bound, live_workers),
        milvus::SaturatingMultiply(live_workers, per_task_bound));
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamMergesSmallTail) {
    const size_t slice_size = DEFAULT_INDEX_FILE_SLICE_SIZE;
    const size_t tail_size = kTailMergeGrace / 2;
    ASSERT_GT(tail_size, 0);
    const std::string file_path = kV3FilePath + "_stream_merge_small_tail";
    const size_t entry_size = slice_size + tail_size;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::vector<size_t> slice_sizes;
    std::vector<uint8_t> reassembled;
    reader->ReadEntryStream("data", [&](const uint8_t* d, size_t len) {
        slice_sizes.push_back(len);
        reassembled.insert(reassembled.end(), d, d + len);
    });

    ASSERT_EQ(reassembled, data);
    ASSERT_EQ(slice_sizes, (std::vector<size_t>{entry_size}));
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamEmptyEntryVerifiesCrc) {
    const std::string file_path = kV3FilePath + "_stream_empty";
    std::vector<uint8_t> data;

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("empty", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    size_t slice_count = 0;
    reader->ReadEntryStream("empty",
                            [&](const uint8_t*, size_t) { slice_count++; });
    ASSERT_EQ(slice_count, 0);
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamMatchesReadEntry) {
    const std::string file_path = kV3FilePath + "_stream_match";
    const size_t entry_size = 5 * 1024 * 1024;  // 5MB, non-aligned
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    // Read via ReadEntry
    auto entry = reader->ReadEntry("data");

    // Read via ReadEntryStream
    std::vector<uint8_t> streamed;
    reader->ReadEntryStream(
        "data",
        [&](const uint8_t* d, size_t len) {
            streamed.insert(streamed.end(), d, d + len);
        },
        512 * 1024);  // 512KB slices

    ASSERT_EQ(entry.data.size(), streamed.size());
    EXPECT_EQ(entry.data, streamed);
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamToFileWritesEntry) {
    const auto previous_mode = FileWriterConfig::Get().mode;
    auto restore = folly::makeGuard([&] {
        FileWriterConfig::Configure(previous_mode,
                                    FileWriterConfig::Get().buffer_size);
    });
    FileWriterConfig::Configure(WriteMode::DIRECT,
                                FileWriterConfig::Get().buffer_size);
    const std::string file_path = kV3FilePath + "_stream_to_file";
    const size_t entry_size = 3 * 1024 * 1024 + 19;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    std::string local_file = GetRootPath() + "/stream_entry_output.bin";
    reader->ReadEntryStreamToFile(
        "data", local_file, milvus::storage::io::Priority::LOW);

    std::ifstream ifs(local_file, std::ios::binary | std::ios::ate);
    ASSERT_TRUE(ifs.is_open());
    size_t read_size = ifs.tellg();
    ASSERT_EQ(read_size, entry_size);

    ifs.seekg(0);
    std::vector<uint8_t> read_data(read_size);
    ifs.read(reinterpret_cast<char*>(read_data.data()), read_size);
    VerifyPattern(read_data, entry_size);

    ::unlink(local_file.c_str());
}

TEST_F(IndexEntryWriterV3Test, ReadEntriesStreamToFilesRunsFilesConcurrently) {
    const std::string file_path = kV3FilePath + "_stream_files_parallel";
    const size_t entry_size = 1024 * 1024;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("entry_a", data.data(), data.size());
        writer.WriteEntry("entry_b", data.data(), data.size());
        writer.WriteEntry("entry_c", data.data(), data.size());
        writer.Finish();
    }

    auto input = std::make_shared<TrackingDelayedInputStream>(
        CreateInputStream(file_path),
        entry_size,
        std::chrono::milliseconds(50));
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);
    if (milvus::ThreadPools::GetExecutor(milvus::ThreadPoolPriority::HIGH)
            .numThreads() <= 1) {
        GTEST_SKIP() << "HIGH load thread pool has only one worker";
    }

    std::string file_a = GetRootPath() + "/stream_parallel_a.bin";
    std::string file_b = GetRootPath() + "/stream_parallel_b.bin";
    std::string file_c = GetRootPath() + "/stream_parallel_c.bin";
    std::vector<std::pair<std::string, std::string>> pairs = {
        {"entry_a", file_a}, {"entry_b", file_b}, {"entry_c", file_c}};

    input->EnableTracking();
    reader->ReadEntriesStreamToFiles(pairs,
                                     milvus::storage::io::Priority::HIGH);

    EXPECT_GT(input->MaxActiveReads(), 1);

    auto verify_file = [](const std::string& path, size_t expected_size) {
        std::ifstream ifs(path, std::ios::binary | std::ios::ate);
        ASSERT_TRUE(ifs.is_open()) << "Failed to open: " << path;
        size_t read_size = ifs.tellg();
        ASSERT_EQ(read_size, expected_size);
        ifs.seekg(0);
        std::vector<uint8_t> read_data(read_size);
        ifs.read(reinterpret_cast<char*>(read_data.data()), read_size);
        VerifyPattern(read_data, expected_size);
    };
    verify_file(file_a, entry_size);
    verify_file(file_b, entry_size);
    verify_file(file_c, entry_size);

    ::unlink(file_a.c_str());
    ::unlink(file_b.c_str());
    ::unlink(file_c.c_str());
}

TEST_F(IndexEntryWriterV3Test,
       ReadEntriesStreamBudgetWaitDoesNotOccupyLoadPoolWorker) {
    const std::string file_path = kV3FilePath + "_stream_budget_admission";
    const size_t entry_size = kMinStreamSliceSize;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto& budget = LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    budget.SetCapacityBytes(2 * entry_size);
    budget.Acquire({entry_size, 1}, LoadSchedulingPriority::High);
    bool budget_held = true;
    auto budget_cleanup = folly::makeGuard([&]() {
        if (budget_held) {
            budget.Release({entry_size, 1});
        }
        budget.SetCapacityBytes(old_capacity);
    });

    auto pool_priority = milvus::ThreadPoolPriority::LOW;
    auto& pool = milvus::ThreadPools::GetExecutor(pool_priority);
    auto old_max_threads = pool.numThreads();
    auto cpu_num = std::max(1, milvus::CPU_NUM);
    milvus::ThreadPools::ResizeThreadPool(pool_priority,
                                          1.0F / static_cast<float>(cpu_num));
    auto pool_cleanup =
        folly::makeGuard([pool_priority, old_max_threads, cpu_num]() {
            milvus::ThreadPools::ResizeThreadPool(
                pool_priority,
                static_cast<float>(old_max_threads) /
                    static_cast<float>(cpu_num));
        });
    ASSERT_EQ(pool.numThreads(), 1);
    if (pool.numActiveThreads() > 1) {
        GTEST_SKIP() << "LOW load thread pool already has more than one worker";
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size, 0, milvus::LOW);
    std::string local_file = GetRootPath() + "/stream_budget_admission.bin";
    auto load_future = std::async(std::launch::async, [&]() {
        reader->ReadEntriesStreamToFiles({{"data", local_file}},
                                         milvus::storage::io::Priority::LOW);
    });

    EXPECT_EQ(load_future.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    auto marker_future = folly::via(&pool, []() {})
                             .semi()
                             .via(&folly::InlineExecutor::instance());
    auto marker_status =
        marker_future.wait(std::chrono::milliseconds(200)).isReady();

    budget.Release({entry_size, 1});
    budget_held = false;

    ASSERT_EQ(load_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    load_future.get();
    ASSERT_TRUE(marker_future.wait(std::chrono::seconds(2)).isReady());
    std::move(marker_future).get();
    EXPECT_TRUE(marker_status);

    ::unlink(local_file.c_str());
}

class IndexEntryStreamAdmissionTest
    : public IndexEntryEncryptedV3Test,
      public testing::WithParamInterface<std::tuple<bool, bool>> {
 protected:
    void
    SetUp() override {
        IndexEntryEncryptedV3Test::SetUp();
        const auto [encrypted, limit_slots] = GetParam();
        data_ = GeneratePattern(2 * kMinStreamSliceSize + 17);
        for (size_t i = 0; i < 3; ++i) {
            const auto name = "entry_" + std::to_string(i);
            pairs_.emplace_back(name, GetRootPath() + "/" + name + ".bin");
        }
        if (encrypted) {
            IndexEntryEncryptedLocalWriter writer(file_path_,
                                                  fs_,
                                                  mock_cipher_,
                                                  1,
                                                  100,
                                                  GetRootPath(),
                                                  kMinStreamSliceSize);
            for (const auto& [name, path] : pairs_) {
                writer.WriteEntry(name, data_.data(), data_.size());
            }
            writer.Finish();
        } else {
            IndexEntryDirectStreamWriter writer(CreateOutputStream(file_path_));
            for (const auto& [name, path] : pairs_) {
                writer.WriteEntry(name, data_.data(), data_.size());
            }
            writer.Finish();
        }
        auto& admission = LoadAdmissionController::GetInstance();
        // Either dimension alone must allow completed slices to release their
        // reservations while the caller is still submitting the remaining work.
        admission.SetCapacityBytes(limit_slots ? 0 : 1);
        admission.SetCapacitySlots(limit_slots ? 1 : 0);
    }

    // Cancellation bounds a regression's runtime; it must not be needed to
    // finish an ordinary download or to propagate a slice read failure.
    void
    ExpectCompletion(std::future<void>& future) {
        const auto status = future.wait_for(std::chrono::seconds(2));
        if (status != std::future_status::ready) {
            cancellation_.requestCancellation();
        }
        EXPECT_EQ(status, std::future_status::ready);
    }

    void
    ExpectReservationReleased() {
        auto& admission = LoadAdmissionController::GetInstance();
        const bool acquired =
            admission.TryAcquire({1, 1}, LoadSchedulingPriority::High);
        EXPECT_TRUE(acquired);
        if (acquired) {
            admission.Release({1, 1});
        }
    }

    IndexEntryStreamConfigGuard config_guard_;
    const std::string file_path_ = kV3FilePath + "_stream_admission";
    std::vector<uint8_t> data_;
    std::vector<std::pair<std::string, std::string>> pairs_;
    folly::CancellationSource cancellation_;
};

TEST_P(IndexEntryStreamAdmissionTest, CompletedSlicesReleaseBeforeFutureGet) {
    auto reader = IndexEntryReader::Open(CreateInputStream(file_path_),
                                         GetFileSize(file_path_),
                                         100,
                                         milvus::HIGH,
                                         cancellation_.getToken());
    auto future = std::async(std::launch::async, [&]() {
        reader->ReadEntriesStreamToFiles(pairs_, io::Priority::HIGH);
    });
    ExpectCompletion(future);
    EXPECT_NO_THROW(future.get());
    ExpectReservationReleased();
    for (const auto& [name, path] : pairs_) {
        std::ifstream input(path, std::ios::binary);
        ASSERT_TRUE(input.is_open());
        std::vector<uint8_t> actual(data_.size());
        input.read(reinterpret_cast<char*>(actual.data()), actual.size());
        EXPECT_EQ(input.gcount(), data_.size());
        EXPECT_EQ(actual, data_);
    }
}

TEST_P(IndexEntryStreamAdmissionTest, FailedSlicesReleaseBeforeFutureGet) {
    auto input = std::make_shared<DelayedFailingInputStream>(
        CreateInputStream(file_path_),
        std::vector<DelayedFailingInputStream::Rule>{
            {MILVUS_V3_MAGIC_SIZE, std::chrono::milliseconds(0), true}});
    auto reader = IndexEntryReader::Open(input,
                                         GetFileSize(file_path_),
                                         100,
                                         milvus::HIGH,
                                         cancellation_.getToken());
    auto future = std::async(std::launch::async, [&]() {
        reader->ReadEntriesStreamToFiles(pairs_, io::Priority::HIGH);
    });
    ExpectCompletion(future);
    try {
        future.get();
        FAIL() << "expected a slice read failure";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_NE(e.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    ExpectReservationReleased();
}

TEST_P(IndexEntryStreamAdmissionTest, CancellationReleasesRunningSlice) {
    std::promise<void> read_started;
    std::promise<void> resume_read;
    auto resume = resume_read.get_future().share();
    auto input = std::make_shared<DelayedFailingInputStream>(
        CreateInputStream(file_path_),
        std::vector<DelayedFailingInputStream::Rule>{
            {MILVUS_V3_MAGIC_SIZE, std::chrono::milliseconds(0), false, [&]() {
                 read_started.set_value();
                 resume.wait();
             }}});
    auto reader = IndexEntryReader::Open(input,
                                         GetFileSize(file_path_),
                                         100,
                                         milvus::HIGH,
                                         cancellation_.getToken());
    auto future = std::async(std::launch::async, [&]() {
        reader->ReadEntriesStreamToFiles(pairs_, io::Priority::HIGH);
    });
    bool resumed = false;
    auto resume_once = [&]() {
        if (!std::exchange(resumed, true)) {
            resume_read.set_value();
        }
    };
    auto cleanup = folly::makeGuard([&]() {
        cancellation_.requestCancellation();
        resume_once();
        if (future.valid()) {
            future.wait();
        }
    });
    ASSERT_EQ(read_started.get_future().wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    cancellation_.requestCancellation();
    resume_once();
    ExpectCompletion(future);
    try {
        future.get();
        FAIL() << "expected cancellation during the slice read";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    ExpectReservationReleased();
}

INSTANTIATE_TEST_SUITE_P(
    PlainAndEncrypted,
    IndexEntryStreamAdmissionTest,
    testing::Combine(testing::Bool(), testing::Bool()),
    [](const testing::TestParamInfo<std::tuple<bool, bool>>& info) {
        return std::string(std::get<0>(info.param) ? "Encrypted" : "Plain") +
               (std::get<1>(info.param) ? "Slots" : "Bytes");
    });

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamConsumerExceptionDoesNotLeak) {
    auto& admission = LoadAdmissionController::GetInstance();
    const auto old_slots = admission.CapacitySlots();
    admission.SetCapacitySlots(1);
    auto admission_cleanup =
        folly::makeGuard([&]() { admission.SetCapacitySlots(old_slots); });
    const std::string file_path = kV3FilePath + "_stream_consumer_throw";
    const size_t slice_size = 64 * 1024;
    const size_t entry_size = 4 * slice_size;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    size_t slice_count = 0;
    EXPECT_THROW(reader->ReadEntryStream(
                     "data",
                     [&](const uint8_t*, size_t) {
                         slice_count++;
                         throw std::runtime_error("stop stream");
                     },
                     slice_size),
                 std::runtime_error);
    EXPECT_EQ(slice_count, 1);

    std::vector<uint8_t> streamed;
    reader->ReadEntryStream(
        "data",
        [&](const uint8_t* d, size_t len) {
            streamed.insert(streamed.end(), d, d + len);
        },
        slice_size);
    EXPECT_EQ(streamed, data);
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamDrainsActiveTasksAfterError) {
    auto& admission = LoadAdmissionController::GetInstance();
    const auto old_slots = admission.CapacitySlots();
    admission.SetCapacitySlots(2);
    auto admission_cleanup =
        folly::makeGuard([&]() { admission.SetCapacitySlots(old_slots); });
    const std::string file_path = kV3FilePath + "_stream_active_task_error";
    const size_t slice_size = 64 * 1024;
    const size_t entry_size = 3 * slice_size;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto base_input = CreateInputStream(file_path);
    auto input = std::make_shared<DelayedFailingInputStream>(
        base_input,
        std::vector<DelayedFailingInputStream::Rule>{
            {MILVUS_V3_MAGIC_SIZE, std::chrono::milliseconds(80), false},
            {MILVUS_V3_MAGIC_SIZE + slice_size,
             std::chrono::milliseconds(40),
             true},
        });
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    size_t slice_count = 0;
    EXPECT_THROW(
        reader->ReadEntryStream(
            "data", [&](const uint8_t*, size_t) { slice_count++; }, slice_size),
        milvus::SegcoreError);
    EXPECT_EQ(slice_count, 1);

    auto clean_input = CreateInputStream(file_path);
    auto clean_reader = IndexEntryReader::Open(clean_input, file_size);
    std::vector<uint8_t> streamed;
    clean_reader->ReadEntryStream(
        "data",
        [&](const uint8_t* d, size_t len) {
            streamed.insert(streamed.end(), d, d + len);
        },
        slice_size);
    EXPECT_EQ(streamed, data);
}

TEST_F(IndexEntryWriterV3Test, ReadEntryStreamCancellationWhileWaitingBudget) {
    const std::string file_path = kV3FilePath + "_stream_cancel_budget_wait";
    const size_t slice_size = kMinStreamSliceSize;
    auto data = GeneratePattern(slice_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }

    auto& budget = LoadAdmissionController::GetInstance();
    auto old_capacity = budget.CapacityBytes();
    const auto old_slots = budget.CapacitySlots();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(1);
    budget.Acquire({slice_size, 1}, LoadSchedulingPriority::High);
    auto cleanup =
        folly::makeGuard([&budget, old_capacity, old_slots, slice_size]() {
            budget.Release({slice_size, 1});
            budget.SetCapacityBytes(old_capacity);
            budget.SetCapacitySlots(old_slots);
        });

    folly::CancellationSource source;
    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(
        input, file_size, 0, milvus::HIGH, source.getToken());

    std::atomic<size_t> slice_count{0};
    auto future = std::async(std::launch::async, [&]() {
        reader->ReadEntryStream(
            "data",
            [&slice_count](const uint8_t*, size_t) {
                slice_count.fetch_add(1);
            },
            slice_size);
    });

    EXPECT_EQ(future.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    EXPECT_EQ(slice_count.load(), 0);

    source.requestCancellation();

    ASSERT_EQ(future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    try {
        future.get();
        FAIL() << "expected cancellation";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_EQ(slice_count.load(), 0);
}

TEST_F(IndexEntryWriterV3Test, GetEntrySize) {
    const std::string file_path = kV3FilePath + "_entry_size";
    const size_t entry_size = 3 * 1024 * 1024;
    auto data = GeneratePattern(entry_size);

    {
        auto output = CreateOutputStream(file_path);
        IndexEntryDirectStreamWriter writer(output);
        writer.WriteEntry("sized_entry", data.data(), data.size());
        writer.Finish();
    }

    auto input = CreateInputStream(file_path);
    int64_t file_size = GetFileSize(file_path);
    auto reader = IndexEntryReader::Open(input, file_size);

    ASSERT_EQ(reader->GetEntrySize("sized_entry"), entry_size);
}

// A one-byte budget admits one oversized slice exclusively. The submission
// loop cannot reach future.get() until the worker releases that reservation.
TEST_F(IndexEntryEncryptedV3Test, PositionedConsumerReleasesBeforeFutureGet) {
    const auto previous_mode = FileWriterConfig::Get().mode;
    auto restore_mode = folly::makeGuard([&] {
        FileWriterConfig::Configure(previous_mode,
                                    FileWriterConfig::Get().buffer_size);
    });
    FileWriterConfig::Configure(WriteMode::DIRECT,
                                FileWriterConfig::Get().buffer_size);
    auto& budget = LoadAdmissionController::GetInstance();
    const auto previous = budget.CapacityBytes();
    auto restore = folly::makeGuard([&] { budget.SetCapacityBytes(previous); });
    for (bool encrypted : {false, true}) {
        SCOPED_TRACE(encrypted);
        const auto path = kV3FilePath + "_positioned_consumer";
        const auto size = 2 * DefaultEntryStreamSliceSize() + 17;
        const auto data = GeneratePattern(size);
        if (encrypted) {
            IndexEntryEncryptedLocalWriter writer(path,
                                                  fs_,
                                                  mock_cipher_,
                                                  1,
                                                  100,
                                                  GetRootPath(),
                                                  kMinStreamSliceSize);
            writer.WriteEntry("data", data.data(), data.size());
            writer.Finish();
        } else {
            IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
            writer.WriteEntry("data", data.data(), data.size());
            writer.Finish();
        }
        auto reader = IndexEntryReader::Open(
            CreateInputStream(path), GetFileSize(path), 100);
        const auto local = GetRootPath() + "/positioned_consumer.bin";
        auto writer = PositionedFileWriter::Open(
            local, size, {io::Priority::LOW, AsyncFileIO::GetBackend()});
        std::atomic<size_t> writes{0};
        std::atomic<bool> caller_wrote{false};
        budget.SetCapacityBytes(1);
        ASSERT_EQ(budget.CapacityBytes(), 1);
        auto task = std::async(std::launch::async, [&] {
            const auto caller = std::this_thread::get_id();
            folly::coro::blockingWait(reader->ReadEntryStreamAtAsync(
                "data",
                [&](size_t offset, const uint8_t* bytes, size_t len)
                    -> folly::coro::Task<void> {
                    if (std::this_thread::get_id() == caller)
                        caller_wrote = true;
                    co_await writer->WriteAtAsync(offset, bytes, len);
                    ++writes;
                }));
        });
        const auto status = task.wait_for(std::chrono::seconds(10));
        // Release a stuck submitter before reporting the regression.
        if (status != std::future_status::ready)
            budget.SetCapacityBytes(0);
        EXPECT_NO_THROW(task.get());
        EXPECT_EQ(status, std::future_status::ready);
        EXPECT_FALSE(caller_wrote.load());
        EXPECT_GT(writes.load(), 1);
        writer->Finish();
        std::ifstream file(local, std::ios::binary);
        std::vector<uint8_t> actual(size);
        file.read(reinterpret_cast<char*>(actual.data()), actual.size());
        EXPECT_EQ(actual, data);
        budget.SetCapacityBytes(0);
    }
}

TEST_F(IndexEntryWriterV3Test,
       PositionedConsumerFailureDrainsAndPreservesCode) {
    const auto path = kV3FilePath + "_positioned_failure";
    const auto data = GeneratePattern(2 * DefaultEntryStreamSliceSize() + 17);
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    std::atomic<int> active{0};
    try {
        reader->ReadEntryStreamAt(
            "data", [&](size_t offset, const uint8_t*, size_t) {
                ++active;
                auto leave = folly::makeGuard([&] { --active; });
                if (offset == 0) {
                    ThrowInfo(milvus::ErrorCode::FileWriteFailed,
                              "injected positioned write failure");
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            });
        FAIL() << "write failure must propagate";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FileWriteFailed);
    }
    EXPECT_EQ(active.load(), 0);
    // The reader remains usable, and no task can mutate a retired target.
    std::vector<uint8_t> actual(data.size());
    reader->ReadEntryStreamAt(
        "data", [&](size_t offset, const uint8_t* bytes, size_t len) {
            std::memcpy(actual.data() + offset, bytes, len);
        });
    EXPECT_EQ(actual, data);
}

TEST_F(IndexEntryWriterV3Test, PositionedConsumerCancellationDrainsWriter) {
    const auto path = kV3FilePath + "_positioned_cancel";
    const auto data = GeneratePattern(2 * DefaultEntryStreamSliceSize() + 17);
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    folly::CancellationSource cancel;
    auto reader = IndexEntryReader::Open(CreateInputStream(path),
                                         GetFileSize(path),
                                         0,
                                         milvus::HIGH,
                                         cancel.getToken());
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto released = release.get_future().share();
    std::atomic<int> active{0};
    auto task = std::async(std::launch::async, [&] {
        reader->ReadEntryStreamAt(
            "data", [&](size_t offset, const uint8_t*, size_t) {
                ++active;
                auto leave = folly::makeGuard([&] { --active; });
                if (offset == 0) {
                    entered.set_value();
                    released.wait();
                }
            });
    });
    const auto status = entered_future.wait_for(std::chrono::seconds(5));
    cancel.requestCancellation();
    release.set_value();
    try {
        task.get();
        FAIL() << "cancelled load must not be published";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_EQ(active.load(), 0);
}

TEST_F(IndexEntryWriterV3Test, PositionedConsumerShortReadDrains) {
    const auto path = kV3FilePath + "_positioned_short";
    const auto data = GeneratePattern(2 * DefaultEntryStreamSliceSize() + 17);
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    auto input = std::make_shared<DelayedFailingInputStream>(
        CreateInputStream(path),
        std::vector<DelayedFailingInputStream::Rule>{
            {MILVUS_V3_MAGIC_SIZE, std::chrono::milliseconds(0), true}});
    auto reader = IndexEntryReader::Open(input, GetFileSize(path));
    std::atomic<int> active{0};
    EXPECT_THROW(
        reader->ReadEntryStreamAt(
            "data",
            [&](size_t, const uint8_t*, size_t) {
                ++active;
                auto leave = folly::makeGuard([&] { --active; });
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }),
        milvus::SegcoreError);
    EXPECT_EQ(active.load(), 0);
    const auto local = GetRootPath() + "/positioned_failed_file.bin";
    EXPECT_THROW(reader->ReadEntryStreamToFile("data", local),
                 milvus::SegcoreError);
    EXPECT_FALSE(std::filesystem::exists(local));
}

TEST_F(IndexEntryWriterV3Test,
       PositionedConsumerPreservesUnalignedConcatenation) {
    const auto previous_mode = FileWriterConfig::Get().mode;
    auto restore = folly::makeGuard([&] {
        FileWriterConfig::Configure(previous_mode,
                                    FileWriterConfig::Get().buffer_size);
    });
    FileWriterConfig::Configure(WriteMode::DIRECT,
                                FileWriterConfig::Get().buffer_size);
    const auto path = kV3FilePath + "_positioned_concat";
    const auto first = GeneratePattern(kMinStreamSliceSize + 1);
    const auto second = GeneratePattern(997);
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("first", first.data(), first.size());
        writer.WriteEntry("second", second.data(), second.size());
        writer.Finish();
    }
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    const auto local = GetRootPath() + "/positioned_concat.bin";
    auto writer = PositionedFileWriter::Open(
        local,
        first.size() + second.size(),
        {io::Priority::LOW, AsyncFileIO::GetBackend(), WriteMode::BUFFERED});
    folly::coro::blockingWait(reader->ReadEntryStreamAtAsync(
        "first", [&](size_t offset, const uint8_t* data, size_t len) {
            return writer->WriteAtAsync(offset, data, len);
        }));
    folly::coro::blockingWait(reader->ReadEntryStreamAtAsync(
        "second", [&](size_t offset, const uint8_t* data, size_t len) {
            return writer->WriteAtAsync(first.size() + offset, data, len);
        }));
    writer->Finish();
    EXPECT_EQ(std::filesystem::file_size(local), first.size() + second.size());
    std::vector<uint8_t> expected(first);
    expected.insert(expected.end(), second.begin(), second.end());
    std::vector<uint8_t> actual(expected.size());
    std::ifstream file(local, std::ios::binary);
    file.read(reinterpret_cast<char*>(actual.data()), actual.size());
    EXPECT_EQ(actual, expected);
}

TEST_F(IndexEntryWriterV3Test, PositionedFileRejectsCorruptPayloadAndCleansUp) {
    const auto path = kV3FilePath + "_positioned_corrupt";
    const auto data = GeneratePattern(kMinStreamSliceSize + 17);
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    {
        std::fstream file(GetRootPath() + "/" + path,
                          std::ios::in | std::ios::out | std::ios::binary);
        ASSERT_TRUE(file.is_open());
        file.seekp(MILVUS_V3_MAGIC_SIZE);
        const auto corrupt = static_cast<char>(data.front() ^ 0xff);
        file.write(&corrupt, 1);
        ASSERT_TRUE(file.good());
    }
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    const auto local = GetRootPath() + "/positioned_corrupt_output.bin";
    EXPECT_THROW(reader->ReadEntryStreamToFile("data", local),
                 milvus::SegcoreError);
    EXPECT_FALSE(std::filesystem::exists(local));
}

// One oversized slice owns admission exclusively, making failure-to-submitter
// propagation deterministic: no later payload read may begin after it fails.
TEST_F(IndexEntryEncryptedV3Test, PositionedFailureStopsFurtherReads) {
    auto& budget = LoadAdmissionController::GetInstance();
    const auto previous = budget.CapacityBytes();
    auto restore = folly::makeGuard([&] { budget.SetCapacityBytes(previous); });
    for (bool encrypted : {false, true}) {
        for (int mode :
             {0, 1, 2}) {  // read failure, write failure, bulk read failure
            SCOPED_TRACE(encrypted);
            SCOPED_TRACE(mode);
            budget.SetCapacityBytes(0);
            const auto path = kV3FilePath + "_positioned_stop";
            const auto data =
                GeneratePattern(3 * DefaultEntryStreamSliceSize() + 17);
            if (encrypted) {
                IndexEntryEncryptedLocalWriter writer(
                    path,
                    fs_,
                    mock_cipher_,
                    1,
                    100,
                    GetRootPath(),
                    DefaultEntryStreamSliceSize());
                writer.WriteEntry("data", data.data(), data.size());
                writer.WriteEntry("later", data.data(), 17);
                writer.Finish();
            } else {
                IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
                writer.WriteEntry("data", data.data(), data.size());
                writer.WriteEntry("later", data.data(), 17);
                writer.Finish();
            }
            auto failing = std::make_shared<DelayedFailingInputStream>(
                CreateInputStream(path),
                std::vector<DelayedFailingInputStream::Rule>{
                    {MILVUS_V3_MAGIC_SIZE,
                     std::chrono::milliseconds(0),
                     false,
                     [mode] {
                         if (mode != 1) {
                             ThrowInfo(milvus::ErrorCode::FileReadFailed,
                                       "injected first payload read failure");
                         }
                     }}});
            auto input = std::make_shared<RecordingInputStream>(failing);
            auto reader = IndexEntryReader::Open(input, GetFileSize(path), 100);
            const auto metadata_reads = input->ReadRanges().size();
            budget.SetCapacityBytes(1);
            std::atomic<size_t> writes{0};
            try {
                if (mode == 2) {
                    reader->ReadEntriesStreamToFiles(
                        {{"data", GetRootPath() + "/positioned_stop.bin"},
                         {"later",
                          GetRootPath() + "/positioned_stop_later.bin"}});
                } else {
                    reader->ReadEntryStreamAt(
                        "data", [&](size_t, const uint8_t*, size_t) {
                            ++writes;
                            ThrowInfo(milvus::ErrorCode::FileWriteFailed,
                                      "injected first payload write failure");
                        });
                }
                FAIL() << "worker failure must propagate";
            } catch (const milvus::SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(),
                          mode == 1 ? milvus::ErrorCode::FileWriteFailed
                                    : milvus::ErrorCode::FileReadFailed);
            }
            EXPECT_EQ(input->ReadRanges().size() - metadata_reads, 1);
            EXPECT_EQ(writes.load(), mode == 1 ? 1 : 0);
        }
    }
}

TEST_F(IndexEntryWriterV3Test, StreamKeepsSliceAndLeaseUntilWriteDrains) {
    IndexEntryStreamConfigGuard restore;
    const auto data = GeneratePattern(kMinStreamSliceSize);
    const auto path = kV3FilePath + "_suspended_write";
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    auto& budget = LoadAdmissionController::GetInstance();
    budget.SetCapacitySlots(1);
    const std::string name = "data";
    for (bool positioned : {false, true}) {
        SCOPED_TRACE(positioned);
        folly::CancellationSource cancel;
        folly::coro::Baton release;
        std::promise<void> entered;
        auto consume = [&](const uint8_t* bytes,
                           size_t size) -> folly::coro::Task<void> {
            entered.set_value();
            co_await release;
            EXPECT_EQ(size, data.size());
            EXPECT_EQ(std::memcmp(bytes, data.data(), size), 0);
            ThrowInfo(milvus::ErrorCode::FileWriteFailed, "late write error");
        };
        auto task =
            positioned
                ? reader->ReadEntryStreamAtAsync(
                      name,
                      [&](size_t offset, const uint8_t* bytes, size_t size) {
                          EXPECT_EQ(offset, 0);
                          return consume(bytes, size);
                      })
                : reader->ReadEntryStreamAsync(name, consume);
        auto load = std::async(std::launch::async, [&] {
            folly::coro::blockingWait(folly::coro::co_withCancellation(
                cancel.getToken(), std::move(task)));
        });
        EXPECT_EQ(entered.get_future().wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        cancel.requestCancellation();
        EXPECT_EQ(load.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
        if (budget.TryAcquire({0, 1}, LoadSchedulingPriority::High)) {
            budget.Release({0, 1});
            ADD_FAILURE() << "released admission before write completed";
        }
        release.post();
        try {
            load.get();
            FAIL() << "lost async write failure";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(),
                      milvus::ErrorCode::FileWriteFailed);
        }
        ASSERT_TRUE(budget.TryAcquire({0, 1}, LoadSchedulingPriority::High));
        budget.Release({0, 1});
    }
}

TEST_F(IndexEntryWriterV3Test, AsyncStreamAdmissionLeavesCallerResponsive) {
    IndexEntryStreamConfigGuard config;
    const auto data = GeneratePattern(kMinStreamSliceSize);
    const auto path = kV3FilePath + "_async_admission";
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    auto& budget = LoadAdmissionController::GetInstance();
    budget.SetCapacityBytes(0);
    budget.SetCapacitySlots(1);
    const std::string entry_name = "data";
    folly::CPUThreadPoolExecutor caller(1);
    for (bool positioned : {false, true}) {
        SCOPED_TRACE(positioned);
        folly::CancellationSource cancel;
        budget.Acquire({0, 1}, LoadSchedulingPriority::High);
        bool held = true;
        std::atomic<size_t> callbacks{0};
        auto task =
            positioned
                ? reader->ReadEntryStreamAtAsync(
                      entry_name,
                      [&](size_t,
                          const uint8_t*,
                          size_t) -> folly::coro::Task<void> {
                          ++callbacks;
                          co_return;
                      })
                : reader->ReadEntryStreamAsync(
                      entry_name,
                      [&](const uint8_t*, size_t) -> folly::coro::Task<void> {
                          ++callbacks;
                          co_return;
                      });
        auto load = std::async(std::launch::async, [&] {
            folly::coro::blockingWait(folly::coro::co_withCancellation(
                cancel.getToken(),
                folly::coro::co_withExecutor(&caller, std::move(task))));
        });
        auto cleanup = folly::makeGuard([&] {
            cancel.requestCancellation();
            if (held)
                budget.Release({0, 1});
            if (load.valid())
                load.wait();
        });
        EXPECT_EQ(load.wait_for(std::chrono::milliseconds(50)),
                  std::future_status::timeout);
        auto marker =
            folly::via(&caller, [] {}).via(&folly::InlineExecutor::instance());
        EXPECT_TRUE(marker.wait(std::chrono::seconds(2)).isReady());
        cancel.requestCancellation();
        const auto status = load.wait_for(std::chrono::seconds(2));
        budget.Release({0, 1});
        held = false;
        EXPECT_EQ(status, std::future_status::ready);
        try {
            load.get();
            FAIL() << "expected cancelled admission";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
        }
        EXPECT_EQ(callbacks.load(), 0);
    }
}

TEST_F(IndexEntryWriterV3Test, AsyncStreamReadDrainsOnInheritedCancellation) {
    const auto data = GeneratePattern(kMinStreamSliceSize);
    const auto path = kV3FilePath + "_async_drain";
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    const std::string entry_name = "data";
    folly::CPUThreadPoolExecutor caller(1);
    for (bool positioned : {false, true}) {
        SCOPED_TRACE(positioned);
        std::promise<void> entered, release;
        auto released = release.get_future().share();
        auto input = std::make_shared<DelayedFailingInputStream>(
            CreateInputStream(path),
            std::vector<DelayedFailingInputStream::Rule>{
                {MILVUS_V3_MAGIC_SIZE,
                 std::chrono::milliseconds(0),
                 false,
                 [&] {
                     entered.set_value();
                     released.wait();
                 }}});
        auto reader = IndexEntryReader::Open(input, GetFileSize(path));
        folly::CancellationSource cancel;
        auto task =
            positioned
                ? reader->ReadEntryStreamAtAsync(
                      entry_name,
                      [](size_t,
                         const uint8_t*,
                         size_t) -> folly::coro::Task<void> { co_return; })
                : reader->ReadEntryStreamAsync(
                      entry_name,
                      [](const uint8_t*, size_t) -> folly::coro::Task<void> {
                          co_return;
                      });
        auto load = std::async(std::launch::async, [&] {
            folly::coro::blockingWait(folly::coro::co_withCancellation(
                cancel.getToken(),
                folly::coro::co_withExecutor(&caller, std::move(task))));
        });
        bool resumed = false;
        auto cleanup = folly::makeGuard([&] {
            cancel.requestCancellation();
            if (!resumed)
                release.set_value();
            if (load.valid())
                load.wait();
        });
        ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        auto marker =
            folly::via(&caller, [] {}).via(&folly::InlineExecutor::instance());
        EXPECT_TRUE(marker.wait(std::chrono::seconds(2)).isReady());
        cancel.requestCancellation();
        EXPECT_EQ(load.wait_for(std::chrono::milliseconds(50)),
                  std::future_status::timeout);
        release.set_value();
        resumed = true;
        try {
            load.get();
            FAIL() << "expected cancellation after drained read";
        } catch (const milvus::SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
        }
    }
}

TEST_F(IndexEntryWriterV3Test,
       ReaderCancellationWhileFinishIsQueuedRemovesTarget) {
    const std::string path = kV3FilePath + "_cancel_finish";
    const std::string name = "empty";
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        const std::vector<uint8_t> empty;
        writer.WriteEntry(name, empty.data(), empty.size());
        writer.Finish();
    }
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    folly::CancellationSource cancel;
    reader->SetLoadContext(nullptr, cancel.getToken());
    auto& pool = LocalFileIOPool::GetInstance();
    const auto workers = pool.GetWorkerCount();
    const auto backend = AsyncFileIO::GetBackend();
    auto restore = folly::makeGuard([&] {
        pool.Configure(workers);
        AsyncFileIO::SetBackend(backend);
    });
    pool.Configure(1);
    AsyncFileIO::SetBackend(AsyncFileIO::Backend::Pool);
    const std::string target = GetRootPath() + "/cancel-finish";
    folly::ManualExecutor caller;
    auto task = folly::coro::co_withExecutor(
                    &caller, reader->ReadEntryStreamToFileAsync(name, target))
                    .start();
    caller.step();
    // An empty entry has no slice writes between open and finish.
    caller.wait();
    std::promise<void> started, release;
    pool.GetExecutor()->add([&started, wait = release.get_future()] {
        started.set_value();
        wait.wait();
    });
    started.get_future().wait();
    EXPECT_TRUE(std::filesystem::exists(target));
    caller.drain();
    EXPECT_FALSE(task.isReady());
    cancel.requestCancellation();
    release.set_value();
    caller.waitFor(task);
    try {
        std::move(task).get();
        FAIL() << "expected reader cancellation";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    EXPECT_FALSE(std::filesystem::exists(target));
}

TEST_F(IndexEntryWriterV3Test, PrecancelledStreamFilePreservesExistingTarget) {
    const auto data = GeneratePattern(kMinStreamSliceSize);
    const auto path = kV3FilePath + "_precancelled_stream";
    {
        IndexEntryDirectStreamWriter writer(CreateOutputStream(path));
        writer.WriteEntry("data", data.data(), data.size());
        writer.Finish();
    }
    auto reader =
        IndexEntryReader::Open(CreateInputStream(path), GetFileSize(path));
    const std::string target = GetRootPath() + "/existing-stream-file";
    const std::string original = "keep existing file";
    {
        std::ofstream output(target, std::ios::binary);
        output << original;
    }
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    try {
        folly::coro::blockingWait(folly::coro::co_withCancellation(
            cancel.getToken(),
            reader->ReadEntryStreamToFileAsync("data", target)));
        FAIL() << "expected inherited cancellation";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), milvus::ErrorCode::FollyCancel);
    }
    std::ifstream input(target, std::ios::binary);
    ASSERT_TRUE(input.is_open());
    const std::string actual{std::istreambuf_iterator<char>(input),
                             std::istreambuf_iterator<char>()};
    EXPECT_EQ(actual, original);
    ::unlink(target.c_str());
}

TEST(IndexEntryFooterSizeTest, RejectsSizesBeyondUint32Field) {
    constexpr size_t kMax = std::numeric_limits<uint32_t>::max();
    EXPECT_EQ(ToV3FooterSize(0, "meta"), 0U);
    EXPECT_EQ(ToV3FooterSize(kMax, "meta"), kMax);
    try {
        static_cast<void>(ToV3FooterSize(kMax + 1, "directory"));
        ADD_FAILURE() << "footer size beyond uint32 was accepted";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), milvus::ErrorCode::Unsupported);
    }
}
