// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include <arrow/filesystem/localfs.h>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <thread>
#include <fcntl.h>
#include <unistd.h>

#include "storage/Crc32cUtil.h"
#include "storage/IndexEntryEncryptedLocalWriter.h"
#include "storage/artifact/LocalDirectory.h"
#include "filemanager/OutputStream.h"

namespace milvus::storage::test {
namespace {

class StreamTestCipher final : public plugin::IEncryptor {
 public:
    mutable std::atomic<size_t> completed{0};
    bool fail = false;
    std::string
    Encrypt(const std::string& data) const override {
        return Encrypt(data.data(), data.size());
    }
    std::string
    Encrypt(std::string_view data) const override {
        return Encrypt(data.data(), data.size());
    }
    std::string
    Encrypt(const void* data, size_t size) const override {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ++completed;
        if (fail)
            ThrowInfo(FileWriteFailed, "injected cipher failure");
        std::string result("TEST");
        const auto* bytes = static_cast<const char*>(data);
        for (size_t i = 0; i < size; ++i) result.push_back(bytes[i] ^ 0x5a);
        return result;
    }
    std::string
    GetKey() const override {
        return "test-key";
    }
};

class StreamTestPlugin final : public plugin::ICipherPlugin {
 public:
    std::shared_ptr<StreamTestCipher> cipher =
        std::make_shared<StreamTestCipher>();
    mutable size_t key_requests = 0;
    void
    Update(int64_t, int64_t, const std::string&) override {
    }
    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptor(int64_t, int64_t) const override {
        ++key_requests;
        return {cipher, "test-edek"};
    }
    std::shared_ptr<plugin::IDecryptor>
    GetDecryptor(int64_t, int64_t, const std::string&) const override {
        throw std::logic_error("test decodes the ciphertext independently");
    }

    std::pair<std::shared_ptr<plugin::IEncryptor>, std::string>
    GetEncryptorForKeyset(int64_t ez,
                          int64_t collection,
                          const std::string&) override {
        return GetEncryptor(ez, collection);
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptorForKeyset(int64_t ez,
                          int64_t collection,
                          const std::string&,
                          const std::string& edek) const override {
        return GetDecryptor(ez, collection, edek);
    }
};

class IndexEntryEncryptedStreamWriterTest : public testing::Test {
 protected:
    static constexpr size_t slice_size = 4096;
    std::shared_ptr<LocalDirectory> directory = LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "avocet-encrypted-XXXXXX",
        "encrypted writer test");
    std::string staging = directory->Path() + "/staging";
    std::string path = directory->Path() + "/index.v3";
    std::shared_ptr<arrow::fs::FileSystem> fs =
        std::make_shared<arrow::fs::LocalFileSystem>();
    std::shared_ptr<StreamTestPlugin> plugin =
        std::make_shared<StreamTestPlugin>();

    std::string
    Read() {
        std::ifstream input(path, std::ios::binary);
        return {std::istreambuf_iterator<char>(input),
                std::istreambuf_iterator<char>()};
    }
    void
    ExpectNoStaging() {
        EXPECT_TRUE(std::filesystem::is_empty(staging));
    }
};

TEST_F(IndexEntryEncryptedStreamWriterTest,
       ProducerChunksRespectEncryptedSliceBoundaries) {
    std::string payload(3 * slice_size + 7, '\0');
    for (size_t i = 0; i < payload.size(); ++i)
        payload[i] = static_cast<char>(i % 251);
    IndexEntryEncryptedLocalWriter writer(
        path, fs, plugin, 1, 2, staging, slice_size);
    static_cast<IndexEntryWriter&>(writer).WriteEntryStream(
        "data", [&](OutputStream& entry) {
            EXPECT_EQ(entry.Tell(), 0);
            entry.Write(payload.data(), 1);
            entry.Write(payload.data() + 1, 5000);
            entry.Write(payload.data() + 5001, payload.size() - 5001);
            EXPECT_EQ(entry.Tell(), payload.size());
        });
    writer.WriteEntryStream(
        "empty", [](OutputStream& entry) { entry.Write(nullptr, 0); });
    writer.WriteEntry("legacy", "xyz", 3);
    writer.PutMeta("engine", "avocet");
    EXPECT_FALSE(std::filesystem::exists(path));
    writer.Finish();
    EXPECT_EQ(plugin->key_requests, 1);
    const auto bytes = Read();
    ASSERT_GE(bytes.size(), 40);
    EXPECT_EQ(bytes.substr(0, 8), "MVSIDXV3");
    uint32_t dir_size;
    std::memcpy(&dir_size, bytes.data() + bytes.size() - 4, 4);
    ASSERT_LE(dir_size, bytes.size() - 32);
    const auto meta = nlohmann::json::parse(
        bytes.substr(bytes.size() - 32 - dir_size, dir_size));
    EXPECT_EQ(meta["slice_size"], slice_size);
    EXPECT_EQ(meta["__edek__"], "test-edek");
    const auto& entry = meta["entries"][0];
    EXPECT_EQ(entry["name"], "data");
    EXPECT_EQ(entry["original_size"], payload.size());
    EXPECT_EQ(entry["crc32"],
              Crc32cToHex(Crc32cValue(payload.data(), payload.size())));
    ASSERT_EQ(entry["slices"].size(), 4);
    std::string decoded;
    size_t slice_index = 0;
    for (const auto& slice : entry["slices"]) {
        const auto offset = slice["offset"].get<size_t>() + 8;
        const auto size = slice["size"].get<size_t>();
        ASSERT_LE(offset + size, bytes.size());
        ASSERT_GE(size, 4);
        EXPECT_EQ(size, (slice_index++ < 3 ? slice_size : 7) + 4);
        EXPECT_EQ(bytes.substr(offset, 4), "TEST");
        for (size_t i = 4; i < size; ++i)
            decoded.push_back(bytes[offset + i] ^ 0x5a);
    }
    EXPECT_EQ(decoded, payload);
    EXPECT_EQ(meta["entries"][1]["original_size"], 0);
    EXPECT_TRUE(meta["entries"][1]["slices"].empty());
    EXPECT_EQ(meta["entries"][2]["original_size"], 3);
    const auto& metadata_entry = meta["entries"].back();
    EXPECT_EQ(metadata_entry["name"], "__meta__");
    uint32_t footer_meta_size;
    std::memcpy(&footer_meta_size, bytes.data() + bytes.size() - 8, 4);
    size_t ciphertext_meta_size = 0;
    for (const auto& slice : metadata_entry["slices"]) {
        ciphertext_meta_size += slice["size"].get<size_t>();
    }
    EXPECT_EQ(footer_meta_size, ciphertext_meta_size);
    EXPECT_EQ(writer.GetTotalBytesWritten(), bytes.size());
    ExpectNoStaging();
}

TEST_F(IndexEntryEncryptedStreamWriterTest, CreatesLocalPublicationParent) {
    path = directory->Path() + "/new/nested/index.v3";
    {
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 1, 2, staging, slice_size);
        writer.WriteEntry("data", "value", 5);
        writer.Finish();
        EXPECT_GT(Read().size(), 5);
    }
    ExpectNoStaging();
}

TEST_F(IndexEntryEncryptedStreamWriterTest,
       LocalParentFailureCleansStagingAndAllowsNewWriter) {
    const auto blocker = directory->Path() + "/blocked";
    std::ofstream(blocker).put('x');
    path = blocker + "/index.v3";
    {
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 1, 2, staging, slice_size);
        writer.WriteEntry("data", "value", 5);
        try {
            writer.Finish();
            FAIL() << "publication under a file succeeded";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), StorageError);
        }
        EXPECT_FALSE(std::filesystem::exists(path));
    }
    ExpectNoStaging();
    std::filesystem::remove(blocker);
    {
        IndexEntryEncryptedLocalWriter retry(
            path, fs, plugin, 1, 2, staging, slice_size);
        retry.WriteEntry("data", "value", 5);
        retry.Finish();
        EXPECT_GT(Read().size(), 5);
    }
    ExpectNoStaging();
}

TEST_F(IndexEntryEncryptedStreamWriterTest, FdWritesCanContinueAPartialSlice) {
    const std::string data(slice_size + 3, 'b');
    auto file = std::unique_ptr<FILE, decltype(&std::fclose)>(std::tmpfile(),
                                                              std::fclose);
    ASSERT_NE(file, nullptr);
    ASSERT_EQ(std::fwrite(data.data(), 1, data.size(), file.get()),
              data.size());
    ASSERT_EQ(std::fflush(file.get()), 0);
    std::rewind(file.get());
    IndexEntryEncryptedLocalWriter writer(
        path, fs, plugin, 1, 2, staging, slice_size);
    writer.WriteEntryStream("mixed", [&](OutputStream& entry) {
        entry.Write("ab", 2);
        EXPECT_EQ(entry.Write(fileno(file.get()), data.size()), data.size());
        EXPECT_EQ(entry.Tell(), data.size() + 2);
    });
    std::rewind(file.get());
    writer.WriteEntry("legacy_fd", fileno(file.get()), data.size());
    writer.Finish();
    const auto bytes = Read();
    ASSERT_GE(bytes.size(), 40);
    uint32_t dir_size;
    std::memcpy(&dir_size, bytes.data() + bytes.size() - 4, 4);
    ASSERT_LE(dir_size, bytes.size() - 32);
    const auto meta = nlohmann::json::parse(
        bytes.substr(bytes.size() - 32 - dir_size, dir_size));
    for (size_t index = 0; index < 2; ++index) {
        const auto& entry = meta["entries"][index];
        ASSERT_EQ(entry["slices"].size(), 2);
        std::string decoded;
        for (const auto& slice : entry["slices"]) {
            const auto offset = slice["offset"].get<size_t>() + 8;
            const auto size = slice["size"].get<size_t>();
            ASSERT_LE(offset + size, bytes.size());
            ASSERT_GE(size, 4);
            for (size_t i = 4; i < size; ++i)
                decoded.push_back(bytes[offset + i] ^ 0x5a);
        }
        EXPECT_EQ(decoded, index == 0 ? "ab" + data : data);
        EXPECT_EQ(entry["crc32"],
                  Crc32cToHex(Crc32cValue(decoded.data(), decoded.size())));
    }
    ExpectNoStaging();
}

TEST_F(IndexEntryEncryptedStreamWriterTest,
       CipherFailureDrainsAllSubmittedWork) {
    plugin->cipher->fail = true;
    {
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 1, 2, staging, slice_size);
        const auto blocks = std::min(
            size_t{3},
            static_cast<size_t>(ThreadPools::GetExecutor(MIDDLE).numThreads()));
        const std::string payload(blocks * slice_size, 'a');
        try {
            writer.WriteEntryStream("data", [&](OutputStream& entry) {
                entry.Write(payload.data(), payload.size());
            });
            FAIL() << "expected cipher failure";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FileWriteFailed);
        }
        EXPECT_EQ(plugin->cipher->completed, blocks);
        EXPECT_THROW(writer.Finish(), SegcoreError);
        EXPECT_FALSE(std::filesystem::exists(path));
    }
    ExpectNoStaging();
}

TEST_F(IndexEntryEncryptedStreamWriterTest, FdEofInvalidatesWriter) {
    auto file = std::unique_ptr<FILE, decltype(&std::fclose)>(std::tmpfile(),
                                                              std::fclose);
    ASSERT_NE(file, nullptr);
    {
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 1, 2, staging, slice_size);
        try {
            writer.WriteEntry("short", fileno(file.get()), 1);
            FAIL() << "expected EOF";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FileReadFailed);
        }
        EXPECT_THROW(writer.Finish(), SegcoreError);
        EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
    }
    ExpectNoStaging();
}

TEST_F(IndexEntryEncryptedStreamWriterTest,
       FailedUploadRemovesStagingAndRejectsRetry) {
    ASSERT_TRUE(std::filesystem::create_directory(path));
    IndexEntryEncryptedLocalWriter writer(
        path, fs, plugin, 1, 2, staging, slice_size);
    writer.WriteEntry("data", "abc", 3);
    try {
        writer.Finish();
        FAIL() << "expected output open failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), StorageError);
    }
    EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
    ExpectNoStaging();
    EXPECT_THROW(writer.Finish(), SegcoreError);
    EXPECT_TRUE(std::filesystem::is_empty(path));
}

TEST_F(IndexEntryEncryptedStreamWriterTest,
       ValidatesNamesAndBorrowedStreamLifetime) {
    {
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 1, 2, staging, slice_size);
        EXPECT_THROW(writer.WriteEntry("__meta__", "a", 1), SegcoreError);
        writer.WriteEntryStream("empty", [](OutputStream&) {});
        EXPECT_THROW(writer.WriteEntryStream("empty", [](OutputStream&) {}),
                     SegcoreError);
        EXPECT_THROW(writer.WriteEntryStream(
                         "bad", [](OutputStream& entry) { entry.Close(); }),
                     SegcoreError);
        EXPECT_THROW(writer.Finish(), SegcoreError);
    }
    EXPECT_FALSE(std::filesystem::exists(path));
    ExpectNoStaging();
}

#if defined(__linux__)
TEST_F(IndexEntryEncryptedStreamWriterTest,
       SuppressedDiskFailureStillRejectsFinish) {
    {
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 1, 2, staging, slice_size);
        // Redirect only this writer's owned descriptor to a real failing device.
        int staging_fd = -1;
        for (const auto& entry :
             std::filesystem::directory_iterator("/proc/self/fd")) {
            std::error_code error;
            const auto target =
                std::filesystem::read_symlink(entry.path(), error);
            if (!error && target.string().starts_with(staging + "/")) {
                staging_fd = std::stoi(entry.path().filename().string());
                break;
            }
        }
        ASSERT_GE(staging_fd, 0);
        const int full = ::open("/dev/full", O_WRONLY | O_CLOEXEC);
        ASSERT_GE(full, 0);
        const auto redirected = ::dup2(full, staging_fd);
        ::close(full);
        ASSERT_EQ(redirected, staging_fd);
        const auto blocks = ThreadPools::GetExecutor(MIDDLE).numThreads() + 1;
        const std::string payload(blocks * slice_size, 'a');
        bool saw_write_failure = false;
        EXPECT_THROW(writer.WriteEntryStream(
                         "bad",
                         [&](OutputStream& entry) {
                             try {
                                 entry.Write(payload.data(), payload.size());
                             } catch (const SegcoreError& error) {
                                 saw_write_failure = true;
                                 EXPECT_EQ(error.get_error_code(),
                                           FileWriteFailed);
                             }
                         }),
                     SegcoreError);
        EXPECT_TRUE(saw_write_failure);
        EXPECT_THROW(writer.Finish(), SegcoreError);
        EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
        EXPECT_FALSE(std::filesystem::exists(path));
    }
    ExpectNoStaging();
}
#endif

TEST_F(IndexEntryEncryptedStreamWriterTest,
       ProducerFailureDrainsWorkersAndRejectsFinish) {
    {
        IndexEntryEncryptedLocalWriter writer(
            path, fs, plugin, 1, 2, staging, slice_size);
        const std::string payload(3 * slice_size, 'a');
        try {
            writer.WriteEntryStream("data", [&](OutputStream& entry) {
                entry.Write(payload.data(), payload.size());
                ThrowInfo(FollyCancel, "producer cancelled");
            });
            FAIL() << "expected producer cancellation";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), FollyCancel);
        }
        EXPECT_EQ(plugin->cipher->completed, 3);
        EXPECT_THROW(writer.Finish(), SegcoreError);
        EXPECT_THROW(writer.WriteEntry("later", "x", 1), SegcoreError);
        EXPECT_EQ(writer.GetTotalBytesWritten(), 0);
        EXPECT_FALSE(std::filesystem::exists(path));
    }
    ExpectNoStaging();
}

}  // namespace
}  // namespace milvus::storage::test
