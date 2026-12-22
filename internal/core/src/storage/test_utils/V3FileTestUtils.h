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

#pragma once

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "filemanager/InputStream.h"
#include "filemanager/OutputStream.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/PluginLoader.h"
#include "storage/RemoteInputStream.h"
#include "storage/RemoteOutputStream.h"
#include "test_utils/Constants.h"

namespace milvus::storage::v3_test {

inline constexpr size_t kMockTagSize = 4;
inline constexpr char kMockTag[kMockTagSize] = {'M', 'O', 'C', 'K'};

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
        ++keyset_calls;
        return GetEncryptor(ez_id, coll_id);
    }

    std::shared_ptr<plugin::IDecryptor>
    GetDecryptorForKeyset(int64_t ez_id,
                          int64_t coll_id,
                          const std::string&,
                          const std::string& edek) const override {
        return GetDecryptor(ez_id, coll_id, edek);
    }

    std::atomic<uint32_t> keyset_calls{0};

 private:
    mutable std::atomic<uint32_t> next_key_{0};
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

    // Inspect only after the reader has drained its parallel slices.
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
        {
            std::lock_guard lock(mutex_);
            read_ranges_.push_back({offset, size});
        }
        return base_->ReadAt(ptr, offset, size);
    }

    size_t
    Read(int fd, size_t size) override {
        return base_->Read(fd, size);
    }

 private:
    std::shared_ptr<milvus::InputStream> base_;
    std::mutex mutex_;
    std::vector<ReadRange> read_ranges_;
};

inline std::string
GetRootPath() {
    return TestLocalPath + "v3_file_test";
}

inline std::vector<uint8_t>
GeneratePattern(size_t size) {
    std::vector<uint8_t> data(size);
    for (size_t i = 0; i < size; ++i) {
        data[i] = static_cast<uint8_t>(i % 256);
    }
    return data;
}

class V3FileTest : public testing::Test {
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

class EncryptedV3FileTest : public V3FileTest {
 protected:
    void
    SetUp() override {
        V3FileTest::SetUp();
        mock_cipher_ = std::make_shared<MockCipherPlugin>();
        // The read path resolves the cipher plugin through the loader
        // singleton, so the same mock must be visible there.
        PluginLoader::GetInstance().registerPluginForTest(mock_cipher_);
    }

    void
    TearDown() override {
        PluginLoader::GetInstance().unregisterPluginForTest("CipherPlugin");
        V3FileTest::TearDown();
    }

    std::shared_ptr<MockCipherPlugin> mock_cipher_;
};

}  // namespace milvus::storage::v3_test
