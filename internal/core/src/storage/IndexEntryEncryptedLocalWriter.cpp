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

#include <folly/futures/Future.h>
#include "storage/IndexEntryEncryptedLocalWriter.h"

#include <fcntl.h>
#include <folly/ScopeGuard.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <algorithm>
#include <filesystem>
#include <system_error>
#include <utility>
#include <vector>

#include "storage/Util.h"

#include <boost/uuid/random_generator.hpp>
#include <boost/uuid/uuid_io.hpp>

#include "common/EasyAssert.h"
#include "common/FastMem.h"
#include "folly/ScopeGuard.h"
#include "nlohmann/json.hpp"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "storage/RemoteOutputStream.h"

namespace milvus::storage {

IndexEntryEncryptedLocalWriter::IndexEntryEncryptedLocalWriter(
    const std::string& remote_path,
    milvus_storage::ArrowFileSystemPtr fs,
    std::shared_ptr<plugin::ICipherPlugin> cipher_plugin,
    int64_t ez_id,
    int64_t collection_id,
    const std::string& temp_dir,
    size_t slice_size,
    const char* keyset)
    : remote_path_(remote_path),
      fs_(std::move(fs)),
      cipher_plugin_(std::move(cipher_plugin)),
      ez_id_(ez_id),
      collection_id_(collection_id),
      slice_size_(slice_size),
      pool_(ThreadPools::GetExecutor(ThreadPoolPriority::MIDDLE)) {
    AssertInfo(IsStreamSliceSizeAligned(slice_size_),
               "Encrypted entry slice_size must be {}-byte aligned, got {}",
               kStreamSliceAlignment,
               slice_size_);

    auto [encryptor, edek] =
        keyset ? cipher_plugin_->GetEncryptorForKeyset(
                     ez_id_, collection_id_, keyset)
               : cipher_plugin_->GetEncryptor(ez_id_, collection_id_);
    AssertInfo(encryptor != nullptr, "cipher plugin returned a null encryptor");
    encryptor_ = std::move(encryptor);
    edek_ = std::move(edek);

    auto uuid = boost::uuids::random_generator()();
    std::string dir = temp_dir.empty() ? "/tmp" : temp_dir;
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    AssertInfo(!ec,
               "Failed to create encrypted index temp directory {}: {}",
               dir,
               ec.message());
    local_path_ = dir + "/milvus_enc_" + boost::uuids::to_string(uuid);

    local_fd_ = ::open(local_path_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (local_fd_ == -1) {
        ThrowInfo(ErrorCode::FileCreateFailed,
                  "Failed to create temp file: {}",
                  strerror(errno));
    }

    try {
        auto written =
            ::write(local_fd_, MILVUS_V3_MAGIC, MILVUS_V3_MAGIC_SIZE);
        if (written != static_cast<ssize_t>(MILVUS_V3_MAGIC_SIZE)) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Failed to write magic number: {}",
                      strerror(errno));
        }
    } catch (...) {
        ::close(local_fd_);
        local_fd_ = -1;
        ::unlink(local_path_.c_str());
        throw;
    }
}

IndexEntryEncryptedLocalWriter::~IndexEntryEncryptedLocalWriter() {
    if (local_fd_ != -1) {
        ::close(local_fd_);
        ::unlink(local_path_.c_str());
    }
}

void
IndexEntryEncryptedLocalWriter::WriteEntry(const std::string& name,
                                           const void* data,
                                           size_t size) {
    AssertInfo(!finished_, "Cannot write after Finish() has been called");
    CheckDuplicateName(name);
    EncryptAndWriteSlices(name, reinterpret_cast<const uint8_t*>(data), size);
}

static std::string
ReadExact(int fd, size_t len) {
    std::string buf(len, '\0');
    size_t total_read = 0;
    while (total_read < len) {
        ssize_t n = ::read(fd, buf.data() + total_read, len - total_read);
        if (n == -1 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            ThrowInfo(ErrorCode::FileReadFailed,
                      "Failed to read from file descriptor: {}",
                      strerror(errno));
        }
        total_read += n;
    }
    return buf;
}

void
IndexEntryEncryptedLocalWriter::WriteEntry(const std::string& name,
                                           int fd,
                                           size_t size) {
    AssertInfo(!finished_, "Cannot write after Finish() has been called");
    CheckDuplicateName(name);

    std::vector<SliceMeta> slices;
    const size_t W = std::max(static_cast<size_t>(pool_.numThreads()),
                              static_cast<size_t>(1));
    std::deque<folly::SemiFuture<std::string>> pending;
    size_t remaining = size;
    uint32_t crc = 0;

    // Encryption tasks capture `this`; on error the caller destroys the
    // writer, so finish them before unwinding (see #46958).
    auto drain_on_unwind =
        folly::makeGuard([&pending]() { DrainFutures(pending); });

    while (remaining > 0 || !pending.empty()) {
        // Fill the sliding window: read one slice from fd and submit encryption
        while (pending.size() < W && remaining > 0) {
            size_t len = std::min(remaining, slice_size_);
            auto slice_data = ReadExact(fd, len);
            crc = Crc32cUpdate(
                crc, reinterpret_cast<const uint8_t*>(slice_data.data()), len);
            pending.push_back(
                folly::via(&pool_, [this, s = std::move(slice_data)]() {
                    return encryptor_->Encrypt(s);
                }).semi());
            remaining -= len;
        }
        // Drain the oldest completed future
        if (!pending.empty()) {
            auto encrypted = std::move(pending.front()).get();
            pending.pop_front();
            auto written =
                ::write(local_fd_, encrypted.data(), encrypted.size());
            if (!(written == static_cast<ssize_t>(encrypted.size()))) {
                ThrowInfo(ErrorCode::FileWriteFailed,
                          "Failed to write encrypted slice");
            }
            slices.push_back(
                {current_offset_, static_cast<uint64_t>(encrypted.size())});
            current_offset_ += encrypted.size();
        }
    }
    dir_entries_.push_back(
        {name, static_cast<uint64_t>(size), crc, std::move(slices)});
}

void
IndexEntryEncryptedLocalWriter::EncryptAndWriteSlices(const std::string& name,
                                                      const uint8_t* data,
                                                      size_t size) {
    std::vector<SliceMeta> slices;
    const size_t W = std::max(static_cast<size_t>(pool_.numThreads()),
                              static_cast<size_t>(1));
    std::deque<folly::SemiFuture<std::string>> pending;
    size_t remaining = size;
    size_t read_offset = 0;
    uint32_t crc = 0;

    // Encryption tasks capture `this`; on error the caller destroys the
    // writer, so finish them before unwinding (see #46958).
    auto drain_on_unwind =
        folly::makeGuard([&pending]() { DrainFutures(pending); });

    while (remaining > 0 || !pending.empty()) {
        while (pending.size() < W && remaining > 0) {
            size_t len = std::min(remaining, slice_size_);
            crc = Crc32cUpdate(crc, data + read_offset, len);
            auto slice_data = std::string(
                reinterpret_cast<const char*>(data + read_offset), len);
            pending.push_back(
                folly::via(&pool_, [this, s = std::move(slice_data)]() {
                    return encryptor_->Encrypt(s);
                }).semi());
            read_offset += len;
            remaining -= len;
        }
        if (!pending.empty()) {
            auto encrypted = std::move(pending.front()).get();
            pending.pop_front();
            auto written =
                ::write(local_fd_, encrypted.data(), encrypted.size());
            if (!(written == static_cast<ssize_t>(encrypted.size()))) {
                ThrowInfo(ErrorCode::FileWriteFailed,
                          "Failed to write encrypted slice");
            }
            slices.push_back(
                {current_offset_, static_cast<uint64_t>(encrypted.size())});
            current_offset_ += encrypted.size();
        }
    }
    dir_entries_.push_back({name, size, crc, std::move(slices)});
}

void
IndexEntryEncryptedLocalWriter::Finish() {
    AssertInfo(!finished_, "Finish() has already been called");

    // Write __meta__ entry (encrypted, as last entry in Data Region)
    std::string meta_str = meta_json_.dump();
    EncryptAndWriteSlices(MILVUS_V3_META_ENTRY_NAME,
                          reinterpret_cast<const uint8_t*>(meta_str.data()),
                          meta_str.size());
    // meta_entry_size is the on-disk (ciphertext) size of the meta entry
    size_t meta_entry_size = 0;
    const auto& meta_dir = dir_entries_.back();
    for (const auto& s : meta_dir.slices) {
        meta_entry_size += s.size;
    }
    const uint32_t meta_size_u32 = ToV3FooterSize(meta_entry_size, "meta");

    // Build Directory Table JSON
    nlohmann::json dir_json;
    dir_json["slice_size"] = slice_size_;
    dir_json["entries"] = nlohmann::json::array();

    for (const auto& entry : dir_entries_) {
        nlohmann::json e;
        e["name"] = entry.name;
        e["original_size"] = entry.original_size;
        e["crc32"] = Crc32cToHex(entry.crc32);
        e["slices"] = nlohmann::json::array();
        for (const auto& s : entry.slices) {
            e["slices"].push_back({{"offset", s.offset}, {"size", s.size}});
        }
        dir_json["entries"].push_back(std::move(e));
    }

    dir_json["__edek__"] = edek_;
    dir_json["__ez_id__"] = std::to_string(ez_id_);

    auto dir_str = dir_json.dump();
    const uint32_t dir_size_u32 = ToV3FooterSize(dir_str.size(), "directory");
    auto written = ::write(local_fd_, dir_str.data(), dir_str.size());
    if (!(written == static_cast<ssize_t>(dir_str.size()))) {
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to write directory table");
    }

    // Write 32-byte Footer
    uint8_t footer[MILVUS_V3_FOOTER_SIZE] = {};
    uint16_t version = MILVUS_V3_FORMAT_VERSION;

    milvus::fastmem::FastMemcpy(footer + 0, &version, sizeof(uint16_t));
    milvus::fastmem::FastMemcpy(footer + 24, &meta_size_u32, sizeof(uint32_t));
    milvus::fastmem::FastMemcpy(footer + 28, &dir_size_u32, sizeof(uint32_t));

    written = ::write(local_fd_, footer, MILVUS_V3_FOOTER_SIZE);
    if (!(written == static_cast<ssize_t>(MILVUS_V3_FOOTER_SIZE))) {
        ThrowInfo(ErrorCode::FileWriteFailed, "Failed to write footer");
    }

    ::close(local_fd_);
    local_fd_ = -1;

    total_bytes_written_ = MILVUS_V3_MAGIC_SIZE + current_offset_ +
                           dir_str.size() + MILVUS_V3_FOOTER_SIZE;

    auto cleanup_local_file =
        folly::makeGuard([this]() { ::unlink(local_path_.c_str()); });
    UploadLocalFile();

    finished_ = true;
}

void
IndexEntryEncryptedLocalWriter::UploadLocalFile() {
    auto result = fs_->OpenOutputStream(remote_path_);
    if (!result.ok()) {
        ThrowInfo(ArrowStatusToErrorCode(result.status()),
                  "failed to open remote output stream: {}",
                  result.status().ToString());
    }
    auto remote_stream =
        std::make_shared<RemoteOutputStream>(std::move(result.ValueOrDie()));

    int read_fd = ::open(local_path_.c_str(), O_RDONLY);
    if (!(read_fd != -1)) {
        ThrowInfo(ErrorCode::FileOpenFailed,
                  "Failed to open local file for upload: {}",
                  local_path_);
    }
    auto close_read_fd = folly::makeGuard([read_fd]() { ::close(read_fd); });

    constexpr size_t kBufSize = 16 * 1024 * 1024;
    std::vector<char> buf(kBufSize);
    while (true) {
        ssize_t n = ::read(read_fd, buf.data(), kBufSize);
        if (n > 0) {
            remote_stream->Write(buf.data(), n);
        } else if (n == 0) {
            break;  // EOF
        } else {
            if (errno == EINTR) {
                continue;
            }
            ThrowInfo(ErrorCode::FileReadFailed,
                      fmt::format("Failed to read local file {}: {}",
                                  local_path_,
                                  strerror(errno)));
        }
    }
    remote_stream->Close();
}

}  // namespace milvus::storage
