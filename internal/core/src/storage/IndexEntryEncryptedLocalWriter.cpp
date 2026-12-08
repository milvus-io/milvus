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
#include <limits>
#include "filemanager/OutputStream.h"

#include <boost/uuid/random_generator.hpp>
#include <boost/uuid/uuid_io.hpp>

#include "common/EasyAssert.h"
#include "common/FastMem.h"
#include "nlohmann/json.hpp"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "storage/RemoteOutputStream.h"
#include "storage/StatusToErrorCode.h"
#include "storage/Util.h"

namespace milvus::storage {

// Buffers at most one plaintext slice plus the existing bounded encryption window.
class IndexEntryEncryptedLocalWriter::EntryStream final : public OutputStream {
 public:
    explicit EntryStream(IndexEntryEncryptedLocalWriter& writer)
        : writer_(writer),
          window_(std::max(
              size_t{1}, static_cast<size_t>(writer.pool_.numThreads()))) {
    }
    ~EntryStream() override {
        DrainFutures(pending_);
    }

    size_t
    Tell() const override {
        return bytes_;
    }

    size_t
    Write(const void* data, size_t size) override {
        try {
            ValidateWrite(size);
            AssertInfo(size == 0 || data != nullptr,
                       "entry write requires bytes");
            const auto* input = static_cast<const char*>(data);
            size_t offset = 0;
            while (offset < size) {
                if (buffer_.empty())
                    buffer_.reserve(writer_.slice_size_);
                const auto count = std::min(
                    size - offset, writer_.slice_size_ - buffer_.size());
                buffer_.append(input + offset, count);
                crc_ = Crc32cUpdate(crc_, input + offset, count);
                bytes_ += count;
                offset += count;
                if (buffer_.size() == writer_.slice_size_)
                    FlushSlice();
            }
            return size;
        } catch (...) {
            writer_.state_ = State::Failed;
            throw;
        }
    }

    size_t
    Write(int fd, size_t size) override {
        try {
            ValidateWrite(size);
            size_t remaining = size;
            while (remaining > 0) {
                if (buffer_.empty())
                    buffer_.reserve(writer_.slice_size_);
                const auto begin = buffer_.size();
                const auto count =
                    std::min(remaining, writer_.slice_size_ - begin);
                buffer_.resize(begin + count);
                ssize_t read;
                do {
                    read = ::read(fd, buffer_.data() + begin, count);
                } while (read < 0 && errno == EINTR);
                if (read < 0)
                    ThrowInfo(FileReadFailed,
                              "failed to read entry fd: {}",
                              strerror(errno));
                if (read == 0)
                    ThrowInfo(FileReadFailed,
                              "unexpected EOF while writing entry");
                buffer_.resize(begin + static_cast<size_t>(read));
                crc_ = Crc32cUpdate(crc_, buffer_.data() + begin, read);
                bytes_ += static_cast<size_t>(read);
                remaining -= static_cast<size_t>(read);
                if (buffer_.size() == writer_.slice_size_)
                    FlushSlice();
            }
            return size;
        } catch (...) {
            writer_.state_ = State::Failed;
            throw;
        }
    }

    void
    Close() override {
        writer_.state_ = State::Failed;
        ThrowInfo(UnexpectedError,
                  "producer cannot close a borrowed entry stream");
    }

    EncDirEntry
    Complete(const std::string& name) {
        if (!buffer_.empty())
            FlushSlice();
        while (!pending_.empty()) DrainOne();
        return {name, bytes_, crc_, std::move(slices_)};
    }

 private:
    void
    ValidateWrite(size_t size) const {
        AssertInfo(writer_.state_ == State::Writing, "entry stream has failed");
        AssertInfo(size <= std::numeric_limits<size_t>::max() - bytes_,
                   "entry size overflow");
    }

    void
    FlushSlice() {
        if (pending_.size() == window_)
            DrainOne();
        // Capture owners, not the writer: even a queue-allocation failure must
        // not leave an encryption task referring to a destroyed writer.
        auto future = folly::via(
            &writer_.pool_,
            [encryptor = writer_.encryptor_, data = std::move(buffer_)] {
                return encryptor->Encrypt(data);
            }).semi();
        auto drain = folly::makeGuard([&] { DrainFuture(future); });
        pending_.push_back(std::move(future));
        buffer_.clear();
    }

    void
    DrainOne() {
        auto encrypted = std::move(pending_.front()).get();
        pending_.pop_front();
        AssertInfo(!encrypted.empty(),
                   "cipher returned an empty encrypted slice");
        AssertInfo(encrypted.size() <= std::numeric_limits<size_t>::max() -
                                           MILVUS_V3_MAGIC_SIZE -
                                           MILVUS_V3_FOOTER_SIZE -
                                           writer_.current_offset_,
                   "encrypted entry exceeds container capacity");
        writer_.WriteLocal(encrypted.data(), encrypted.size());
        slices_.push_back({writer_.current_offset_, encrypted.size()});
        writer_.current_offset_ += encrypted.size();
    }

    IndexEntryEncryptedLocalWriter& writer_;
    const size_t window_;
    std::string buffer_;
    std::deque<folly::SemiFuture<std::string>> pending_;
    std::vector<SliceMeta> slices_;
    size_t bytes_ = 0;
    uint32_t crc_ = 0;
};

IndexEntryEncryptedLocalWriter::IndexEntryEncryptedLocalWriter(
    const std::string& remote_path,
    milvus_storage::ArrowFileSystemPtr fs,
    std::shared_ptr<plugin::ICipherPlugin> cipher_plugin,
    int64_t ez_id,
    int64_t collection_id,
    const std::string& temp_dir,
    size_t slice_size)
    : remote_path_(remote_path),
      fs_(std::move(fs)),
      cipher_plugin_(std::move(cipher_plugin)),
      ez_id_(ez_id),
      collection_id_(collection_id),
      slice_size_(slice_size),
      pool_(ThreadPools::GetExecutor(ThreadPoolPriority::MIDDLE)) {
    AssertInfo(fs_ != nullptr && cipher_plugin_ != nullptr,
               "encrypted writer requires filesystem and cipher plugin");
    AssertInfo(IsStreamSliceSizeAligned(slice_size_),
               "Encrypted entry slice_size must be {}-byte aligned, got {}",
               kStreamSliceAlignment,
               slice_size_);

    auto [encryptor, edek] =
        cipher_plugin_->GetEncryptor(ez_id_, collection_id_);
    AssertInfo(encryptor != nullptr, "cipher plugin returned a null encryptor");
    encryptor_ = std::move(encryptor);
    edek_ = std::move(edek);

    auto uuid = boost::uuids::random_generator()();
    std::string dir = temp_dir.empty() ? "/tmp" : temp_dir;
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    if (ec)
        ThrowInfo(FileCreateFailed,
                  "failed to create encrypted index temp directory {}: {}",
                  dir,
                  ec.message());
    local_path_ = dir + "/milvus_enc_" + boost::uuids::to_string(uuid);

    local_fd_ = ::open(
        local_path_.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (local_fd_ == -1) {
        ThrowInfo(ErrorCode::FileCreateFailed,
                  "Failed to create temp file: {}",
                  strerror(errno));
    }

    try {
        WriteLocal(MILVUS_V3_MAGIC, MILVUS_V3_MAGIC_SIZE);
    } catch (...) {
        ::close(local_fd_);
        local_fd_ = -1;
        ::unlink(local_path_.c_str());
        throw;
    }
}

IndexEntryEncryptedLocalWriter::~IndexEntryEncryptedLocalWriter() {
    if (local_fd_ != -1)
        ::close(local_fd_);
    if (!local_path_.empty())
        ::unlink(local_path_.c_str());
}

void
IndexEntryEncryptedLocalWriter::WriteLocal(const void* data, size_t size) {
    const auto* bytes = static_cast<const char*>(data);
    size_t written = 0;
    while (written < size) {
        const auto count = ::write(
            local_fd_,
            bytes + written,
            std::min(size - written,
                     static_cast<size_t>(std::numeric_limits<ssize_t>::max())));
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0)
            ThrowInfo(FileWriteFailed,
                      "failed to write encrypted index: {}",
                      strerror(errno));
        if (count == 0)
            ThrowInfo(FileWriteFailed,
                      "encrypted index write made no progress");
        written += static_cast<size_t>(count);
    }
}

void
IndexEntryEncryptedLocalWriter::WriteEntryStream(
    const std::string& name,
    const std::function<void(milvus::OutputStream&)>& produce) {
    AssertInfo(name != MILVUS_V3_META_ENTRY_NAME,
               "reserved index entry name: {}",
               name);
    WriteProducedEntry(name, produce);
}

void
IndexEntryEncryptedLocalWriter::WriteProducedEntry(
    const std::string& name,
    const std::function<void(milvus::OutputStream&)>& produce) {
    AssertInfo(state_ == State::Open,
               "index writer is busy, finished or failed");
    AssertInfo(static_cast<bool>(produce), "entry producer must not be empty");
    CheckDuplicateName(name);
    state_ = State::Writing;
    try {
        EntryStream stream(*this);
        produce(stream);
        AssertInfo(state_ == State::Writing,
                   "entry producer suppressed a write failure");
        dir_entries_.push_back(stream.Complete(name));
        state_ = State::Open;
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

void
IndexEntryEncryptedLocalWriter::WriteEntry(const std::string& name,
                                           const void* data,
                                           size_t size) {
    WriteEntryStream(name,
                     [&](OutputStream& stream) { stream.Write(data, size); });
}

void
IndexEntryEncryptedLocalWriter::WriteEntry(const std::string& name,
                                           int fd,
                                           size_t size) {
    WriteEntryStream(name,
                     [&](OutputStream& stream) { stream.Write(fd, size); });
}

void
IndexEntryEncryptedLocalWriter::Finish() {
    AssertInfo(state_ == State::Open,
               "index writer is busy, finished or failed");
    try {
        // Write __meta__ entry (encrypted, as last entry in Data Region)
        std::string meta_str = meta_json_.dump();
        WriteProducedEntry(MILVUS_V3_META_ENTRY_NAME,
                           [&](OutputStream& stream) {
                               stream.Write(meta_str.data(), meta_str.size());
                           });
        state_ = State::Writing;
        // meta_entry_size is the on-disk (ciphertext) size of the meta entry
        size_t meta_entry_size = 0;
        const auto& meta_dir = dir_entries_.back();
        for (const auto& s : meta_dir.slices) {
            meta_entry_size += s.size;
        }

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
        AssertInfo(meta_entry_size <= std::numeric_limits<uint32_t>::max() &&
                       dir_str.size() <= std::numeric_limits<uint32_t>::max(),
                   "encrypted index metadata exceeds footer size limit");
        AssertInfo(dir_str.size() <= std::numeric_limits<size_t>::max() -
                                         MILVUS_V3_MAGIC_SIZE -
                                         MILVUS_V3_FOOTER_SIZE -
                                         current_offset_,
                   "encrypted index directory exceeds container capacity");
        WriteLocal(dir_str.data(), dir_str.size());

        // Write 32-byte Footer
        uint8_t footer[MILVUS_V3_FOOTER_SIZE] = {};
        uint16_t version = MILVUS_V3_FORMAT_VERSION;
        uint32_t meta_size_u32 = static_cast<uint32_t>(meta_entry_size);
        uint32_t dir_size_u32 = static_cast<uint32_t>(dir_str.size());

        milvus::fastmem::FastMemcpy(footer + 0, &version, sizeof(uint16_t));
        milvus::fastmem::FastMemcpy(
            footer + 24, &meta_size_u32, sizeof(uint32_t));
        milvus::fastmem::FastMemcpy(
            footer + 28, &dir_size_u32, sizeof(uint32_t));

        WriteLocal(footer, MILVUS_V3_FOOTER_SIZE);

        const auto fd = std::exchange(local_fd_, -1);
        if (::close(fd) != 0)
            ThrowInfo(FileWriteFailed,
                      "failed to close encrypted staging file: {}",
                      strerror(errno));

        auto cleanup_local_file =
            folly::makeGuard([this]() { ::unlink(local_path_.c_str()); });
        UploadLocalFile();
        total_bytes_written_ = MILVUS_V3_MAGIC_SIZE + current_offset_ +
                               dir_str.size() + MILVUS_V3_FOOTER_SIZE;
        state_ = State::Finished;
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

void
IndexEntryEncryptedLocalWriter::UploadLocalFile() {
    // Object stores have no parent directories to create.
    if (milvus_storage::IsLocalFileSystem(fs_)) {
        const auto parent =
            std::filesystem::path(remote_path_).parent_path().string();
        if (!parent.empty()) {
            const auto status = fs_->CreateDir(parent, /*recursive=*/true);
            if (!status.ok()) {
                ThrowInfo(ArrowStatusToErrorCode(status),
                          "failed to create encrypted index directory {}: {}",
                          parent,
                          status.ToString());
            }
        }
    }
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
