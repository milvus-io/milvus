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

#include "storage/IndexEntryDirectStreamWriter.h"

#include <cerrno>
#include <cstring>
#include <unistd.h>
#include <algorithm>
#include <utility>
#include <limits>

#include "common/EasyAssert.h"
#include "common/FastMem.h"
#include "nlohmann/json.hpp"
#include "storage/Crc32cUtil.h"

namespace milvus::storage {

class IndexEntryDirectStreamWriter::EntryStream final : public OutputStream {
 public:
    explicit EntryStream(IndexEntryDirectStreamWriter& writer)
        : writer_(writer) {
    }

    size_t
    Tell() const override {
        return bytes_;
    }
    uint32_t
    Crc() const {
        return crc_;
    }

    size_t
    Write(const void* data, size_t size) override {
        try {
            AssertInfo(writer_.state_ == State::Writing,
                       "entry stream has failed");
            const auto capacity = std::numeric_limits<size_t>::max() -
                                  MILVUS_V3_MAGIC_SIZE - MILVUS_V3_FOOTER_SIZE -
                                  writer_.current_offset_;
            AssertInfo(size <= capacity - bytes_,
                       "entry size exceeds container capacity");
            writer_.WriteAll(data, size);
            if (size != 0)
                crc_ = Crc32cUpdate(crc_, data, size);
            bytes_ += size;
            return size;
        } catch (...) {
            writer_.state_ = State::Failed;
            throw;
        }
    }

    size_t
    Write(int fd, size_t size) override {
        try {
            AssertInfo(writer_.state_ == State::Writing,
                       "entry stream has failed");
            size_t remaining = size;
            while (remaining > 0) {
                const auto count =
                    ::read(fd,
                           writer_.read_buf_.data(),
                           std::min(remaining, writer_.read_buf_.size()));
                if (count < 0 && errno == EINTR)
                    continue;
                if (count < 0) {
                    ThrowInfo(FileReadFailed,
                              "failed to read entry fd: {}",
                              strerror(errno));
                }
                if (count == 0) {
                    ThrowInfo(FileReadFailed,
                              "unexpected EOF while writing entry");
                }
                Write(writer_.read_buf_.data(), static_cast<size_t>(count));
                remaining -= static_cast<size_t>(count);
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

 private:
    IndexEntryDirectStreamWriter& writer_;
    size_t bytes_ = 0;
    uint32_t crc_ = 0;
};

IndexEntryDirectStreamWriter::IndexEntryDirectStreamWriter(
    std::shared_ptr<milvus::OutputStream> output, size_t read_buf_size)
    : output_(std::move(output)), read_buf_(read_buf_size) {
    AssertInfo(output_ != nullptr, "index writer requires an output stream");
    AssertInfo(read_buf_size > 0,
               "index writer requires a nonempty read buffer");
    WriteAll(MILVUS_V3_MAGIC, MILVUS_V3_MAGIC_SIZE);
}

void
IndexEntryDirectStreamWriter::WriteAll(const void* data, size_t size) {
    AssertInfo(size == 0 || data != nullptr,
               "entry write requires non-null bytes");
    const auto* bytes = static_cast<const uint8_t*>(data);
    size_t written = 0;
    while (written < size) {
        const auto count = output_->Write(bytes + written, size - written);
        if (count == 0 || count > size - written) {
            ThrowInfo(FileWriteFailed,
                      "invalid output write count {} for {} bytes",
                      count,
                      size - written);
        }
        written += count;
    }
}

void
IndexEntryDirectStreamWriter::WriteEntryStream(
    const std::string& name,
    const std::function<void(milvus::OutputStream&)>& produce) {
    AssertInfo(state_ == State::Open,
               "index writer is busy, finished or failed");
    AssertInfo(name != MILVUS_V3_META_ENTRY_NAME,
               "reserved index entry name: {}",
               name);
    AssertInfo(static_cast<bool>(produce), "entry producer must not be empty");
    CheckDuplicateName(name);
    state_ = State::Writing;
    try {
        EntryStream stream(*this);
        produce(stream);
        AssertInfo(state_ == State::Writing,
                   "entry producer suppressed a write failure");
        dir_entries_.push_back(
            {name, current_offset_, stream.Tell(), stream.Crc()});
        current_offset_ += stream.Tell();
        state_ = State::Open;
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

void
IndexEntryDirectStreamWriter::WriteEntry(const std::string& name,
                                         const void* data,
                                         size_t size) {
    WriteEntryStream(name,
                     [&](OutputStream& stream) { stream.Write(data, size); });
}

void
IndexEntryDirectStreamWriter::WriteEntry(const std::string& name,
                                         int fd,
                                         size_t size) {
    WriteEntryStream(name,
                     [&](OutputStream& stream) { stream.Write(fd, size); });
}

void
IndexEntryDirectStreamWriter::Finish() {
    AssertInfo(state_ == State::Open,
               "index writer is busy, finished or failed");
    state_ = State::Writing;
    try {
        // Write __meta__ entry as the last entry in Data Region
        std::string meta_str = meta_json_.dump();
        AssertInfo(meta_str.size() <= std::numeric_limits<uint32_t>::max(),
                   "index metadata exceeds footer size limit");
        AssertInfo(meta_str.size() <= std::numeric_limits<size_t>::max() -
                                          MILVUS_V3_MAGIC_SIZE -
                                          MILVUS_V3_FOOTER_SIZE -
                                          current_offset_,
                   "index metadata exceeds container capacity");
        uint32_t meta_crc = Crc32cValue(meta_str.data(), meta_str.size());
        WriteAll(meta_str.data(), meta_str.size());
        dir_entries_.push_back({MILVUS_V3_META_ENTRY_NAME,
                                current_offset_,
                                meta_str.size(),
                                meta_crc});
        size_t meta_entry_size = meta_str.size();
        current_offset_ += meta_str.size();

        // Build Directory Table JSON (no "version" — version is in Footer)
        nlohmann::json dir_json;
        dir_json["entries"] = nlohmann::json::array();

        for (const auto& entry : dir_entries_) {
            dir_json["entries"].push_back(
                {{"name", entry.name},
                 {"offset", entry.offset},
                 {"size", entry.size},
                 {"crc32", Crc32cToHex(entry.crc32)}});
        }

        std::string dir_str = dir_json.dump();
        AssertInfo(dir_str.size() <= std::numeric_limits<uint32_t>::max(),
                   "index directory exceeds footer size limit");
        AssertInfo(dir_str.size() <= std::numeric_limits<size_t>::max() -
                                         MILVUS_V3_MAGIC_SIZE -
                                         MILVUS_V3_FOOTER_SIZE -
                                         current_offset_,
                   "index directory exceeds container capacity");
        WriteAll(dir_str.data(), dir_str.size());

        // Write 32-byte Footer:
        // [2B version][22B reserved][4B meta_entry_size][4B directory_table_size]
        uint8_t footer[MILVUS_V3_FOOTER_SIZE] = {};
        uint16_t version = MILVUS_V3_FORMAT_VERSION;
        uint32_t meta_size_u32 = static_cast<uint32_t>(meta_entry_size);
        uint32_t dir_size_u32 = static_cast<uint32_t>(dir_str.size());

        milvus::fastmem::FastMemcpy(footer + 0, &version, sizeof(uint16_t));
        // bytes 2..23 are reserved (zero-filled, already zeroed)
        milvus::fastmem::FastMemcpy(
            footer + 24, &meta_size_u32, sizeof(uint32_t));
        milvus::fastmem::FastMemcpy(
            footer + 28, &dir_size_u32, sizeof(uint32_t));

        WriteAll(footer, MILVUS_V3_FOOTER_SIZE);

        output_->Close();
        total_bytes_written_ = MILVUS_V3_MAGIC_SIZE + current_offset_ +
                               dir_str.size() + MILVUS_V3_FOOTER_SIZE;

        state_ = State::Finished;
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

}  // namespace milvus::storage
