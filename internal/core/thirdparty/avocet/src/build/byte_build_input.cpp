// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "build/byte_build_input.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include <folly/hash/Checksum.h>

namespace avocet::detail {
size_t
RunByteBuildInput::ReadPositions(std::string_view key,
                                 uint32_t document,
                                 std::span<uint32_t> block,
                                 milvus::OpContext* context) {
    if (!positions_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet position scan is not active");

    for (auto& position : block) {
        const auto value = positions_->Next(context);
        if (!value || value->key != key || value->document != document)
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet temporary position scan disagrees with its document");
        position = value->position;
    }
    return block.size();
}

void
RunByteBuildInput::RecordKey(std::string_view key,
                             const ByteBuildTermStats& stats,
                             milvus::OpContext* context) {
    std::array<uint8_t, 28> header;
    const auto put = [&](size_t offset, uint64_t value, unsigned width) {
        for (unsigned i = 0; i < width; ++i)
            header[offset + i] = uint8_t(value >> (8 * i));
    };

    put(0, stats.records, 8);
    put(8, stats.documents, 8);
    put(16, stats.first_document, 4);
    put(20, stats.last_document, 4);
    put(24, ~folly::crc32c(header.data(), 24), 4);

    keys_.Append(header, context);
    keys_.Append({reinterpret_cast<const uint8_t*>(key.data()), key.size()},
                 context);
}

ByteBuildTermStats
RunByteBuildInput::ReadStats(milvus::OpContext* context) {
    if (key_offset_ > keys_.Size() || keys_.Size() - key_offset_ < 28)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary term statistics are truncated");

    std::array<uint8_t, 28> scratch;
    std::span<const uint8_t> header;
    if (storage_ == KeyStorage::Mapped) {
        header = keys_.Bytes().subspan(key_offset_, scratch.size());
    } else {
        for (size_t copied = 0; copied < scratch.size();) {
            const auto window = ReadWindow(key_offset_ + copied, context);
            const auto count = std::min(window.size(), scratch.size() - copied);
            std::copy_n(window.begin(), count, scratch.begin() + copied);
            copied += count;
        }
        header = scratch;
    }

    if (byte_codec::Read(header, 24, 4) != ~folly::crc32c(header.data(), 24))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary term statistics checksum differs");

    ByteBuildTermStats stats;
    stats.records = byte_codec::Read(header, 0, 8);
    stats.documents = byte_codec::Read(header, 8, 8);
    stats.first_document = byte_codec::Read(header, 16, 4);
    stats.last_document = byte_codec::Read(header, 20, 4);
    if (!stats.documents || stats.documents > stats.records ||
        stats.first_document > stats.last_document ||
        stats.documents >
            uint64_t{stats.last_document} - stats.first_document + 1)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary term statistics have invalid counts");

    key_offset_ += header.size();
    return stats;
}

std::span<const uint8_t>
RunByteBuildInput::ReadWindow(size_t offset, milvus::OpContext* context) {
    if (offset < read_begin_ || offset - read_begin_ >= read_size_) {
        CheckCancelled(context);
        if (read_buffer_.empty())
            read_buffer_.resize(std::min(keys_.Size(), size_t{65536}));

        const auto count = std::min(read_buffer_.size(), keys_.Size() - offset);
        keys_.ReadAt(offset, std::span(read_buffer_).first(count), context);
        read_begin_ = offset;
        read_size_ = count;
    }

    return std::span(read_buffer_)
        .first(read_size_)
        .subspan(offset - read_begin_);
}

std::string_view
RunByteBuildInput::PlanningKey(std::string_view key,
                               milvus::OpContext* context) {
    if (planning_.empty())
        planning_.resize(block_bytes_);
    if (key.size() > planning_.size() - planning_used_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet planning keys exceed block budget");

    const auto start = planning_used_;
    for (size_t offset = 0; offset < key.size();) {
        CheckCancelled(context);
        const auto count = std::min(key.size() - offset, size_t{65536});
        std::copy_n(
            key.data() + offset, count, planning_.data() + planning_used_);
        planning_used_ += count;
        offset += count;
    }
    return {planning_.data() + start, key.size()};
}

void
RunByteBuildInput::BeginEncoding(milvus::OpContext* context) {
    std::vector<char>().swap(planning_);
    CheckCancelled(context);
    if (storage_ == KeyStorage::Mapped)
        keys_.Seal(context);
}

std::string_view
RunByteBuildInput::KeepKey(std::string_view key, milvus::OpContext* context) {
    if (key_offset_ > keys_.Size() || key.size() > keys_.Size() - key_offset_)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary distinct keys are truncated");

    // Buffered mode validates stored keys while preserving the callback-owned view.
    if (storage_ == KeyStorage::Buffered) {
        for (size_t offset = 0; offset < key.size();) {
            const auto window = ReadWindow(key_offset_ + offset, context);
            const auto count = std::min(window.size(), key.size() - offset);
            const std::string_view stored(
                reinterpret_cast<const char*>(window.data()), count);
            if (key.substr(offset, count) != stored)
                ThrowError(
                    milvus::DataFormatBroken,
                    "Avocet temporary distinct key differs from its run");
            offset += count;
        }

        key_offset_ += key.size();
        return key;
    }

    const auto bytes = keys_.Bytes();
    std::string_view stored;
    if (!key.empty())
        stored = {reinterpret_cast<const char*>(bytes.data() + key_offset_),
                  key.size()};

    for (size_t offset = 0; offset < key.size(); offset += 65536) {
        CheckCancelled(context);
        const auto count = std::min(key.size() - offset, size_t{65536});
        if (key.substr(offset, count) != stored.substr(offset, count))
            ThrowError(milvus::DataFormatBroken,
                       "Avocet temporary distinct key differs from its run");
    }

    key_offset_ += key.size();
    return stored;
}

void
RunByteBuildInput::EndEncoding() {
    if (key_offset_ != keys_.Size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary distinct keys contain trailing bytes");
}

RunByteBuildInput::RunByteBuildInput(ByteBuildRuns& runs,
                                     const std::string& directory,
                                     size_t block_bytes,
                                     bool with_positions,
                                     milvus::OpContext* context,
                                     KeyStorage storage)
    : runs_(runs),
      keys_(directory, context),
      block_bytes_(block_bytes),
      with_positions_(with_positions),
      storage_(storage) {
    if (directory.empty())
        ThrowError(
            milvus::UnexpectedError,
            "Avocet streamed byte dictionary requires a payload directory");
}
}  // namespace avocet::detail
