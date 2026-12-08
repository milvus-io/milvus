// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "storage/entry_reader.h"

#include <algorithm>
#include <utility>
#include "base/context.h"
#include "filemanager/InputStream.h"
#include "folly/hash/Checksum.h"
#include "folly/coro/WithCancellation.h"

namespace avocet::detail {
namespace {
// A completed source request must advance without exceeding its destination.
void
ValidateProgress(size_t read, size_t requested) {
    if (read > requested)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet input stream overreported a read");
    if (read == 0)
        throw milvus::SegcoreError(milvus::FileReadFailed,
                                   "Avocet input stream made no progress");
}
}  // namespace

EntryReader::EntryReader(EntrySource source) : source_(std::move(source)) {
    if (!source_.input) {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet entry source has no input stream");
    }

    const auto size = source_.input->Size();
    if (source_.offset > size || source_.length > size - source_.offset) {
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet entry lies outside its source stream");
    }
}

uint64_t
EntryReader::Size() const noexcept {
    return source_.length;
}

void
EntryReader::ReadAt(uint64_t offset,
                    std::span<uint8_t> output,
                    milvus::OpContext* context,
                    size_t max_read_bytes) const {
    ValidateRead(offset, output.size(), max_read_bytes);

    while (!output.empty()) {
        CheckCancelled(context);
        const auto requested = std::min(output.size(), max_read_bytes);
        const auto read = source_.input->ReadAt(
            output.data(), source_.offset + offset, requested);
        ValidateProgress(read, requested);
        output = output.subspan(read);
        offset += read;
    }
    CheckCancelled(context);
}

// Reject invalid ranges before either IO path can access the source.
void
EntryReader::ValidateRead(uint64_t offset,
                          size_t size,
                          size_t max_read_bytes) const {
    if (offset > source_.length || size > source_.length - offset) {
        throw milvus::SegcoreError(milvus::DataFormatBroken,
                                   "Avocet read lies outside its entry");
    }
    if (max_read_bytes == 0)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet source read limit must be positive");
}

folly::coro::Task<void>
EntryReader::ReadAtAsync(uint64_t offset,
                         std::span<uint8_t> output,
                         milvus::OpContext* context,
                         size_t max_read_bytes) const {
    ValidateRead(offset, output.size(), max_read_bytes);
    const auto token = co_await folly::coro::co_current_cancellation_token;
    const auto check_cancelled = [&] {
        CheckCancelled(context);
        if (token.isCancellationRequested())
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "Avocet operation cancelled");
    };

    while (!output.empty()) {
        check_cancelled();
        const auto requested = std::min(output.size(), max_read_bytes);

        // A cancelled waiter must not release a destination still used by IO.
        const auto read = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{},
            source_.input->ReadAtAsync(
                output.data(), source_.offset + offset, requested));
        ValidateProgress(read, requested);
        output = output.subspan(read);
        offset += read;
    }

    check_cancelled();
}

void
EntryReader::Verify(std::span<const uint8_t> bytes) const {
    if (bytes.size() != source_.length) {
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet whole-entry checksum requires all entry bytes");
    }
    VerifyWholeChecksum(bytes.size(),
                        ~folly::crc32c(bytes.data(), bytes.size()));
}

void
EntryReader::VerifyWholeChecksum(uint64_t processed_bytes, uint32_t crc) const {
    if (processed_bytes != source_.length) {
        throw milvus::SegcoreError(
            milvus::DataFormatBroken,
            "Avocet whole-entry checksum requires all entry bytes");
    }
    if (crc != source_.crc32c) {
        throw milvus::SegcoreError(milvus::DataFormatBroken,
                                   "Avocet entry CRC-32C mismatch");
    }
}
}  // namespace avocet::detail
