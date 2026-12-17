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

#include "common/ChunkWritePlan.h"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <limits>
#include <type_traits>

#include "common/ChunkWriter.h"
#include "common/EasyAssert.h"
#include "folly/coro/Collect.h"
#include "folly/coro/WithCancellation.h"
#include "storage/FileWriter.h"

namespace milvus {

void
ChunkWritePlan::CheckAppend(size_t size) const {
    AssertInfo(size <= std::numeric_limits<size_t>::max() - size_,
               "Chunk write plan size overflows");
}

void
ChunkWritePlan::AppendCopy(const void* data, size_t size) {
    if (size == 0)
        return;
    CheckAppend(size);
    AssertInfo(data != nullptr, "Cannot copy null chunk data");
    const auto offset = copied_.size();
    const auto* bytes = static_cast<const uint8_t*>(data);
    copied_.insert(copied_.end(), bytes, bytes + size);
    if (!pieces_.empty() &&
        std::holds_alternative<size_t>(pieces_.back().source)) {
        pieces_.back().size += size;
    } else {
        pieces_.push_back({size_, size, offset});
    }
    size_ += size;
}

void
ChunkWritePlan::AppendView(const void* data, size_t size) {
    if (size == 0)
        return;
    CheckAppend(size);
    AssertInfo(data != nullptr, "Cannot borrow null chunk data");
    const auto* bytes = static_cast<const uint8_t*>(data);
    pieces_.push_back({size_, size, std::span(bytes, size)});
    size_ += size;
}

void
ChunkWritePlan::AppendArrayPayload(const ArrayChunkWriter& writer,
                                   size_t size) {
    if (size == 0)
        return;
    CheckAppend(size);
    pieces_.push_back({size_, size, &writer});
    size_ += size;
}

void
ChunkWritePlan::AppendZeros(size_t size) {
    if (size == 0)
        return;
    CheckAppend(size);
    if (!pieces_.empty() &&
        std::holds_alternative<std::monostate>(pieces_.back().source)) {
        pieces_.back().size += size;
    } else {
        pieces_.push_back({size_, size, std::monostate{}});
    }
    size_ += size;
}

void
ChunkWritePlan::AppendBooleans(const uint8_t* bits,
                               size_t bit_offset,
                               size_t count) {
    if (count == 0)
        return;
    CheckAppend(count);
    AssertInfo(bits != nullptr &&
                   count <= std::numeric_limits<size_t>::max() - bit_offset,
               "Invalid chunk boolean range");
    pieces_.push_back({size_, count, Booleans{bits, bit_offset}});
    size_ += count;
}

void
ChunkWritePlan::KeepAlive(std::shared_ptr<const void> owner) {
    owners_.push_back(std::move(owner));
}

void
ChunkWritePlan::CopyTo(size_t offset, void* data, size_t size) const {
    AssertInfo(offset <= size_ && size <= size_ - offset,
               "Chunk plan read exceeds its size");
    if (size == 0)
        return;
    AssertInfo(data != nullptr, "Cannot fill null chunk buffer");
    CopyPieces(FindPiece(offset), offset, data, size);
}

const ChunkWritePlan::Piece*
ChunkWritePlan::FindPiece(size_t offset) const {
    auto piece = std::upper_bound(
        pieces_.begin(),
        pieces_.end(),
        offset,
        [](size_t value, const Piece& p) { return value < p.offset; });
    return &*std::prev(piece);
}

void
ChunkWritePlan::CopyPieces(const Piece* piece,
                           size_t offset,
                           void* data,
                           size_t size) const {
    auto* out = static_cast<uint8_t*>(data);
    while (size != 0) {
        const auto within = offset - piece->offset;
        const auto count = std::min(size, piece->size - within);
        std::visit(
            [&](const auto& source) {
                using T = std::decay_t<decltype(source)>;
                if constexpr (std::is_same_v<T, std::span<const uint8_t>>) {
                    std::memcpy(out, source.data() + within, count);
                } else if constexpr (std::is_same_v<T, size_t>) {
                    std::memcpy(out, copied_.data() + source + within, count);
                } else if constexpr (std::is_same_v<T, std::monostate>) {
                    std::memset(out, 0, count);
                } else if constexpr (std::is_same_v<T,
                                                    const ArrayChunkWriter*>) {
                    source->CopyPayload(within, {out, count});
                } else {
                    for (size_t i = 0; i < count; ++i) {
                        const auto bit = source.offset + within + i;
                        out[i] = (source.bits[bit / 8] >> (bit % 8)) & 1;
                    }
                }
            },
            piece->source);
        out += count;
        offset += count;
        size -= count;
        ++piece;
    }
}

folly::coro::Task<void>
ChunkWritePlan::WriteAsync(storage::PositionedFileWriter& writer) const {
    const auto token = co_await folly::coro::co_current_cancellation_token;
    if (size_ == 0)
        co_return;
    const bool uring = writer.UsingIoUring();
    using Buffer = std::unique_ptr<void, decltype(&std::free)>;
    std::array<Buffer, 2> buffers{Buffer(nullptr, std::free),
                                  Buffer(nullptr, std::free)};
    const auto capacity = std::min(kBlockBytes, size_);
    const auto aligned_capacity =
        (capacity + storage::FileWriter::ALIGNMENT_MASK) &
        ~storage::FileWriter::ALIGNMENT_MASK;
    auto block_data =
        [&](size_t offset, size_t bytes, Buffer& scratch) -> const void* {
        const auto* piece = FindPiece(offset);
        const auto within = offset - piece->offset;
        if (bytes <= piece->size - within) {
            const uint8_t* data = nullptr;
            if (const auto* view =
                    std::get_if<std::span<const uint8_t>>(&piece->source)) {
                data = view->data() + within;
            } else if (const auto* start =
                           std::get_if<size_t>(&piece->source)) {
                data = copied_.data() + *start + within;
            }
            if (data && writer.CanWriteWithoutCopy(offset, data, bytes)) {
                return data;
            }
        }

        if (!scratch) {
            scratch.reset(std::aligned_alloc(
                storage::FileWriter::ALIGNMENT_BYTES, aligned_capacity));
            if (!scratch) {
                ThrowInfo(ErrorCode::MemAllocateFailed,
                          "Failed to allocate chunk write buffer of size {}",
                          aligned_capacity);
            }
        }
        CopyPieces(piece, offset, scratch.get(), bytes);
        return scratch.get();
    };
    // Stop further grants and submissions on either block's failure. The
    // writer still waits for any submitted I/O to complete.
    auto failure = uring && size_ > kBlockBytes
                       ? folly::CancellationSource{}
                       : folly::CancellationSource::invalid();
    const auto write_token =
        folly::cancellation_token_merge(token, failure.getToken());
    auto write = [&](size_t offset,
                     const void* data,
                     size_t bytes) -> folly::coro::Task<void> {
        try {
            co_await writer.WriteAtAsync(offset, data, bytes, write_token);
        } catch (...) {
            failure.requestCancellation();
            throw;
        }
    };
    for (size_t offset = 0; offset < size_;) {
        if (token.isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel, "Chunk plan write cancelled");
        }
        const auto bytes = std::min(kBlockBytes, size_ - offset);
        const auto* data = block_data(offset, bytes, buffers[0]);
        if (!uring) {
            writer.WriteAt(offset, data, bytes, token);
            offset += bytes;
            continue;
        }
        if (bytes == size_ - offset) {
            co_await writer.WriteAtAsync(offset, data, bytes, token);
            break;
        }
        auto first = write(offset, data, bytes);
        offset += bytes;
        const auto tail = std::min(kBlockBytes, size_ - offset);
        auto second = write(offset, block_data(offset, tail, buffers[1]), tail);
        offset += tail;
        // Drain both before reusing either buffer. A real error wins over cancellation.
        auto [left, right] = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{},
            folly::coro::collectAllTry(std::move(first), std::move(second)));
        if (left.hasException()) {
            const auto* error = left.exception().get_exception<SegcoreError>();
            if (!error || error->get_error_code() != ErrorCode::FollyCancel)
                left.throwIfFailed();
        }
        right.throwIfFailed();
        left.throwIfFailed();
    }
    if (token.isCancellationRequested()) {
        ThrowInfo(ErrorCode::FollyCancel, "Chunk plan write cancelled");
    }
}

}  // namespace milvus
