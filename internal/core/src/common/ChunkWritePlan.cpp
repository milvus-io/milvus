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
#include <atomic>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <limits>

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
    pieces_.push_back({size_, size, bytes});
    size_ += size;
}

void
ChunkWritePlan::AppendBitmap(const ChunkBitmap& bitmap, size_t bytes) {
    CheckAppend(bytes);
    pieces_.push_back({size_, bytes, &bitmap});
    size_ += bytes;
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

const ChunkWritePlan::Piece*
ChunkWritePlan::FindPiece(size_t offset) const {
    auto piece = std::upper_bound(
        pieces_.begin(),
        pieces_.end(),
        offset,
        [](size_t value, const Piece& p) { return value < p.offset; });
    return &*std::prev(piece);
}

const uint8_t*
ChunkWritePlan::Data(const Piece& piece) const noexcept {
    if (const auto* view = std::get_if<const uint8_t*>(&piece.source))
        return *view;
    if (const auto* offset = std::get_if<size_t>(&piece.source))
        return copied_.data() + *offset;
    return nullptr;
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
        if (const auto* bytes = Data(*piece)) {
            std::memcpy(out, bytes + within, count);
        } else if (const auto* bits = std::get_if<Booleans>(&piece->source)) {
            for (size_t i = 0; i < count; ++i) {
                const auto bit = bits->offset + within + i;
                out[i] = (bits->bits[bit / 8] >> (bit % 8)) & 1;
            }
        } else if (const auto* bitmap =
                       std::get_if<const ChunkBitmap*>(&piece->source)) {
            (*bitmap)->Copy(within, {out, count});
        } else if (const auto* array =
                       std::get_if<const ArrayChunkWriter*>(&piece->source)) {
            (*array)->CopyPayload(within, {out, count});
        } else {
            std::memset(out, 0, count);
        }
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
    const auto capacity = std::min(kBlockBytes, size_);
    const auto aligned_capacity =
        (capacity + storage::FileWriter::ALIGNMENT_MASK) &
        ~storage::FileWriter::ALIGNMENT_MASK;
    auto block_data =
        [&](size_t offset, size_t bytes, Buffer& scratch) -> const void* {
        const auto* piece = FindPiece(offset);
        const auto within = offset - piece->offset;
        if (const auto* data = Data(*piece);
            data && bytes <= piece->size - within &&
            writer.CanWriteWithoutCopy(offset, data + within, bytes)) {
            return data + within;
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
    if (!uring || size_ <= kBlockBytes) {
        Buffer scratch(nullptr, std::free);
        storage::io::WriteRateLimiter::WaitState waits;
        for (size_t offset = 0; offset < size_;) {
            if (token.isCancellationRequested()) {
                ThrowInfo(ErrorCode::FollyCancel, "Chunk plan write cancelled");
            }
            const auto bytes = std::min(kBlockBytes, size_ - offset);
            const auto* data = block_data(offset, bytes, scratch);
            if (uring) {
                co_await writer.WriteAtAsync(
                    offset, data, bytes, token, &waits);
            } else {
                // The finalizer may occupy the only local file worker.
                writer.WriteAt(offset, data, bytes, token, &waits);
            }
            offset += bytes;
        }
    } else {
        // A worker reuses its own buffer only after its previous write drains.
        // The offset only assigns disjoint ranges; the plan is immutable.
        std::atomic<size_t> next{0};
        folly::CancellationSource failure;
        const auto write_token =
            folly::cancellation_token_merge(token, failure.getToken());
        auto worker = [&]() -> folly::coro::Task<void> {
            Buffer scratch(nullptr, std::free);
            storage::io::WriteRateLimiter::WaitState waits;
            try {
                while (!write_token.isCancellationRequested()) {
                    const auto offset =
                        next.fetch_add(kBlockBytes, std::memory_order_relaxed);
                    if (offset >= size_) {
                        co_return;
                    }
                    const auto bytes = std::min(kBlockBytes, size_ - offset);
                    const auto* data = block_data(offset, bytes, scratch);
                    co_await writer.WriteAtAsync(
                        offset, data, bytes, write_token, &waits);
                }
            } catch (...) {
                failure.requestCancellation();
                throw;
            }
        };
        // Drain both workers before releasing borrowed data. Prefer the I/O
        // error over cancellation of the other worker.
        auto [left, right] = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{},
            folly::coro::collectAllTry(worker(), worker()));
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
