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

#include <common/ChunkTarget.h>
#include "common/FastMem.h"
#include <sys/mman.h>
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <span>

#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/WithCancellation.h"
#include "common/EasyAssert.h"

namespace milvus {
void
ChunkTarget::WriteZeros(size_t size) {
    static constexpr char zeros[ALIGNED_SIZE] = {};
    while (size != 0) {
        const auto bytes = std::min(size, sizeof(zeros));
        WriteView(zeros, bytes);
        size -= bytes;
    }
}

void
ChunkTarget::WriteBooleans(const uint8_t* bits, size_t offset, size_t count) {
    for (size_t i = 0; i < count; ++i) {
        const bool value = (bits[(offset + i) / 8] >> ((offset + i) % 8)) & 1;
        WriteView(&value, sizeof(value));
    }
}

namespace {
storage::FileWriterOptions
ChunkFileOptions(storage::io::Priority priority,
                 MmapChunkWritebackMode writeback_mode,
                 const ChunkWriteContext& context) {
    return {.priority = priority,
            .backend = context.writes ? context.writes->backend
                                      : storage::AsyncFileIO::GetBackend(),
            .order = context.writes ? std::optional{context.writes->order}
                                    : std::nullopt,
            .fdatasync_on_finish =
                writeback_mode == MmapChunkWritebackMode::FdatasyncOnFinish};
}
}  // namespace

MmapChunkTarget::MmapChunkTarget(std::string file_path,
                                 bool populate,
                                 size_t cap,
                                 storage::io::Priority io_prio,
                                 MmapChunkWritebackMode writeback_mode,
                                 const ChunkWriteContext& context)
    : MmapChunkTarget(std::move(file_path), populate, cap, context.token) {
    if (token_.isCancellationRequested()) {
        ThrowInfo(
            ErrorCode::FollyCancel, "Chunk open cancelled: {}", file_path_);
    }
    file_writer_ = storage::PositionedFileWriter::Open(
        file_path_, cap_, ChunkFileOptions(io_prio, writeback_mode, context));
}

folly::coro::Task<std::shared_ptr<MmapChunkTarget>>
MmapChunkTarget::CreateAsync(std::string file_path,
                             bool populate,
                             size_t cap,
                             storage::io::Priority io_prio,
                             MmapChunkWritebackMode writeback_mode,
                             ChunkWriteContext context) {
    auto target = std::shared_ptr<MmapChunkTarget>(new MmapChunkTarget(
        std::move(file_path), populate, cap, std::move(context.token)));
    const auto token = folly::cancellation_token_merge(
        target->token_, co_await folly::coro::co_current_cancellation_token);
    target->file_writer_ = co_await folly::coro::co_withCancellation(
        token,
        storage::PositionedFileWriter::OpenInlineAsync(
            target->file_path_,
            cap,
            ChunkFileOptions(io_prio, writeback_mode, context)));
    co_return target;
}

MmapChunkTarget::~MmapChunkTarget() {
    if (mapped_data_ != nullptr) {
        munmap(mapped_data_, cap_);
    }
    if (file_writer_ && !file_path_.empty()) {
        unlink(file_path_.c_str());
    }
}

MemChunkTarget::~MemChunkTarget() {
    if (data_ != nullptr) {
        munmap(data_, cap_);
    }
}

void
MemChunkTarget::TransferOwnership() noexcept {
    data_ = nullptr;
}

void
MemChunkTarget::WriteView(const void* data, size_t size) {
    AssertInfo(size + size_ <= cap_, "can not exceed target capacity");
    milvus::fastmem::FastMemcpy(data_ + size_, data, size);
    size_ += size;
}

char*
MemChunkTarget::Release() {
    return data_;
}

size_t
MemChunkTarget::Tell() {
    return size_;
}

void
MmapChunkTarget::CheckWrite(size_t size) const {
    AssertInfo(plan_.has_value(), "Cannot write a released chunk target");
    AssertInfo(plan_->Size() <= cap_ && size <= cap_ - plan_->Size(),
               "Chunk write exceeds target capacity");
}

void
MmapChunkTarget::WriteView(const void* data, size_t size) {
    CheckWrite(size);
    plan_->AppendView(data, size);
}

void
MmapChunkTarget::WriteArrayPayload(const ArrayChunkWriter& writer,
                                   size_t size) {
    CheckWrite(size);
    plan_->AppendArrayPayload(writer, size);
}

void
MmapChunkTarget::KeepAlive(std::shared_ptr<const void> owner) {
    CheckWrite(0);
    plan_->KeepAlive(std::move(owner));
}

void
MmapChunkTarget::WriteZeros(size_t size) {
    CheckWrite(size);
    plan_->AppendZeros(size);
}

void
MmapChunkTarget::WriteBooleans(const uint8_t* bits,
                               size_t offset,
                               size_t count) {
    CheckWrite(count);
    plan_->AppendBooleans(bits, offset, count);
}

folly::coro::Task<void>
MmapChunkTarget::WriteChunkAsync(storage::PositionedFileWriter& writer,
                                 const ChunkWritePlan& plan) {
    using WriteBatch = storage::PositionedFileWriter::WriteBatch;
    constexpr auto block_size = ChunkWritePlan::kBlockBytes;
    static_assert(block_size % storage::FileWriterConfig::ALIGNMENT_BYTES == 0);
    const auto size = plan.Size();
    writer.ValidateFullWrite(size);
    const auto token = co_await folly::coro::co_current_cancellation_token;
    auto prepare_block = [&](size_t offset,
                             WriteBatch& batch) -> std::span<const uint8_t> {
        const auto bytes = std::min(block_size, size - offset);
        if (const auto* data = plan.ContiguousData(offset, bytes))
            return {data, bytes};
        auto block = batch.Buffer(bytes);
        plan.CopyTo(offset, block);
        return block;
    };
    const bool uring = writer.UsingIoUring();
    if (!uring || size <= block_size) {
        WriteBatch batch(writer);
        for (size_t offset = 0; offset < size;) {
            if (token.isCancellationRequested()) {
                ThrowInfo(ErrorCode::FollyCancel, "Chunk plan write cancelled");
            }
            const auto block = prepare_block(offset, batch);
            if (uring)
                co_await batch.WriteAtAsync(offset, block, token);
            else
                batch.WriteAtInline(offset, block, token);
            offset += block.size();
        }
    } else {
        // A worker reuses its own buffer only after its previous write drains.
        // The offset only assigns disjoint ranges; the plan is immutable.
        std::atomic<size_t> next{0};
        folly::CancellationSource failure;
        const auto write_token =
            folly::cancellation_token_merge(token, failure.getToken());
        auto worker = [&]() -> folly::coro::Task<void> {
            WriteBatch batch(writer);
            try {
                while (!write_token.isCancellationRequested()) {
                    const auto offset =
                        next.fetch_add(block_size, std::memory_order_relaxed);
                    if (offset >= size) {
                        co_return;
                    }
                    co_await batch.WriteAtAsync(
                        offset, prepare_block(offset, batch), write_token);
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

char*
MmapChunkTarget::Release() {
    return folly::coro::blockingWait(ReleaseAsync());
}

folly::coro::Task<char*>
MmapChunkTarget::ReleaseAsync() {
    CheckWrite(0);
    plan_->AppendZeros(cap_ - plan_->Size());
    const auto token = folly::cancellation_token_merge(
        token_, co_await folly::coro::co_current_cancellation_token);
    co_await folly::coro::co_withCancellation(
        token, WriteChunkAsync(*file_writer_, *plan_));
    // Release serialization scratch before populating the resulting mmap.
    plan_.reset();

    mapped_data_ = co_await folly::coro::co_withCancellation(
        token, file_writer_->FinishAndMapAsync(populate_));
    co_return mapped_data_;
}

void
MmapChunkTarget::TransferOwnership() noexcept {
    mapped_data_ = nullptr;
    file_writer_.reset();
}

size_t
MmapChunkTarget::Tell() {
    return plan_ ? plan_->Size() : cap_;
}
}  // namespace milvus
