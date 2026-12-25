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
#include <cstdint>
#include <cstring>

#include "folly/coro/BlockingWait.h"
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
        token, file_writer_->WriteChunkAsync(*plan_));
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
