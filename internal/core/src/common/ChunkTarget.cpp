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
#include <fcntl.h>
#include <sys/mman.h>
#include <algorithm>
#include <cstdint>
#include <cstring>

#include "File.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "common/EasyAssert.h"

namespace milvus {
void
ChunkTarget::write_zeros(size_t size) {
    static constexpr char zeros[ALIGNED_SIZE] = {};
    while (size != 0) {
        const auto bytes = std::min(size, sizeof(zeros));
        write(zeros, bytes);
        size -= bytes;
    }
}

void
ChunkTarget::write_booleans(const uint8_t* bits, size_t offset, size_t count) {
    for (size_t i = 0; i < count; ++i) {
        const bool value = (bits[(offset + i) / 8] >> ((offset + i) % 8)) & 1;
        write(&value, sizeof(value));
    }
}

MmapChunkTarget::~MmapChunkTarget() {
    if (mapped_data_ != nullptr) {
        munmap(mapped_data_, cap_);
    }
    if (owns_file_ && !file_path_.empty()) {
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
MemChunkTarget::write(const void* data, size_t size) {
    AssertInfo(size + size_ <= cap_, "can not exceed target capacity");
    milvus::fastmem::FastMemcpy(data_ + size_, data, size);
    size_ += size;
}

char*
MemChunkTarget::release() {
    return data_;
}

size_t
MemChunkTarget::tell() {
    return size_;
}

void
MmapChunkTarget::CheckWrite(size_t size) const {
    AssertInfo(plan_.has_value(), "Cannot write a released chunk target");
    AssertInfo(plan_->Size() <= cap_ && size <= cap_ - plan_->Size(),
               "Chunk write exceeds target capacity");
}

void
MmapChunkTarget::flush() {
    CheckWrite(0);
    plan_->AppendZeros(cap_ - plan_->Size());
    folly::coro::blockingWait(folly::coro::co_withCancellation(
        token_, plan_->WriteAsync(*file_writer_)));
    file_writer_->Finish();
    // Release serialization scratch before populating the resulting mmap.
    plan_.reset();
}

void
MmapChunkTarget::write(const void* data, size_t size) {
    CheckWrite(size);
    plan_->AppendCopy(data, size);
}

void
MmapChunkTarget::write_view(const void* data, size_t size) {
    CheckWrite(size);
    plan_->AppendView(data, size);
}

void
MmapChunkTarget::write_array_payload(const ArrayChunkWriter& writer,
                                     size_t size) {
    CheckWrite(size);
    plan_->AppendArrayPayload(writer, size);
}

void
MmapChunkTarget::keep_alive(std::shared_ptr<const void> owner) {
    CheckWrite(0);
    plan_->KeepAlive(std::move(owner));
}

void
MmapChunkTarget::write_zeros(size_t size) {
    CheckWrite(size);
    plan_->AppendZeros(size);
}

void
MmapChunkTarget::write_booleans(const uint8_t* bits,
                                size_t offset,
                                size_t count) {
    CheckWrite(count);
    plan_->AppendBooleans(bits, offset, count);
}

char*
MmapChunkTarget::release() {
    flush();

    auto file = File::Open(file_path_, O_RDWR);
    auto mmap_flag = MAP_SHARED;
    if (populate_) {
        mmap_flag |= MAP_POPULATE;
    }
    auto m = mmap(nullptr, cap_, PROT_READ, mmap_flag, file.Descriptor(), 0);
    if (m == MAP_FAILED) {
        ThrowInfo(ErrorCode::MmapError,
                  "failed to map: {}, map_size={}",
                  strerror(errno),
                  cap_);
    }
    mapped_data_ = static_cast<char*>(m);
    return mapped_data_;
}

void
MmapChunkTarget::TransferOwnership() noexcept {
    mapped_data_ = nullptr;
    owns_file_ = false;
}

size_t
MmapChunkTarget::tell() {
    return plan_ ? plan_->Size() : cap_;
}
}  // namespace milvus
