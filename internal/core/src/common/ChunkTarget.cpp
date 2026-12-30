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
#include "common/EasyAssert.h"

#include "storage/MmapManager.h"

namespace milvus {
MmapChunkTarget::MmapChunkTarget(std::string file_path,
                                 bool populate,
                                 size_t cap,
                                 storage::io::Priority io_prio)
    : file_path_(std::move(file_path)), cap_(cap), populate_(populate) {
    file_writer_ = std::make_unique<storage::FileWriter>(file_path_, io_prio);
    if (storage::MmapManager::GetInstance().IsWritebackEnabled()) {
        file_writer_->SetFdatasyncOnFinish();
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
MmapChunkTarget::flush() {
    if (cap_ > size_) {
        static constexpr size_t kBufSize = 4096;
        char zeros[kBufSize] = {};
        auto remaining = cap_ - size_;
        while (remaining > 0) {
            auto to_write = std::min(remaining, kBufSize);
            file_writer_->Write(zeros, to_write);
            remaining -= to_write;
        }
        size_ = cap_;
    }
    file_writer_->Finish();
}

void
MmapChunkTarget::write(const void* data, size_t size) {
    file_writer_->Write(data, size);
    size_ += size;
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
    return size_;
}
}  // namespace milvus
