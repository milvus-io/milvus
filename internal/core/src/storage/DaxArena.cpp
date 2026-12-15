// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

#include "storage/DaxArena.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/sysmacros.h>
#endif

#include "common/EasyAssert.h"

namespace milvus::storage {

std::shared_ptr<DaxArena>
DaxArena::Open(const std::string& device_path) {
#ifndef __linux__
    ThrowInfo(Unsupported, "Device DAX requires Linux");
#else
    if (!std::filesystem::path(device_path).is_absolute()) {
        ThrowInfo(ConfigInvalid, "DAX devicePath must be an absolute path");
    }
    auto arena = std::shared_ptr<DaxArena>(new DaxArena());
    arena->device_fd_ = open(device_path.c_str(), O_RDWR | O_CLOEXEC);
    if (arena->device_fd_ < 0) {
        ThrowInfo(FileOpenFailed,
                  "cannot open DAX device {}: {}",
                  device_path,
                  strerror(errno));
    }
    struct stat st {};
    if (fstat(arena->device_fd_, &st) != 0) {
        ThrowInfo(
            FileReadFailed, "cannot stat DAX device: {}", strerror(errno));
    }
    if (!S_ISCHR(st.st_mode)) {
        ThrowInfo(ConfigInvalid, "DAX devicePath must name a character device");
    }

    const auto identity = std::to_string(major(st.st_rdev)) + ":" +
                          std::to_string(minor(st.st_rdev));
    const auto sysfs = std::filesystem::path("/sys/dev/char") / identity;
    std::error_code ec;
    if (std::filesystem::canonical(sysfs / "subsystem", ec) !=
            std::filesystem::path("/sys/bus/dax") ||
        ec) {
        ThrowInfo(ConfigInvalid, "{} is not a Device DAX device", device_path);
    }
    const auto read_attribute = [&](const char* name) {
        uint64_t value = 0;
        std::ifstream input(sysfs / name);
        if (!(input >> value) || value == 0) {
            ThrowInfo(
                FileReadFailed, "cannot read DAX {} for {}", name, identity);
        }
        return value;
    };
    const auto device_size = read_attribute("size");
    const auto alignment = read_attribute("align");
    if (alignment < kChunkAlignment || (alignment & (alignment - 1)) != 0 ||
        device_size % alignment != 0 ||
        device_size > std::numeric_limits<size_t>::max()) {
        ThrowInfo(ConfigInvalid,
                  "invalid DAX capacity/alignment: device={}, align={}",
                  device_size,
                  alignment);
    }

    // Container device nodes need not have the same inode. Coordinate on a
    // host-shared regular file keyed by device identity instead. Never unlink
    // this file: replacing its inode would let a second owner acquire a lock.
    // Do not fall back to another directory: owners could acquire separate locks.
    constexpr auto lock_dir = "/run/milvus/dax";
    std::filesystem::create_directories(lock_dir, ec);
    if (ec) {
        ThrowInfo(FileOpenFailed,
                  "cannot create DAX lock directory {}: {}",
                  lock_dir,
                  ec.message());
    }
    const auto lock_path =
        std::filesystem::path(lock_dir) / (identity + ".lock");
    arena->lock_fd_ = open(
        lock_path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (arena->lock_fd_ < 0 || flock(arena->lock_fd_, LOCK_EX | LOCK_NB) != 0) {
        ThrowInfo(FileOpenFailed,
                  "cannot acquire DAX device lock {}: {}",
                  lock_path.string(),
                  strerror(errno));
    }
    arena->capacity_ = static_cast<size_t>(device_size);
    void* mapping = mmap(nullptr,
                         arena->capacity_,
                         PROT_READ | PROT_WRITE,
                         MAP_SHARED,
                         arena->device_fd_,
                         0);
    if (mapping == MAP_FAILED) {
        ThrowInfo(MmapError,
                  "cannot map DAX device {} ({} bytes): {}",
                  device_path,
                  arena->capacity_,
                  strerror(errno));
    }
    arena->data_ = static_cast<char*>(mapping);
    arena->ranges_.push_back({0, arena->capacity_, false});
    return arena;
#endif
}

DaxArena::~DaxArena() {
    if (data_ != nullptr) {
        munmap(data_, capacity_);
    }
    if (device_fd_ >= 0) {
        close(device_fd_);
    }
    if (lock_fd_ >= 0) {
        close(lock_fd_);
    }
}

std::shared_ptr<DaxAllocation>
DaxArena::Allocate(size_t bytes) {
    if (bytes > std::numeric_limits<size_t>::max() - (kChunkAlignment - 1)) {
        ThrowInfo(
            InsufficientResource, "DAX allocation size overflow: {}", bytes);
    }
    const auto size =
        std::max(kChunkAlignment,
                 (bytes + kChunkAlignment - 1) & ~(kChunkAlignment - 1));
    std::lock_guard<std::mutex> lock(mutex_);
    if (size <= capacity_ - reserved_bytes_) {
        for (auto it = ranges_.begin(); it != ranges_.end(); ++it) {
            if (it->used || it->size < size) {
                continue;
            }
            // Allocate all metadata before changing ownership. An exception
            // leaves the free range intact and the uncommitted owner inert.
            auto allocation = std::shared_ptr<DaxAllocation>(
                new DaxAllocation(shared_from_this(), it));
            if (it->size > size) {
                ranges_.insert(std::next(it),
                               {it->offset + size, it->size - size, false});
            }
            it->size = size;
            it->used = true;
            reserved_bytes_ += size;
            allocation->committed_ = true;
            return allocation;
        }
    }
    size_t largest_free = 0;
    for (const auto& range : ranges_) {
        if (!range.used) {
            largest_free = std::max(largest_free, range.size);
        }
    }
    ThrowInfo(InsufficientResource,
              "DAX allocation failed ({}): requested={}, aligned={}, "
              "reserved={}, capacity={}, available={}, largest_free={}",
              size > capacity_ ? "request exceeds device capacity"
                               : "capacity exhausted or fragmented",
              bytes,
              size,
              reserved_bytes_,
              capacity_,
              capacity_ - reserved_bytes_,
              largest_free);
}

void
DaxArena::Release(Ranges::iterator range) noexcept {
    std::lock_guard<std::mutex> lock(mutex_);
    reserved_bytes_ -= range->size;
    range->used = false;
    auto next = std::next(range);
    if (next != ranges_.end() && !next->used) {
        range->size += next->size;
        ranges_.erase(next);
    }
    if (range != ranges_.begin()) {
        auto previous = std::prev(range);
        if (!previous->used) {
            previous->size += range->size;
            ranges_.erase(range);
        }
    }
}

size_t
DaxArena::ReservedBytes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return reserved_bytes_;
}

DaxAllocation::~DaxAllocation() {
    if (committed_) {
        arena_->Release(range_);
    }
}

}  // namespace milvus::storage
