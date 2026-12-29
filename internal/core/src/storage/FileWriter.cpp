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

#include <cassert>
#include <cstdlib>
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <utility>

#include "common/FastMem.h"
#include "folly/ScopeGuard.h"
#include "storage/FileWriter.h"

namespace milvus::storage {
namespace {

bool
PWriteAll(int fd, const void* data, size_t nbyte, size_t file_offset) {
    const char* src = static_cast<const char*>(data);
    size_t left = nbyte;

    while (left != 0) {
        ssize_t done = pwrite(fd, src, left, file_offset);
        if (done < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (done == 0) {
            errno = EIO;
            return false;
        }
        left -= done;
        file_offset += done;
        src += done;
    }

    return true;
}

void
PositionedWriteWithRateLimit(int fd,
                             const std::string& filename,
                             io::WriteRateLimiter& rate_limiter,
                             io::Priority priority,
                             size_t alignment_bytes,
                             const void* data,
                             size_t nbyte,
                             size_t file_offset) {
    size_t bytes_to_write = nbyte;
    int32_t empty_loops = 0;
    int64_t total_wait_us = 0;
    while (bytes_to_write != 0) {
        auto allowed_bytes =
            rate_limiter.Acquire(bytes_to_write, alignment_bytes, priority);
        if (allowed_bytes == 0) {
            ++empty_loops;
            if (empty_loops > FileWriter::MAX_EMPTY_LOOPS ||
                total_wait_us > FileWriter::MAX_WAIT_US) {
                allowed_bytes = rate_limiter.TryAdvance(
                    bytes_to_write, alignment_bytes, priority);
                empty_loops = 0;
                total_wait_us = 0;
                if (!allowed_bytes)
                    continue;
            } else {
                int64_t wait_us = (1 << (empty_loops / 10)) *
                                  rate_limiter.GetRateLimitPeriod();
                std::this_thread::sleep_for(std::chrono::microseconds(wait_us));
                total_wait_us += wait_us;
                continue;
            }
        }
        if (!PWriteAll(fd, data, allowed_bytes, file_offset)) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Failed to write to file: {}, error: {}",
                      filename,
                      strerror(errno));
        }
        file_offset += allowed_bytes;
        bytes_to_write -= allowed_bytes;
        data = static_cast<const char*>(data) + allowed_bytes;
    }
}

size_t
RoundUpToAlignment(size_t size) {
    return (size + FileWriter::ALIGNMENT_MASK) & ~FileWriter::ALIGNMENT_MASK;
}

}  // namespace

size_t
io::WriteRateLimiter::TryAdvance(size_t bytes,
                                 size_t alignment,
                                 Priority priority) {
    std::lock_guard lock(mutex_);
    const auto ratio = priority_ratio_[static_cast<int>(priority)].load(
        std::memory_order_relaxed);
    if (ratio <= 0)
        return bytes;
    if (advance_bytes_ != 0)
        return 0;
    // Borrow at most one refill, or one aligned block if a refill is smaller.
    const size_t refill = refill_bytes_per_period_;
    const auto limit =
        std::max(alignment, refill > bytes / ratio ? bytes : refill * ratio);
    const auto grant = std::min(bytes, limit) / alignment * alignment;
    const auto charge = grant / ratio + (grant % ratio != 0);
    const auto paid = std::min(available_bytes_, charge);
    available_bytes_ -= paid;
    advance_bytes_ = charge - paid;
    return grant;
}

FileWriter::FileWriter(std::string filename,
                       io::Priority priority,
                       std::optional<size_t> reserved_buffer_size)
    : filename_(std::move(filename)),
      priority_(priority),
      rate_limiter_(io::WriteRateLimiter::GetInstance()) {
    // Capture both settings before allocating or opening the file.
    size_t buf_size;
    {
        std::lock_guard lock(config_mutex_);
        use_direct_io_ =
            priority_ != io::Priority::HIGH && mode_ == WriteMode::DIRECT;
        // Admission charges the same buffer size for every writer priority.
        buf_size = reserved_buffer_size.value_or(buffer_size_);
    }
    AssertInfo(
        buf_size != 0 && (buf_size % ALIGNMENT_BYTES) == 0,
        "Buffer size must be greater than 0 and aligned to the alignment "
        "size, buf_size: {}, alignment size: {}",
        buf_size,
        ALIGNMENT_BYTES);
    capacity_ = buf_size;
    aligned_buf_ = aligned_alloc(ALIGNMENT_BYTES, capacity_);
    if (aligned_buf_ == nullptr) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "Failed to allocate aligned buffer of size {}",
                  capacity_);
    }

    auto open_flags = O_CREAT | O_RDWR | O_TRUNC;
    if (use_direct_io_) {
#ifndef __APPLE__
        open_flags |= O_DIRECT;
#endif
    }

    fd_ = open(filename_.c_str(), open_flags, S_IRUSR | S_IWUSR);
    if (fd_ == -1) {
        Cleanup();
        ThrowInfo(ErrorCode::FileCreateFailed,
                  "Failed to open file: {}, error: {}",
                  filename_,
                  strerror(errno));
    }

#ifdef __APPLE__
    if (use_direct_io_) {
        auto ret = fcntl(fd_, F_NOCACHE, 1);
        if (ret == -1) {
            Cleanup();
            ThrowInfo(ErrorCode::FileCreateFailed,
                      "Failed to set F_NOCACHE on file: {}, error: {}",
                      filename_,
                      strerror(errno));
        }
    }
#endif
}

FileWriter::~FileWriter() {
    Cleanup();
}

void
FileWriter::SetFdatasyncOnFinish() {
    fdatasync_on_finish_ = true;
}

void
FileWriter::Cleanup() noexcept {
    if (fd_ != -1) {
        close(fd_);
        fd_ = -1;
    }
    if (aligned_buf_ != nullptr) {
        free(aligned_buf_);
        aligned_buf_ = nullptr;
    }
}

bool
FileWriter::PositionedWrite(const void* data,
                            size_t nbyte,
                            size_t file_offset) {
    return PWriteAll(fd_, data, nbyte, file_offset);
}

void
FileWriter::PositionedWriteWithCheck(const void* data,
                                     size_t nbyte,
                                     size_t file_offset) {
    size_t alignment_bytes = use_direct_io_ ? ALIGNMENT_BYTES : 1;
    try {
        PositionedWriteWithRateLimit(fd_,
                                     filename_,
                                     rate_limiter_,
                                     priority_,
                                     alignment_bytes,
                                     data,
                                     nbyte,
                                     file_offset);
    } catch (...) {
        write_failed_ = true;
        Cleanup();
        throw;
    }
}

void
FileWriter::SyncFileData() {
    int ret;
    do {
        if (sync_file_data_hook_for_test_) {
            ret = sync_file_data_hook_for_test_();
        } else {
#ifdef __APPLE__
            ret = fsync(fd_);
#else
            ret = fdatasync(fd_);
#endif
        }
    } while (ret == -1 && errno == EINTR);
    if (ret != 0) {
        auto saved_errno = errno;
        write_failed_ = true;
        Cleanup();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to sync file data: {}, error: {}",
                  filename_,
                  strerror(saved_errno));
    }
}

void
FileWriter::WriteInternal(const void* data, size_t nbyte) {
    const char* src = static_cast<const char*>(data);
    size_t left_size = nbyte;

    // we should fill and handle the cached aligned buffer first
    if (offset_ != 0) {
        size_t cpy_size = capacity_ - offset_;
        milvus::fastmem::FastMemcpy(
            static_cast<char*>(aligned_buf_) + offset_, src, cpy_size);
        PositionedWriteWithCheck(aligned_buf_, capacity_, file_size_);
        file_size_ += capacity_;
        left_size -= cpy_size;
        src += cpy_size;
        offset_ = 0;
    }

    // if the left data is aligned, we can just write it to the file and only save
    // the tail to the aligned buffer it will save the time of memcpy
    if (reinterpret_cast<uintptr_t>(src) % ALIGNMENT_BYTES == 0) {
        size_t aligned_left_size = left_size & ~ALIGNMENT_MASK;
        left_size -= aligned_left_size;
        while (aligned_left_size != 0) {
            size_t bytes_written = std::min(aligned_left_size, capacity_);
            PositionedWriteWithCheck(src, bytes_written, file_size_);
            file_size_ += bytes_written;
            aligned_left_size -= bytes_written;
            src += bytes_written;
        }
    }

    // finally, handle the left unaligned data by the aligned buffer
    while (left_size >= capacity_) {
        size_t copy_size = capacity_ - offset_;
        milvus::fastmem::FastMemcpy(
            static_cast<char*>(aligned_buf_) + offset_, src, copy_size);
        PositionedWriteWithCheck(aligned_buf_, capacity_, file_size_);
        file_size_ += capacity_;
        offset_ = 0;
        left_size -= copy_size;
        src += copy_size;
    }

    // save the tail to the aligned buffer
    if (left_size > 0) {
        milvus::fastmem::FastMemcpy(
            static_cast<char*>(aligned_buf_) + offset_, src, left_size);
        offset_ += left_size;
        src += left_size;
    }

    assert(src == static_cast<const char*>(data) + nbyte);
}

void
FileWriter::Write(const void* data, size_t nbyte) {
    // a failed write (or a finished writer) has closed the file and freed
    // aligned_buf_ but keeps capacity_/offset_, so the fast path below would
    // copy into freed memory
    AssertInfo(fd_ != -1, "File is not open: {}", filename_);

    // if the data can fit in the aligned buffer, we can just copy it to the
    // aligned buffer
    if (nbyte <= capacity_ - offset_) {
        const char* src = static_cast<const char*>(data);
        milvus::fastmem::FastMemcpy(
            static_cast<char*>(aligned_buf_) + offset_, src, nbyte);
        offset_ += nbyte;
        return;
    }

    WriteInternal(data, nbyte);
}

void
FileWriter::FlushWithDirectIO() {
    size_t nearest_aligned_offset =
        (offset_ + ALIGNMENT_MASK) & ~ALIGNMENT_MASK;
    memset(static_cast<char*>(aligned_buf_) + offset_,
           0,
           nearest_aligned_offset - offset_);
    PositionedWriteWithCheck(aligned_buf_, nearest_aligned_offset, file_size_);
    file_size_ += offset_;
    // truncate the file to the actual size since the file written by the aligned
    // buffer may be larger than the actual size
    if (ftruncate(fd_, file_size_) != 0) {
        write_failed_ = true;
        Cleanup();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to truncate file: {}, error: {}",
                  filename_,
                  strerror(errno));
    }
    offset_ = 0;
}

void
FileWriter::FlushWithBufferedIO() {
    if (offset_ == 0) {
        return;
    }
    PositionedWriteWithCheck(aligned_buf_, offset_, file_size_);
    file_size_ += offset_;
    offset_ = 0;
}

size_t
FileWriter::Finish() {
    // after a failed write the data is lost, so neither flushing the buffered
    // tail nor returning file_size_ as the finished size is valid. A writer
    // whose close failed is still allowed through: its data was written and
    // Finish() stays idempotent for it.
    AssertInfo(!write_failed_,
               "Cannot finish file {}: an earlier write to it failed",
               filename_);

    const bool needs_finish_io =
        offset_ != 0 ||
        (fdatasync_on_finish_ && !use_direct_io_ && file_size_ != 0);
    if (needs_finish_io) {
        if (offset_ != 0) {
            if (use_direct_io_) {
                FlushWithDirectIO();
            } else {
                FlushWithBufferedIO();
            }
        }
        if (fdatasync_on_finish_ && !use_direct_io_) {
            SyncFileData();
        }
    }

    // Detach before closing: even a failed close must not be retried by cleanup.
    const auto fd = std::exchange(fd_, -1);
    if (fd != -1 && close(fd) != 0) {
        const auto saved_errno = errno;
        Cleanup();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to close file: {}, error: {}",
                  filename_,
                  strerror(saved_errno));
    }

    // clean up the file writer
    Cleanup();

    // return the file size
    return file_size_;
}

PositionedFileWriter::PositionedFileWriter(
    std::string filename,
    size_t file_size,
    io::Priority priority,
    std::optional<FileWriter::WriteMode> mode)
    : filename_(std::move(filename)),
      file_size_(file_size),
      mode_(mode.value_or(priority == io::Priority::HIGH
                              ? FileWriter::WriteMode::BUFFERED
                              : FileWriter::GetMode())),
      use_direct_io_(mode_ == FileWriter::WriteMode::DIRECT),
      priority_(priority),
      rate_limiter_(io::WriteRateLimiter::GetInstance()) {
    auto open_flags = O_CREAT | O_RDWR | O_TRUNC;
    if (use_direct_io_) {
#ifndef __APPLE__
        open_flags |= O_DIRECT;
#endif
    }

    fd_ = open(filename_.c_str(), open_flags, S_IRUSR | S_IWUSR);
    if (fd_ == -1) {
        ThrowInfo(ErrorCode::FileCreateFailed,
                  "Failed to open file: {}, error: {}",
                  filename_,
                  strerror(errno));
    }

#ifdef __APPLE__
    if (use_direct_io_) {
        auto ret = fcntl(fd_, F_NOCACHE, 1);
        if (ret == -1) {
            Cleanup();
            ThrowInfo(ErrorCode::FileCreateFailed,
                      "Failed to set F_NOCACHE on file: {}, error: {}",
                      filename_,
                      strerror(errno));
        }
    }
#endif
}

PositionedFileWriter::~PositionedFileWriter() {
    Cleanup();
}

void
PositionedFileWriter::Cleanup() noexcept {
    if (fd_ != -1) {
        close(fd_);
        fd_ = -1;
    }
}

void
PositionedFileWriter::WriteBufferedAt(size_t file_offset,
                                      const void* data,
                                      size_t size) {
    PositionedWriteWithRateLimit(
        fd_, filename_, rate_limiter_, priority_, 1, data, size, file_offset);
}

void
PositionedFileWriter::WriteDirectAlignedAt(size_t file_offset,
                                           const void* data,
                                           size_t size) {
    AssertInfo((file_offset & FileWriter::ALIGNMENT_MASK) == 0,
               "Direct positioned write offset must be {}-byte aligned, got {}",
               FileWriter::ALIGNMENT_BYTES,
               file_offset);

    auto end_offset = file_offset + size;
    bool is_tail = end_offset == file_size_;
    bool aligned_size = (size & FileWriter::ALIGNMENT_MASK) == 0;
    AssertInfo(aligned_size || is_tail,
               "Direct positioned write size must be {}-byte aligned unless "
               "it is the file tail: offset {}, size {}, file size {}",
               FileWriter::ALIGNMENT_BYTES,
               file_offset,
               size,
               file_size_);

    auto write_size = aligned_size ? size : RoundUpToAlignment(size);
    bool aligned_data =
        (reinterpret_cast<uintptr_t>(data) & FileWriter::ALIGNMENT_MASK) == 0;
    if (aligned_data && write_size == size) {
        PositionedWriteWithRateLimit(fd_,
                                     filename_,
                                     rate_limiter_,
                                     priority_,
                                     FileWriter::ALIGNMENT_BYTES,
                                     data,
                                     size,
                                     file_offset);
        return;
    }

    void* aligned_data_ptr =
        aligned_alloc(FileWriter::ALIGNMENT_BYTES, write_size);
    if (!(aligned_data_ptr != nullptr)) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "Failed to allocate aligned write buffer of size {}",
                  write_size);
    }
    auto free_aligned_data =
        folly::makeGuard([aligned_data_ptr]() { free(aligned_data_ptr); });

    memcpy(aligned_data_ptr, data, size);
    if (write_size > size) {
        memset(
            static_cast<char*>(aligned_data_ptr) + size, 0, write_size - size);
    }
    PositionedWriteWithRateLimit(fd_,
                                 filename_,
                                 rate_limiter_,
                                 priority_,
                                 FileWriter::ALIGNMENT_BYTES,
                                 aligned_data_ptr,
                                 write_size,
                                 file_offset);
}

void
PositionedFileWriter::WriteAt(size_t file_offset,
                              const void* data,
                              size_t size) {
    AssertInfo(!finished_, "Cannot write after Finish() has been called");
    AssertInfo(fd_ != -1, "File is not open: {}", filename_);
    if (size == 0) {
        return;
    }
    AssertInfo(
        data != nullptr, "Cannot write null data to file: {}", filename_);
    AssertInfo(file_offset <= file_size_ && size <= file_size_ - file_offset,
               "Positioned write exceeds file size: offset {}, size {}, file "
               "size {}",
               file_offset,
               size,
               file_size_);

    if (use_direct_io_) {
        WriteDirectAlignedAt(file_offset, data, size);
    } else {
        WriteBufferedAt(file_offset, data, size);
    }
}

size_t
PositionedFileWriter::Finish() {
    AssertInfo(!finished_, "Finish() has already been called");
    finished_ = true;

    if (fd_ != -1 && ftruncate(fd_, file_size_) != 0) {
        Cleanup();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to truncate file: {}, error: {}",
                  filename_,
                  strerror(errno));
    }
    // close() can release the descriptor even on error; never retry that fd.
    if (fd_ != -1 && ::close(std::exchange(fd_, -1)) != 0) {
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to close file: {}, error: {}",
                  filename_,
                  strerror(errno));
    }
    return file_size_;
}

std::mutex FileWriter::config_mutex_;
FileWriter::WriteMode FileWriter::mode_ = FileWriter::WriteMode::BUFFERED;
size_t FileWriter::buffer_size_ = DEFAULT_BUFFER_SIZE;

void
FileWriter::Configure(WriteMode mode, size_t buffer_size) {
    if (mode != WriteMode::BUFFERED && mode != WriteMode::DIRECT) {
        LOG_WARN(
            "Invalid write mode: {}, expected: BUFFERED or DIRECT, "
            "set to BUFFERED",
            static_cast<int>(mode));
        mode = WriteMode::BUFFERED;
    }
    buffer_size = NormalizeBufferSize(buffer_size);
    {
        std::lock_guard lock(config_mutex_);
        mode_ = mode;
        buffer_size_ = buffer_size;
    }
    LOG_INFO("Configured file writer: mode={}, effectiveBufferSizeKiB={}",
             mode == WriteMode::DIRECT ? "direct" : "buffered",
             buffer_size / 1024);
}

size_t
FileWriter::NormalizeBufferSize(size_t buffer_size) {
    if (buffer_size > MAX_BUFFER_SIZE) {
        LOG_WARN("Invalid buffer size: {}, expected: <= {}, set to {}",
                 buffer_size,
                 MAX_BUFFER_SIZE,
                 MAX_BUFFER_SIZE);
        buffer_size = MAX_BUFFER_SIZE;
    } else if (buffer_size < MIN_BUFFER_SIZE) {
        LOG_WARN("Invalid buffer size: {}, expected: >= {}, set to {}",
                 buffer_size,
                 MIN_BUFFER_SIZE,
                 MIN_BUFFER_SIZE);
        buffer_size = MIN_BUFFER_SIZE;
    } else {
        buffer_size = (buffer_size + ALIGNMENT_MASK) & ~ALIGNMENT_MASK;
    }
    return buffer_size;
}

FileWriter::WriteMode
FileWriter::GetMode() {
    std::lock_guard lock(config_mutex_);
    return mode_;
}

size_t
FileWriter::GetBufferSize() {
    std::lock_guard lock(config_mutex_);
    return buffer_size_;
}

}  // namespace milvus::storage
