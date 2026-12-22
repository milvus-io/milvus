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
#include <limits>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <utility>

#ifdef __linux__
#include <linux/ioprio.h>
#include <sys/syscall.h>
#endif

#include "common/ChunkWritePlan.h"
#include "common/FastMem.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/Error.h"
#include "folly/coro/Sleep.h"
#include "folly/coro/WithCancellation.h"
#include "storage/AsyncFileIO.h"
#include "storage/FileWriter.h"
#include "storage/LoadScheduling.h"

namespace milvus::storage {
namespace {

// Temporarily lowers only LOW final writeback; errors must not skip file I/O.
class ScopedWritebackPriority {
 public:
    explicit ScopedWritebackPriority(io::Priority priority) {
#ifdef __linux__
        if (priority != io::Priority::LOW) {
            return;
        }
        previous_ = syscall(SYS_ioprio_get, IOPRIO_WHO_PROCESS, 0);
        if (previous_ < 0) {
            LOG_WARN("Failed to read file writer I/O priority: {}",
                     strerror(errno));
            return;
        }
        const int idle = IOPRIO_PRIO_VALUE(IOPRIO_CLASS_IDLE, 0);
        if (previous_ != idle) {
            changed_ =
                syscall(SYS_ioprio_set, IOPRIO_WHO_PROCESS, 0, idle) == 0;
            if (!changed_) {
                LOG_WARN("Failed to set file writer I/O priority: {}",
                         strerror(errno));
            }
        }
#endif
    }

    ~ScopedWritebackPriority() {
#ifdef __linux__
        if (changed_ &&
            syscall(SYS_ioprio_set, IOPRIO_WHO_PROCESS, 0, previous_) != 0) {
            LOG_WARN("Failed to restore file writer I/O priority: {}",
                     strerror(errno));
        }
#endif
    }

    ScopedWritebackPriority(const ScopedWritebackPriority&) = delete;
    ScopedWritebackPriority&
    operator=(const ScopedWritebackPriority&) = delete;

 private:
#ifdef __linux__
    int previous_{-1};
    bool changed_{false};
#endif
};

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
                             size_t file_offset,
                             const folly::CancellationToken& token = {},
                             io::WriteRateLimiter::WaitState* waits = nullptr) {
    size_t bytes_to_write = nbyte;
    io::WriteRateLimiter::WaitState local;
    auto& wait_state = waits ? *waits : local;
    while (bytes_to_write != 0) {
        const auto allowed_bytes = rate_limiter.AcquireWithWait(
            bytes_to_write, wait_state, alignment_bytes, priority, token);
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

using AlignedBuffer = std::unique_ptr<void, decltype(&std::free)>;

AlignedBuffer
AllocateAlignedBuffer(size_t size) {
    AlignedBuffer buffer(std::aligned_alloc(FileWriter::ALIGNMENT_BYTES, size),
                         std::free);
    if (!buffer) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "Failed to allocate aligned write buffer of size {}",
                  size);
    }
    return buffer;
}

int
SyncData(int fd) {
#ifdef __APPLE__
    return fsync(fd);
#else
    return fdatasync(fd);
#endif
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
    const auto limit = std::max(
        alignment, static_cast<size_t>(refill_bytes_per_period_) * ratio);
    const auto grant = std::min(bytes, limit) / alignment * alignment;
    const auto charge = grant / ratio + (grant % ratio != 0);
    const auto paid = std::min(available_bytes_, charge);
    available_bytes_ -= paid;
    advance_bytes_ = charge - paid;
    return grant;
}

std::optional<std::chrono::microseconds>
io::WriteRateLimiter::NextWait(WaitState& state, int consecutive_misses) const {
    ++state.empty_loops;
    if (state.empty_loops > FileWriter::MAX_EMPTY_LOOPS ||
        state.total_wait_us > FileWriter::MAX_WAIT_US) {
        state = {};
        return std::nullopt;
    }
    const auto duration = std::chrono::microseconds(
        (int64_t{1} << (consecutive_misses / 10)) * GetRateLimitPeriod());
    state.total_wait_us += duration.count();
    return duration;
}

size_t
io::WriteRateLimiter::AcquireWithWait(size_t bytes,
                                      WaitState& state,
                                      size_t alignment_bytes,
                                      Priority priority,
                                      const folly::CancellationToken& token) {
    int misses = 0;
    while (bytes != 0) {
        if (token.isCancellationRequested())
            ThrowInfo(
                ErrorCode::FollyCancel,
                "Positioned write cancelled while waiting for rate limit");
        const auto allowed = Acquire(bytes, alignment_bytes, priority);
        if (allowed != 0) {
            return allowed;
        }
        const auto wait = NextWait(state, ++misses);
        if (!wait) {
            misses = 0;
            if (auto grant = TryAdvance(bytes, alignment_bytes, priority))
                return grant;
            continue;
        }
        std::this_thread::sleep_for(*wait);
    }
    return 0;
}

folly::coro::Task<size_t>
io::WriteRateLimiter::AcquireAsync(
    size_t bytes,
    WaitState& state,
    size_t alignment_bytes,
    Priority priority,
    folly::CancellationToken cancellation_token) {
    const auto token = folly::cancellation_token_merge(
        cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    int misses = 0;
    while (true) {
        if (token.isCancellationRequested()) {
            co_yield folly::coro::co_stopped_may_throw;
        }
        if (bytes == 0) {
            co_return 0;
        }
        const auto allowed = Acquire(bytes, alignment_bytes, priority);
        if (allowed != 0) {
            co_return allowed;
        }
        const auto wait = NextWait(state, ++misses);
        if (!wait) {
            misses = 0;
            if (auto grant = TryAdvance(bytes, alignment_bytes, priority))
                co_return grant;
            continue;
        }
        co_await folly::coro::co_withCancellation(token,
                                                  folly::coro::sleep(*wait));
    }
}

FileWriter::FileWriter(std::string filename, io::Priority priority)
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
        buf_size = buffer_size_;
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

    if (offset_ != 0) {
        if (use_direct_io_) {
            FlushWithDirectIO();
        } else {
            FlushWithBufferedIO();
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
    std::optional<FileWriter::WriteMode> mode,
    std::optional<LoadOrder> order,
    AsyncFileIO::Backend backend)
    : PositionedFileWriter(DeferredOpen{},
                           std::move(filename),
                           file_size,
                           priority,
                           mode,
                           order,
                           backend) {
    auto& io = AsyncFileIO::GetInstance(async_backend_);
    SetDescriptor(folly::coro::blockingWait(
        io.Open(filename_.c_str(), OpenFlags(), ResolveOrder(nullptr))));
}

folly::coro::Task<std::unique_ptr<PositionedFileWriter>>
PositionedFileWriter::OpenAsync(std::string filename,
                                size_t file_size,
                                io::Priority priority,
                                std::optional<FileWriter::WriteMode> mode,
                                std::optional<LoadOrder> order,
                                AsyncFileIO::Backend backend) {
    auto writer = std::unique_ptr<PositionedFileWriter>(
        new PositionedFileWriter(DeferredOpen{},
                                 std::move(filename),
                                 file_size,
                                 priority,
                                 mode,
                                 order,
                                 backend));
    auto& io = AsyncFileIO::GetInstance(writer->async_backend_);
    const auto load_order =
        writer->ResolveOrder(co_await folly::coro::co_current_executor);
    const int result = co_await io.Open(
        writer->filename_.c_str(), writer->OpenFlags(), load_order);
    if (result == -ECANCELED &&
        (co_await folly::coro::co_current_cancellation_token)
            .isCancellationRequested()) {
        ThrowInfo(ErrorCode::FollyCancel,
                  "File open cancelled: {}",
                  writer->filename_);
    }
    writer->SetDescriptor(result);
    co_return writer;
}

PositionedFileWriter::PositionedFileWriter(
    DeferredOpen,
    std::string filename,
    size_t file_size,
    io::Priority priority,
    std::optional<FileWriter::WriteMode> mode,
    std::optional<LoadOrder> order,
    AsyncFileIO::Backend backend)
    : filename_(std::move(filename)),
      file_size_(file_size),
      use_direct_io_(mode ? *mode == FileWriter::WriteMode::DIRECT
                          : priority != io::Priority::HIGH &&
                                FileWriter::GetMode() ==
                                    FileWriter::WriteMode::DIRECT),
      async_backend_(backend),
      order_(order),
      priority_(priority),
      rate_limiter_(io::WriteRateLimiter::GetInstance()) {
    AssertInfo(
        file_size_ <= static_cast<size_t>(std::numeric_limits<off_t>::max()),
        "Positioned file size exceeds off_t range: {}",
        file_size_);
}

LoadOrder
PositionedFileWriter::ResolveOrder(const folly::Executor* executor) const {
    if (order_)
        return *order_;
    return GetLoadOrder(executor,
                        nullptr,
                        priority_ == io::Priority::HIGH ? proto::common::HIGH
                                                        : proto::common::LOW);
}

int
PositionedFileWriter::OpenFlags() const {
    auto open_flags = O_CREAT | O_RDWR | O_TRUNC;
    if (use_direct_io_) {
#ifndef __APPLE__
        open_flags |= O_DIRECT;
#endif
    }

    return open_flags;
}

void
PositionedFileWriter::SetDescriptor(int result) {
    if (result < 0) {
        ThrowInfo(ErrorCode::FileCreateFailed,
                  "Failed to open file: {}, error: {}",
                  filename_,
                  strerror(-result));
    }
    fd_ = result;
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

// Owns a direct-I/O bounce buffer only when the caller's bytes need padding
// or alignment. The owning value lives through the synchronous/async write.
struct PositionedFileWriter::PreparedWrite {
    const void* data;
    size_t size;
    AlignedBuffer buffer{nullptr, std::free};
};

PositionedFileWriter::PreparedWrite
PositionedFileWriter::PrepareWrite(size_t file_offset,
                                   const void* data,
                                   size_t size) const {
    AssertInfo(!finished_, "Cannot write after Finish() has been called");
    AssertInfo(fd_ != -1, "File is not open: {}", filename_);
    if (size == 0) {
        return {data, 0};
    }
    AssertInfo(
        data != nullptr, "Cannot write null data to file: {}", filename_);
    AssertInfo(
        file_offset <= file_size_ && size <= file_size_ - file_offset,
        "Positioned write exceeds file size: offset {}, size {}, file size {}",
        file_offset,
        size,
        file_size_);
    if (CanWriteWithoutCopy(file_offset, data, size)) {
        return {data, size};
    }

    AssertInfo((file_offset & FileWriter::ALIGNMENT_MASK) == 0,
               "Direct positioned write offset must be {}-byte aligned, got {}",
               FileWriter::ALIGNMENT_BYTES,
               file_offset);

    const bool is_tail = file_offset + size == file_size_;
    const bool aligned_size = (size & FileWriter::ALIGNMENT_MASK) == 0;
    AssertInfo(aligned_size || is_tail,
               "Direct positioned write size must be {}-byte aligned unless "
               "it is the file tail: offset {}, size {}, file size {}",
               FileWriter::ALIGNMENT_BYTES,
               file_offset,
               size,
               file_size_);

    const auto write_size = RoundUpToAlignment(size);
    AssertInfo(
        write_size <= static_cast<size_t>(std::numeric_limits<off_t>::max()) -
                          file_offset,
        "Aligned positioned write exceeds off_t range");
    auto buffer = AllocateAlignedBuffer(write_size);
    memcpy(buffer.get(), data, size);
    if (write_size > size) {
        memset(static_cast<char*>(buffer.get()) + size, 0, write_size - size);
    }
    return {buffer.get(), write_size, std::move(buffer)};
}

void
PositionedFileWriter::WriteAt(size_t file_offset,
                              const void* data,
                              size_t size,
                              const folly::CancellationToken& token,
                              io::WriteRateLimiter::WaitState* waits) {
    // A synchronous pool caller may already own the only local worker.
    if (UsingIoUring()) {
        folly::coro::blockingWait(
            WriteAtAsync(file_offset, data, size, token, waits));
        return;
    }
    const auto write = PrepareWrite(file_offset, data, size);
    PositionedWriteWithRateLimit(
        fd_,
        filename_,
        rate_limiter_,
        priority_,
        use_direct_io_ ? FileWriter::ALIGNMENT_BYTES : 1,
        write.data,
        write.size,
        file_offset,
        token,
        waits);
}

folly::coro::Task<void>
PositionedFileWriter::WriteAtAsync(size_t file_offset,
                                   const void* data,
                                   size_t size,
                                   folly::CancellationToken token,
                                   io::WriteRateLimiter::WaitState* waits) {
    token = folly::cancellation_token_merge(
        token, co_await folly::coro::co_current_cancellation_token);
    const auto report_cancelled = [this] {
        ThrowInfo(ErrorCode::FollyCancel,
                  "Positioned write to file '{}' cancelled",
                  filename_);
    };
    try {
        if (token.isCancellationRequested()) {
            report_cancelled();
        }
        const auto write = PrepareWrite(file_offset, data, size);
        const size_t alignment =
            use_direct_io_ ? FileWriter::ALIGNMENT_BYTES : 1;
        auto* current = static_cast<const char*>(write.data);
        auto remaining = write.size;
        io::WriteRateLimiter::WaitState local;
        auto& wait_state = waits ? *waits : local;
        size_t allowed = 0;
        while (remaining != 0) {
            // Short writes and EINTR consume only the bytes actually written.
            if (allowed == 0) {
                allowed = co_await rate_limiter_.AcquireAsync(
                    remaining, wait_state, alignment, priority_, token);
            }
            if (token.isCancellationRequested()) {
                report_cancelled();
            }
            // CQE results are signed ints; bounded aligned chunks also
            // avoid the kernel's per-write length truncation.
            const auto bytes = std::min(allowed, FileWriter::MAX_BUFFER_SIZE);
            auto operation =
                write_hook_for_test_
                    ? write_hook_for_test_(fd_, current, bytes, file_offset)
                    : AsyncFileIO::GetInstance(async_backend_)
                          .Write(fd_,
                                 current,
                                 bytes,
                                 file_offset,
                                 priority_,
                                 token,
                                 order_);
            const auto result = co_await folly::coro::co_withCancellation(
                folly::CancellationToken{}, std::move(operation));
            // The actual request has drained before any cancellation escapes.
            if (result == -EINTR) {
                continue;
            }
            if (result == -ECANCELED && token.isCancellationRequested()) {
                report_cancelled();
            }
            if (result <= 0 || static_cast<size_t>(result) > bytes) {
                const auto error = result < 0 ? -result : EIO;
                ThrowInfo(ErrorCode::FileWriteFailed,
                          "Failed to write to file: {}, error: {}",
                          filename_,
                          strerror(error));
            }
            // Preserve a real I/O failure even when cancellation races it.
            if (token.isCancellationRequested()) {
                report_cancelled();
            }
            current += result;
            file_offset += result;
            remaining -= result;
            allowed -= result;
        }
    } catch (const folly::OperationCancelled&) {
        report_cancelled();
    }
}

folly::coro::Task<void>
PositionedFileWriter::WriteChunkAsync(const ChunkWritePlan& plan) {
    AssertInfo(plan.Size() == file_size_,
               "Chunk plan size {} does not match file size {}",
               plan.Size(),
               file_size_);
    if (file_size_ == 0)
        co_return;

    const auto token = co_await folly::coro::co_current_cancellation_token;
    const bool uring = UsingIoUring();
    const auto capacity =
        RoundUpToAlignment(std::min(kChunkBlockBytes, file_size_));
    auto block_data = [&](size_t offset,
                          size_t bytes,
                          AlignedBuffer& scratch) -> const void* {
        const auto* data = plan.ContiguousData(offset, bytes);
        if (data && CanWriteWithoutCopy(offset, data, bytes))
            return data;
        if (!scratch)
            scratch = AllocateAlignedBuffer(capacity);
        plan.CopyTo(offset, {static_cast<uint8_t*>(scratch.get()), bytes});
        return scratch.get();
    };
    if (!uring || file_size_ <= kChunkBlockBytes) {
        AlignedBuffer scratch(nullptr, std::free);
        io::WriteRateLimiter::WaitState waits;
        for (size_t offset = 0; offset < file_size_;) {
            if (token.isCancellationRequested()) {
                ThrowInfo(ErrorCode::FollyCancel, "Chunk plan write cancelled");
            }
            const auto bytes = std::min(kChunkBlockBytes, file_size_ - offset);
            const auto* data = block_data(offset, bytes, scratch);
            if (uring) {
                co_await WriteAtAsync(offset, data, bytes, token, &waits);
            } else {
                // The finalizer may occupy the only local file worker.
                WriteAt(offset, data, bytes, token, &waits);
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
            AlignedBuffer scratch(nullptr, std::free);
            io::WriteRateLimiter::WaitState waits;
            try {
                while (!write_token.isCancellationRequested()) {
                    const auto offset = next.fetch_add(
                        kChunkBlockBytes, std::memory_order_relaxed);
                    if (offset >= file_size_) {
                        co_return;
                    }
                    const auto bytes =
                        std::min(kChunkBlockBytes, file_size_ - offset);
                    const auto* data = block_data(offset, bytes, scratch);
                    co_await WriteAtAsync(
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

bool
PositionedFileWriter::UsingIoUring() const {
    return AsyncFileIO::GetInstance(async_backend_).UsingIoUring();
}

void
PositionedFileWriter::SetFdatasyncOnFinish() {
    fdatasync_on_finish_ = true;
}

folly::coro::Task<void>
PositionedFileWriter::BeginFinish(bool fully_written) {
    AssertInfo(!finished_, "Finish() has already been called");
    finished_ = true;

    // Index entries may leave holes. Complete chunk plans need truncation
    // only when a direct write padded the tail beyond the logical size.
    if ((!fully_written ||
         (use_direct_io_ && (file_size_ & FileWriter::ALIGNMENT_MASK))) &&
        ftruncate(fd_, file_size_) != 0) {
        const auto error = errno;
        Cleanup();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to truncate file: {}, error: {}",
                  filename_,
                  strerror(error));
    }
    if (!fdatasync_on_finish_ || use_direct_io_) {
        co_return;
    }
    auto& io = AsyncFileIO::GetInstance(async_backend_);
    int error = 0;
    if (io.UsingIoUring()) {
        const auto order = ResolveOrder(co_await folly::coro::co_current_executor);
        do {
            error = -(co_await io.SyncData(fd_, order));
        } while (error == EINTR);
    } else {
        // The priority guard is thread-local. Never suspend inside it.
        const ScopedWritebackPriority writeback_priority(priority_);
        int ret;
        do {
            ret = sync_file_data_hook_for_test_ ? sync_file_data_hook_for_test_()
                                                : SyncData(fd_);
        } while (ret == -1 && errno == EINTR);
        if (ret != 0)
            error = errno;
    }
    if (error != 0) {
        Cleanup();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to sync file data: {}, error: {}",
                  filename_,
                  strerror(error));
    }
}

size_t
PositionedFileWriter::Finish() {
    folly::coro::blockingWait(FinishAsync());
    return file_size_;
}

folly::coro::Task<void>
PositionedFileWriter::CloseAsync() {
    const int result =
        co_await AsyncFileIO::GetInstance(async_backend_)
            .Close(fd_,
                   ResolveOrder(co_await folly::coro::co_current_executor));
    if (result < 0) {
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to close file: {}, error: {}",
                  filename_,
                  strerror(-result));
    }
}

folly::coro::Task<void>
PositionedFileWriter::FinishAsync() {
    co_await BeginFinish(false);
    co_await CloseAsync();
}

folly::coro::Task<char*>
PositionedFileWriter::FinishAndMapAsync(bool populate) {
    co_await BeginFinish(true);
    int flags = MAP_SHARED;
#ifdef MAP_POPULATE
    if (populate)
        flags |= MAP_POPULATE;
#endif
    auto* data = mmap(nullptr, file_size_, PROT_READ, flags, fd_, 0);
    if (data == MAP_FAILED) {
        ThrowInfo(ErrorCode::MmapError,
                  "failed to map: {}, map_size={}",
                  strerror(errno),
                  file_size_);
    }
    auto unmap = folly::makeGuard([&] { munmap(data, file_size_); });
    co_await CloseAsync();
    unmap.dismiss();
    co_return static_cast<char*>(data);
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
