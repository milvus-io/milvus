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

#include <cstdlib>
#include <errno.h>
#include <fcntl.h>
#include <limits>
#include <span>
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
#include "storage/LocalFileIOPool.h"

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

size_t
RoundUpToAlignment(size_t size) {
    return (size + FileWriterConfig::ALIGNMENT_MASK) &
           ~FileWriterConfig::ALIGNMENT_MASK;
}

using AlignedBuffer = std::unique_ptr<void, decltype(&std::free)>;

AlignedBuffer
AllocateAlignedBuffer(size_t size) {
    AlignedBuffer buffer(
        std::aligned_alloc(FileWriterConfig::ALIGNMENT_BYTES, size), std::free);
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
    if (state.empty_loops > MAX_EMPTY_LOOPS ||
        state.total_wait_us > MAX_WAIT_US) {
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
            ThrowInfo(ErrorCode::FollyCancel,
                      "File write cancelled while waiting for rate limit");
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

SequentialFileWriter::SequentialFileWriter(std::string filename,
                                           const FileWriterOptions& options,
                                           const FileWriterConfig& config,
                                           const folly::Executor* executor)
    : file_(std::move(filename), options, config.mode, executor),
      capacity_(config.buffer_size),
      buffer_(AllocateAlignedBuffer(capacity_)) {
}

std::unique_ptr<SequentialFileWriter>
SequentialFileWriter::Open(std::string filename, FileWriterOptions options) {
    auto writer =
        std::unique_ptr<SequentialFileWriter>(new SequentialFileWriter(
            std::move(filename), options, FileWriterConfig::Get(), nullptr));
    folly::coro::blockingWait(writer->file_.OpenInlineAsync());
    return writer;
}

folly::coro::Task<std::unique_ptr<SequentialFileWriter>>
SequentialFileWriter::OpenAsync(std::string filename,
                                FileWriterOptions options) {
    const auto* executor = co_await folly::coro::co_current_executor;
    auto writer =
        std::unique_ptr<SequentialFileWriter>(new SequentialFileWriter(
            std::move(filename), options, FileWriterConfig::Get(), executor));
    co_await writer->file_.RunAsync(writer->file_.OpenInlineAsync());
    co_return writer;
}

std::unique_ptr<PositionedFileWriter>
PositionedFileWriter::Open(std::string filename,
                           size_t file_size,
                           FileWriterOptions options) {
    return folly::coro::blockingWait(
        OpenInlineAsync(std::move(filename), file_size, options));
}

folly::coro::Task<std::unique_ptr<PositionedFileWriter>>
PositionedFileWriter::OpenInlineAsync(std::string filename,
                                      size_t file_size,
                                      FileWriterOptions options) {
    const auto* executor = co_await folly::coro::co_current_executor;
    auto writer =
        std::unique_ptr<PositionedFileWriter>(new PositionedFileWriter(
            std::move(filename), file_size, options, executor));
    co_await writer->file_.OpenInlineAsync();
    co_return writer;
}

folly::coro::Task<std::unique_ptr<PositionedFileWriter>>
PositionedFileWriter::OpenAsync(std::string filename,
                                size_t file_size,
                                FileWriterOptions options) {
    const auto* executor = co_await folly::coro::co_current_executor;
    auto writer =
        std::unique_ptr<PositionedFileWriter>(new PositionedFileWriter(
            std::move(filename), file_size, options, executor));
    co_await writer->file_.RunAsync(writer->file_.OpenInlineAsync());
    co_return writer;
}

PositionedFileWriter::PositionedFileWriter(std::string filename,
                                           size_t file_size,
                                           const FileWriterOptions& options,
                                           const folly::Executor* executor)
    : file_(
          std::move(filename), options, FileWriterConfig::Get().mode, executor),
      file_size_(file_size) {
    AssertInfo(
        file_size_ <= static_cast<size_t>(std::numeric_limits<off_t>::max()),
        "Positioned file size exceeds off_t range: {}",
        file_size_);
}

detail::FileHandle::FileHandle(std::string filename,
                               const FileWriterOptions& options,
                               WriteMode configured_mode,
                               const folly::Executor* executor)
    : filename_(std::move(filename)),
      use_direct_io_(options.mode ? *options.mode == WriteMode::DIRECT
                                  : options.priority != io::Priority::HIGH &&
                                        configured_mode == WriteMode::DIRECT),
      fdatasync_on_finish_(options.fdatasync_on_finish),
      async_backend_(options.backend),
      order_(options.order ? *options.order
                           : GetLoadOrder(executor,
                                          nullptr,
                                          options.priority == io::Priority::HIGH
                                              ? proto::common::HIGH
                                              : proto::common::LOW)),
      priority_(options.priority),
      rate_limiter_(io::WriteRateLimiter::GetInstance()) {
}

folly::coro::Task<void>
detail::FileHandle::RunAsync(folly::coro::Task<void> operation) const {
    return RunLocalFileWriteAsync(std::move(operation), order_, async_backend_);
}

void
detail::FileHandle::CheckCancelled(
    const folly::CancellationToken& token) const {
    if (token.isCancellationRequested())
        ThrowInfo(
            ErrorCode::FollyCancel, "File write cancelled: {}", filename_);
}

folly::coro::Task<void>
detail::FileHandle::OpenInlineAsync() {
    auto open_flags = O_CREAT | O_RDWR | O_TRUNC;
    if (use_direct_io_) {
#ifndef __APPLE__
        open_flags |= O_DIRECT;
#endif
    }

    const int result = co_await AsyncFileIO::GetInstance(async_backend_)
                           .Open(filename_.c_str(), open_flags, order_);
    if (result == -ECANCELED &&
        (co_await folly::coro::co_current_cancellation_token)
            .isCancellationRequested()) {
        ThrowInfo(ErrorCode::FollyCancel, "File open cancelled: {}", filename_);
    }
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
            const auto error = errno;
            Cleanup();
            ThrowInfo(ErrorCode::FileCreateFailed,
                      "Failed to set F_NOCACHE on file: {}, error: {}",
                      filename_,
                      strerror(error));
        }
    }
#endif
}

detail::FileHandle::~FileHandle() {
    Cleanup();
}

void
detail::FileHandle::Cleanup() noexcept {
    if (fd_ != -1) {
        close(fd_);
        fd_ = -1;
    }
}

bool
SequentialFileWriter::TryBuffer(const void* data, size_t size) {
    AssertInfo(file_.fd_ != -1 && !file_.finished_,
               "File is not open: {}",
               file_.filename_);
    if (size == 0)
        return true;
    AssertInfo(
        data != nullptr, "Cannot write null data to file: {}", file_.filename_);
    if (size > capacity_ - buffered_)
        return false;
    milvus::fastmem::FastMemcpy(
        static_cast<char*>(buffer_.get()) + buffered_, data, size);
    buffered_ += size;
    return true;
}

void
SequentialFileWriter::Write(const void* data,
                            size_t size,
                            const folly::CancellationToken& token) {
    file_.CheckCancelled(token);
    if (!TryBuffer(data, size))
        folly::coro::blockingWait(folly::coro::co_withCancellation(
            token, WriteBlocksAsync(data, size)));
}

folly::coro::Task<void>
SequentialFileWriter::WriteAsync(const void* data, size_t size) {
    file_.CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    if (!TryBuffer(data, size))
        co_await file_.RunAsync(WriteBlocksAsync(data, size));
}

folly::coro::Task<void>
SequentialFileWriter::WriteBlocksAsync(const void* data, size_t size) {
    file_.CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    auto* src = static_cast<const char*>(data);
    while (size != 0) {
        // Borrow aligned blocks directly. Keep partial blocks across calls.
        if (!buffered_ && size >= FileWriterConfig::ALIGNMENT_BYTES &&
            (reinterpret_cast<uintptr_t>(src) &
             FileWriterConfig::ALIGNMENT_MASK) == 0) {
            const auto bytes =
                std::min(capacity_, size & ~FileWriterConfig::ALIGNMENT_MASK);
            co_await AppendBlockAsync(src, bytes);
            src += bytes;
            size -= bytes;
            continue;
        }
        const auto bytes = std::min(size, capacity_ - buffered_);
        if (bytes) {
            milvus::fastmem::FastMemcpy(
                static_cast<char*>(buffer_.get()) + buffered_, src, bytes);
            buffered_ += bytes;
            src += bytes;
            size -= bytes;
        }
        if (buffered_ == capacity_)
            co_await AppendBlockAsync(buffer_.get(), buffered_);
    }
}

folly::coro::Task<void>
SequentialFileWriter::AppendBlockAsync(const void* data, size_t size) {
    const auto bytes = file_.use_direct_io_ ? RoundUpToAlignment(size) : size;
    if (bytes > size)
        memset(static_cast<char*>(buffer_.get()) + size, 0, bytes - size);
    try {
        AssertInfo(
            bytes <= static_cast<size_t>(std::numeric_limits<off_t>::max()) -
                         file_size_,
            "Append exceeds off_t range: {}",
            file_.filename_);
        const auto token = co_await folly::coro::co_current_cancellation_token;
        io::WriteRateLimiter::WaitState waits;
        if (AsyncFileIO::GetInstance(file_.async_backend_).UsingIoUring() ||
            file_.write_hook_for_test_) {
            co_await file_.WriteAllAsync(file_size_, data, bytes, token, waits);
        } else {
            file_.WriteInline(file_size_, data, bytes, token, waits);
        }
    } catch (...) {
        // A partially written append cannot be retried at its original offset.
        buffer_.reset();
        file_.Cleanup();
        throw;
    }
    file_size_ += size;
    buffered_ = 0;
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
    AssertInfo(!file_.finished_, "Cannot write after Finish() has been called");
    AssertInfo(file_.fd_ != -1, "File is not open: {}", file_.filename_);
    if (size == 0) {
        return {data, 0};
    }
    AssertInfo(
        data != nullptr, "Cannot write null data to file: {}", file_.filename_);
    AssertInfo(
        file_offset <= file_size_ && size <= file_size_ - file_offset,
        "Positioned write exceeds file size: offset {}, size {}, file size {}",
        file_offset,
        size,
        file_size_);
    if (CanWriteWithoutCopy(file_offset, data, size)) {
        return {data, size};
    }

    AssertInfo((file_offset & FileWriterConfig::ALIGNMENT_MASK) == 0,
               "Direct positioned write offset must be {}-byte aligned, got {}",
               FileWriterConfig::ALIGNMENT_BYTES,
               file_offset);

    const bool is_tail = file_offset + size == file_size_;
    const bool aligned_size = (size & FileWriterConfig::ALIGNMENT_MASK) == 0;
    AssertInfo(aligned_size || is_tail,
               "Direct positioned write size must be {}-byte aligned unless "
               "it is the file tail: offset {}, size {}, file size {}",
               FileWriterConfig::ALIGNMENT_BYTES,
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

// A blocking caller may already own the only local file worker.
void
detail::FileHandle::WriteInline(size_t offset,
                                const void* data,
                                size_t size,
                                const folly::CancellationToken& token,
                                io::WriteRateLimiter::WaitState& waits) {
    while (size) {
        const auto bytes = rate_limiter_.AcquireWithWait(
            size,
            waits,
            use_direct_io_ ? FileWriterConfig::ALIGNMENT_BYTES : 1,
            priority_,
            token);
        if (!PWriteAll(fd_, data, bytes, offset)) {
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Failed to write to file: {}, error: {}",
                      filename_,
                      strerror(errno));
        }
        offset += bytes;
        size -= bytes;
        data = static_cast<const char*>(data) + bytes;
    }
}

folly::coro::Task<void>
PositionedFileWriter::WriteAtAsync(size_t file_offset,
                                   const void* data,
                                   size_t size,
                                   folly::CancellationToken token) {
    token = folly::cancellation_token_merge(
        token, co_await folly::coro::co_current_cancellation_token);
    if (token.isCancellationRequested())
        ThrowInfo(ErrorCode::FollyCancel,
                  "Write to file '{}' cancelled",
                  file_.filename_);
    const auto write = PrepareWrite(file_offset, data, size);
    io::WriteRateLimiter::WaitState waits;
    co_await file_.WriteAllAsync(
        file_offset, write.data, write.size, std::move(token), waits);
}

folly::coro::Task<void>
detail::FileHandle::WriteAllAsync(size_t file_offset,
                                  const void* data,
                                  size_t size,
                                  folly::CancellationToken token,
                                  io::WriteRateLimiter::WaitState& waits) {
    const auto report_cancelled = [this] {
        ThrowInfo(
            ErrorCode::FollyCancel, "Write to file '{}' cancelled", filename_);
    };
    try {
        const size_t alignment =
            use_direct_io_ ? FileWriterConfig::ALIGNMENT_BYTES : 1;
        auto* current = static_cast<const char*>(data);
        auto remaining = size;
        size_t allowed = 0;
        while (remaining != 0) {
            // Short writes and EINTR consume only the bytes actually written.
            if (allowed == 0) {
                allowed = co_await rate_limiter_.AcquireAsync(
                    remaining, waits, alignment, priority_, token);
            }
            if (token.isCancellationRequested()) {
                report_cancelled();
            }
            // CQE results are signed ints; bounded aligned chunks also
            // avoid the kernel's per-write length truncation.
            const auto bytes =
                std::min(allowed, FileWriterConfig::MAX_BUFFER_SIZE);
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
    static_assert(
        ChunkWritePlan::kBlockBytes % FileWriterConfig::ALIGNMENT_BYTES == 0);
    AssertInfo(!file_.finished_ && file_.fd_ != -1,
               "Chunk file is not open: {}",
               file_.filename_);
    AssertInfo(plan.Size() == file_size_,
               "Chunk plan size {} does not match file size {}",
               plan.Size(),
               file_size_);
    if (file_size_ == 0)
        co_return;
    AssertInfo(!file_.use_direct_io_ ||
                   RoundUpToAlignment(file_size_) <=
                       static_cast<size_t>(std::numeric_limits<off_t>::max()),
               "Aligned chunk write exceeds off_t range");

    const auto token = co_await folly::coro::co_current_cancellation_token;
    const bool uring =
        AsyncFileIO::GetInstance(file_.async_backend_).UsingIoUring();
    const auto capacity =
        RoundUpToAlignment(std::min(ChunkWritePlan::kBlockBytes, file_size_));
    auto prepare_block =
        [&](size_t offset,
            size_t bytes,
            AlignedBuffer& scratch) -> std::span<const uint8_t> {
        const auto* data = plan.ContiguousData(offset, bytes);
        if (data && CanWriteWithoutCopy(offset, data, bytes))
            return {data, bytes};
        if (!scratch)
            scratch = AllocateAlignedBuffer(capacity);
        auto* block = static_cast<uint8_t*>(scratch.get());
        plan.CopyTo(offset, {block, bytes});
        // Only the last block can need padding. Reuse this worker's aligned block.
        const auto size =
            file_.use_direct_io_ ? RoundUpToAlignment(bytes) : bytes;
        if (size > bytes)
            std::memset(block + bytes, 0, size - bytes);
        return {block, size};
    };
    if (!uring || file_size_ <= ChunkWritePlan::kBlockBytes) {
        AlignedBuffer scratch(nullptr, std::free);
        io::WriteRateLimiter::WaitState waits;
        for (size_t offset = 0; offset < file_size_;) {
            if (token.isCancellationRequested()) {
                ThrowInfo(ErrorCode::FollyCancel, "Chunk plan write cancelled");
            }
            const auto bytes =
                std::min(ChunkWritePlan::kBlockBytes, file_size_ - offset);
            const auto write = prepare_block(offset, bytes, scratch);
            if (uring) {
                co_await file_.WriteAllAsync(
                    offset, write.data(), write.size(), token, waits);
            } else {
                // The finalizer may occupy the only local file worker.
                file_.WriteInline(
                    offset, write.data(), write.size(), token, waits);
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
                        ChunkWritePlan::kBlockBytes, std::memory_order_relaxed);
                    if (offset >= file_size_) {
                        co_return;
                    }
                    const auto bytes = std::min(ChunkWritePlan::kBlockBytes,
                                                file_size_ - offset);
                    const auto write = prepare_block(offset, bytes, scratch);
                    co_await file_.WriteAllAsync(
                        offset, write.data(), write.size(), write_token, waits);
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

size_t
SequentialFileWriter::Finish(const folly::CancellationToken& token) {
    folly::coro::blockingWait(
        folly::coro::co_withCancellation(token, FinishInlineAsync()));
    return file_size_;
}

folly::coro::Task<size_t>
SequentialFileWriter::FinishAsync() {
    co_await file_.RunAsync(FinishInlineAsync());
    co_return file_size_;
}

folly::coro::Task<void>
SequentialFileWriter::FinishInlineAsync() {
    if (file_.finished_)
        co_return;
    file_.CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    AssertInfo(
        file_.fd_ != -1, "Cannot finish a failed write: {}", file_.filename_);
    if (buffered_)
        co_await AppendBlockAsync(buffer_.get(), buffered_);
    // Even allocating a finish coroutine can fail after the buffer is gone.
    auto close_on_error = folly::makeGuard([&] { file_.Cleanup(); });
    buffer_.reset();
    co_await file_.BeginFinish(file_size_, true);
    co_await file_.CloseAsync();
    close_on_error.dismiss();
}

folly::coro::Task<void>
detail::FileHandle::BeginFinish(size_t file_size, bool fully_written) {
    AssertInfo(!finished_, "Finish() has already been called");
    AssertInfo(fd_ != -1, "Cannot finish a failed write: {}", filename_);
    // Index entries may leave holes. Complete chunk plans need truncation
    // only when a direct write padded the tail beyond the logical size.
    if ((!fully_written ||
         (use_direct_io_ && (file_size & FileWriterConfig::ALIGNMENT_MASK))) &&
        ftruncate(fd_, file_size) != 0) {
        const auto error = errno;
        Cleanup();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to truncate file: {}, error: {}",
                  filename_,
                  strerror(error));
    }
    if (!fdatasync_on_finish_ || use_direct_io_)
        co_return;
    auto close_on_error = folly::makeGuard([&] { Cleanup(); });
    auto& io = AsyncFileIO::GetInstance(async_backend_);
    int error = 0;
    if (io.UsingIoUring()) {
        do {
            error = -(co_await io.SyncData(fd_, order_));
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
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to sync file data: {}, error: {}",
                  filename_,
                  strerror(error));
    }
    close_on_error.dismiss();
}

void
PositionedFileWriter::Finish() {
    folly::coro::blockingWait(FinishInlineAsync());
}

folly::coro::Task<void>
detail::FileHandle::CloseAsync() {
    // Rejected submissions leave the descriptor open. A completed close consumes it.
    auto close_on_error = folly::makeGuard([&] { Cleanup(); });
    const int result =
        co_await AsyncFileIO::GetInstance(async_backend_).Close(fd_, order_);
    if (result < 0) {
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to close file: {}, error: {}",
                  filename_,
                  strerror(-result));
    }
    close_on_error.dismiss();
    finished_ = true;
}

folly::coro::Task<void>
PositionedFileWriter::FinishAsync() {
    return file_.RunAsync(FinishInlineAsync());
}

folly::coro::Task<void>
PositionedFileWriter::FinishInlineAsync() {
    file_.CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    co_await file_.BeginFinish(file_size_, false);
    co_await file_.CloseAsync();
}

folly::coro::Task<char*>
PositionedFileWriter::FinishAndMapAsync(bool populate) {
    co_await file_.BeginFinish(file_size_, true);
    // mmap can succeed beyond EOF and fault later when a missing page is read.
    struct stat info {};
    if (fstat(file_.fd_, &info) != 0) {
        ThrowInfo(ErrorCode::MmapError,
                  "Failed to stat chunk '{}': {}",
                  file_.filename_,
                  strerror(errno));
    }
    if (info.st_size != static_cast<off_t>(file_size_)) {
        ThrowInfo(ErrorCode::MmapError,
                  "Chunk '{}' has {} bytes, expected {}",
                  file_.filename_,
                  info.st_size,
                  file_size_);
    }
    int flags = MAP_SHARED;
#ifdef MAP_POPULATE
    if (populate)
        flags |= MAP_POPULATE;
#endif
    auto* data = mmap(nullptr, file_size_, PROT_READ, flags, file_.fd_, 0);
    if (data == MAP_FAILED) {
        ThrowInfo(ErrorCode::MmapError,
                  "failed to map: {}, map_size={}",
                  strerror(errno),
                  file_size_);
    }
    auto unmap = folly::makeGuard([&] { munmap(data, file_size_); });
    co_await file_.CloseAsync();
    unmap.dismiss();
    co_return static_cast<char*>(data);
}

namespace {
std::mutex config_mutex;
FileWriterConfig writer_config;
}  // namespace

void
FileWriterConfig::Configure(WriteMode mode, size_t buffer_size) {
    if (mode != WriteMode::BUFFERED && mode != WriteMode::DIRECT) {
        LOG_WARN(
            "Invalid write mode: {}, expected: BUFFERED or DIRECT, "
            "set to BUFFERED",
            static_cast<int>(mode));
        mode = WriteMode::BUFFERED;
    }
    buffer_size = NormalizeBufferSize(buffer_size);
    {
        std::lock_guard lock(config_mutex);
        writer_config = {mode, buffer_size};
    }
    LOG_INFO("Configured file writer: mode={}, effectiveBufferSizeKiB={}",
             mode == WriteMode::DIRECT ? "direct" : "buffered",
             buffer_size / 1024);
}

size_t
FileWriterConfig::NormalizeBufferSize(size_t buffer_size) {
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

FileWriterConfig
FileWriterConfig::Get() {
    std::lock_guard lock(config_mutex);
    return writer_config;
}

}  // namespace milvus::storage
