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
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

#include "common/FastMem.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/CurrentExecutor.h"
#include "folly/coro/Sleep.h"
#include "folly/coro/WithCancellation.h"
#include "storage/FileWriter.h"
#include "storage/LoadScheduling.h"
#include "storage/LocalFileIOPool.h"

namespace milvus::storage {
namespace {

void
CheckCancelled(const folly::CancellationToken& token) {
    if (token.isCancellationRequested())
        ThrowInfo(ErrorCode::FollyCancel, "Local file write cancelled");
}

LoadSchedulingPriority
WorkerPriority(io::Priority priority) noexcept {
    return priority == io::Priority::LOW ? LoadSchedulingPriority::Low
                                         : LoadSchedulingPriority::High;
}

// Rate waits and cooperative yields resume on the selected executor.
template <typename T>
folly::coro::Task<T>
RunOnWorker(io::Priority priority, folly::coro::Task<T> operation) {
    const auto* caller = co_await folly::coro::co_current_executor;
    auto worker = ResolveLoadExecutor(
        LocalFileIOPool::GetInstance().GetExecutor(),
        ResolveLoadSchedulingPriority(caller, WorkerPriority(priority)),
        GetLoadSequence(caller));
    co_return co_await folly::coro::co_withExecutor(std::move(worker),
                                                    std::move(operation));
}

std::unique_ptr<void, decltype(&std::free)>
AllocateBuffer(size_t size) {
    AssertInfo(size != 0 && (size & FileWriter::ALIGNMENT_MASK) == 0,
               "Invalid aligned buffer size: {}",
               size);
    auto* buffer = std::aligned_alloc(FileWriter::ALIGNMENT_BYTES, size);
    if (!buffer)
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "Failed to allocate aligned buffer of size {}",
                  size);
    return {buffer, &std::free};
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

detail::FileHandle::FileHandle(std::string filename,
                               io::Priority priority,
                               bool direct)
    : filename_(std::move(filename)), priority_(priority), direct_(direct) {
}

int
detail::FileHandle::OpenFlags() const {
    int flags = O_CREAT | O_RDWR | O_TRUNC;
#ifndef __APPLE__
    if (direct_)
        flags |= O_DIRECT;
#endif
    return flags;
}

void
detail::FileHandle::Open() {
    const int fd = ::open(filename_.c_str(), OpenFlags(), S_IRUSR | S_IWUSR);
    SetOpenResult(fd < 0 ? -errno : fd);
}

folly::coro::Task<void>
detail::FileHandle::OpenAsync(AsyncFileIO::Backend backend) {
    const auto& token = co_await folly::coro::co_current_cancellation_token;
    const auto* caller = co_await folly::coro::co_current_executor;
    io_ = AsyncFileIO(
        backend,
        {ResolveLoadSchedulingPriority(caller, WorkerPriority(priority_)),
         GetLoadSequence(caller)});
    const int fd = co_await io_.Open(filename_.c_str(), OpenFlags());
    if (fd == -ECANCELED)
        CheckCancelled(token);
    SetOpenResult(fd);
}

void
detail::FileHandle::SetOpenResult(int fd) {
    if (fd < 0) {
        ThrowInfo(ErrorCode::FileCreateFailed,
                  "Failed to open file: {}, error: {}",
                  filename_,
                  strerror(-fd));
    }
    fd_ = fd;
#ifdef __APPLE__
    if (direct_ && fcntl(fd_, F_NOCACHE, 1) == -1) {
        const int error = errno;
        ThrowInfo(ErrorCode::FileCreateFailed,
                  "Failed to set F_NOCACHE on file: {}, error: {}",
                  filename_,
                  strerror(error));
    }
#endif
}

detail::FileHandle::~FileHandle() {
    Close();
}

int
detail::FileHandle::Close() noexcept {
    if (fd_ != -1 && ::close(std::exchange(fd_, -1)) != 0)
        return -errno;
    return 0;
}

void
detail::FileHandle::CheckCloseResult(int result) const {
    if (result < 0) {
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to close file: {}, error: {}",
                  filename_,
                  strerror(-result));
    }
}

int
detail::FileHandle::TruncateAndClose(size_t size) {
    if (::ftruncate(fd_, size) != 0) {
        const int error = errno;
        Close();
        ThrowInfo(ErrorCode::FileWriteFailed,
                  "Failed to truncate file: {}, error: {}",
                  filename_,
                  strerror(error));
    }
    return Close();
}

void
detail::FileHandle::WriteAll(size_t file_offset,
                             const void* data,
                             size_t size) const {
    auto* src = static_cast<const char*>(data);
    while (size) {
        const auto done = ::pwrite(fd_, src, size, file_offset);
        if (done < 0 && errno == EINTR)
            continue;
        if (done <= 0) {
            const int error = done == 0 ? EIO : errno;
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Failed to write to file: {}, error: {}",
                      filename_,
                      strerror(error));
        }
        size -= done;
        file_offset += done;
        src += done;
    }
}

folly::coro::Task<void>
detail::FileHandle::WriteAt(size_t file_offset,
                            const void* data,
                            size_t nbyte,
                            const AsyncFileIO* ring) const {
    const size_t alignment_bytes = direct_ ? FileWriter::ALIGNMENT_BYTES : 1;
    auto& rate_limiter = io::WriteRateLimiter::GetInstance();
    const auto& token = co_await folly::coro::co_current_cancellation_token;
    const bool unaligned = direct_ && (reinterpret_cast<uintptr_t>(data) &
                                       FileWriter::ALIGNMENT_MASK);
    constexpr size_t kMaxScratchBytes = 512 * 1024;
    size_t scratch_size = 0;
    std::unique_ptr<void, decltype(&std::free)> scratch(nullptr, &std::free);
    int32_t empty_loops = 0;
    int64_t total_wait_us = 0;
    while (nbyte != 0) {
        CheckCancelled(token);
        // Borrow aligned prefixes. Only the final partial block needs padding.
        auto request = nbyte;
        if (direct_) {
            request = unaligned ? std::min(kMaxScratchBytes,
                                           RoundUpToAlignment(nbyte))
                                : std::max(alignment_bytes,
                                           nbyte & ~FileWriter::ALIGNMENT_MASK);
        }
        // The ring reports a signed int byte count per submission.
        if (ring)
            request = std::min(request, FileWriter::MAX_BUFFER_SIZE);
        auto allowed_bytes =
            rate_limiter.Acquire(request, alignment_bytes, priority_);
        if (allowed_bytes == 0) {
            ++empty_loops;
            if (empty_loops > FileWriter::MAX_EMPTY_LOOPS ||
                total_wait_us > FileWriter::MAX_WAIT_US) {
                allowed_bytes = rate_limiter.TryAdvance(
                    request, alignment_bytes, priority_);
                empty_loops = 0;
                total_wait_us = 0;
                if (!allowed_bytes)
                    continue;
            } else {
                const auto period = std::min<size_t>(
                    rate_limiter.GetRateLimitPeriod(), FileWriter::MAX_WAIT_US);
                const int64_t wait_us = std::min<int64_t>(
                    FileWriter::MAX_WAIT_US, period << (empty_loops / 10));
                scratch.reset();
                try {
                    co_await folly::coro::sleep(
                        std::chrono::microseconds(wait_us));
                } catch (const folly::OperationCancelled&) {
                    ThrowInfo(ErrorCode::FollyCancel,
                              "File write cancelled during rate wait");
                }
                total_wait_us += wait_us;
                continue;
            }
        }
        const auto bytes = std::min(allowed_bytes, nbyte);
        const void* src = data;
        if (unaligned || bytes < allowed_bytes) {
            if (!scratch || scratch_size < allowed_bytes) {
                scratch.reset();
                scratch = AllocateBuffer(allowed_bytes);
                scratch_size = allowed_bytes;
            }
            std::memcpy(scratch.get(), data, bytes);
            if (bytes < allowed_bytes)
                std::memset(static_cast<char*>(scratch.get()) + bytes,
                            0,
                            allowed_bytes - bytes);
            src = scratch.get();
        }
        if (ring) {
            auto remaining =
                std::span(static_cast<const std::byte*>(src), allowed_bytes);
            size_t offset = file_offset;
            while (!remaining.empty()) {
                // Short writes and EINTR reuse the rest of this rate grant.
                const int result =
                    co_await ring->WriteAt(fd_, offset, remaining);
                if (result == -EINTR)
                    continue;
                if (result == -ECANCELED)
                    CheckCancelled(token);
                if (result <= 0) {
                    ThrowInfo(ErrorCode::FileWriteFailed,
                              "Failed to write to file: {}, error: {}",
                              filename_,
                              strerror(result == 0 ? EIO : -result));
                }
                remaining = remaining.subspan(result);
                offset += result;
            }
        } else {
            WriteAll(file_offset, src, allowed_bytes);
        }
        CheckCancelled(token);
        empty_loops = 0;
        total_wait_us = 0;
        file_offset += allowed_bytes;
        nbyte -= bytes;
        data = static_cast<const char*>(data) + bytes;
    }
}

SequentialFileWriter::Settings
SequentialFileWriter::GetSettings(std::optional<size_t> reserved_buffer_size) {
    std::lock_guard lock(config_mutex_);
    return {mode_, reserved_buffer_size.value_or(buffer_size_)};
}

SequentialFileWriter::SequentialFileWriter(
    std::string filename,
    io::Priority priority,
    std::optional<size_t> reserved_buffer_size)
    : SequentialFileWriter(
          std::move(filename), priority, GetSettings(reserved_buffer_size)) {
    file_.Open();
}

SequentialFileWriter::SequentialFileWriter(std::string filename,
                                           io::Priority priority,
                                           Settings settings)
    : capacity_(settings.capacity),
      buffer_(AllocateBuffer(capacity_)),
      file_(std::move(filename),
            priority,
            priority != io::Priority::HIGH &&
                settings.mode == WriteMode::DIRECT) {
}

folly::coro::Task<std::unique_ptr<SequentialFileWriter>>
SequentialFileWriter::OpenAsync(std::string filename,
                                io::Priority priority,
                                AsyncFileIO::Backend backend,
                                std::optional<size_t> reserved_buffer_size) {
    CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    auto writer =
        std::unique_ptr<SequentialFileWriter>(new SequentialFileWriter(
            std::move(filename), priority, GetSettings(reserved_buffer_size)));
    co_await writer->file_.OpenAsync(backend);
    co_return writer;
}

void
SequentialFileWriter::SetFdatasyncOnFinish() {
    fdatasync_on_finish_ = true;
}

void
SequentialFileWriter::FailAppend() {
    // A partial append leaves no safe offset for resuming the stream.
    write_failed_ = true;
    file_.Close();
    buffer_.reset();
}

void
SequentialFileWriter::CheckAppendSize(size_t bytes) const {
    AssertInfo(bytes <= static_cast<size_t>(std::numeric_limits<off_t>::max()) -
                            file_size_,
               "Append exceeds off_t range: {}",
               file_.filename_);
}

folly::coro::Task<void>
SequentialFileWriter::AppendBlock(const void* data,
                                  size_t size,
                                  const AsyncFileIO* ring) {
    const auto bytes = file_.direct_ ? RoundUpToAlignment(size) : size;
    if (bytes > size)
        std::memset(static_cast<char*>(buffer_.get()) + size, 0, bytes - size);
    CheckAppendSize(bytes);
    co_await file_.WriteAt(file_size_, data, bytes, ring);
    file_size_ += size;
    buffered_ = 0;
}

bool
SequentialFileWriter::TryBuffer(const void* data, size_t size) {
    AssertInfo(file_.fd_ != -1, "File is not open: {}", file_.filename_);
    if (!size)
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
    CheckCancelled(token);
    if (TryBuffer(data, size))
        return;
    std::span input(static_cast<const char*>(data), size);
    try {
        while (!input.empty()) {
            if (io::WriteRateLimiter::GetInstance().IsLimited(file_.priority_))
                return folly::coro::blockingWait(
                    folly::coro::co_withCancellation(token,
                                                     WriteBlocks(input)));
            auto block = NextBlock(input);
            if (block.empty())
                return;
            CheckAppendSize(block.size());
            file_.WriteAll(file_size_, block.data(), block.size());
            file_size_ += block.size();
            buffered_ = 0;
            CheckCancelled(token);
        }
    } catch (...) {
        FailAppend();
        throw;
    }
}

folly::coro::Task<void>
SequentialFileWriter::WriteAsync(const void* data, size_t size) {
    CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    if (TryBuffer(data, size))
        co_return;
    std::span input(static_cast<const char*>(data), size);
    if (auto* ring = file_.Ring())
        co_await WriteBlocks(input, ring);
    else
        co_await RunOnWorker(file_.priority_, WriteBlocks(input));
}

folly::coro::Task<void>
SequentialFileWriter::WriteBlocks(std::span<const char> input,
                                  const AsyncFileIO* ring) {
    // Guard the whole append, including allocation of each coroutine frame.
    auto fail = folly::makeGuard([&] { FailAppend(); });
    constexpr size_t kBlocksPerTurn = 256;
    size_t blocks = 0;
    while (!input.empty()) {
        auto block = NextBlock(input);
        if (block.empty())
            break;
        co_await AppendBlock(block.data(), block.size(), ring);
        // GCC can retain a native stack frame per ready await at -O0.
        if (++blocks == kBlocksPerTurn && !input.empty()) {
            blocks = 0;
            co_await folly::coro::co_reschedule_on_current_executor;
            CheckCancelled(co_await folly::coro::co_current_cancellation_token);
        }
    }
    fail.dismiss();
}

std::span<const char>
SequentialFileWriter::NextBlock(std::span<const char>& input) {
    // Borrow aligned blocks directly. Only copy the unaligned remainder.
    if (!buffered_ && input.size() >= ALIGNMENT_BYTES &&
        (reinterpret_cast<uintptr_t>(input.data()) & ALIGNMENT_MASK) == 0) {
        const auto bytes = std::min(capacity_, input.size() & ~ALIGNMENT_MASK);
        auto block = input.first(bytes);
        input = input.subspan(bytes);
        return block;
    }
    const auto bytes = std::min(input.size(), capacity_ - buffered_);
    auto* buffer = static_cast<char*>(buffer_.get());
    if (bytes) {
        milvus::fastmem::FastMemcpy(buffer + buffered_, input.data(), bytes);
        buffered_ += bytes;
        input = input.subspan(bytes);
    }
    if (buffered_ < capacity_)
        return {};
    return {buffer, buffered_};
}

int
SequentialFileWriter::SyncFileData() {
    int ret;
    if (sync_file_data_hook_for_test_) {
        ret = sync_file_data_hook_for_test_();
    } else {
#ifdef __APPLE__
        ret = fsync(file_.fd_);
#else
        ret = fdatasync(file_.fd_);
#endif
    }
    return ret == 0 ? 0 : -errno;
}

size_t
SequentialFileWriter::Finish(const folly::CancellationToken& token) {
    return folly::coro::blockingWait(
        folly::coro::co_withCancellation(token, FinishImpl(nullptr)));
}

folly::coro::Task<size_t>
SequentialFileWriter::FinishAsync() {
    if (auto* ring = file_.Ring())
        return FinishImpl(ring);
    return RunOnWorker(file_.priority_, FinishImpl(nullptr));
}

folly::coro::Task<size_t>
SequentialFileWriter::FinishImpl(const AsyncFileIO* ring) {
    CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    AssertInfo(!write_failed_,
               "Cannot finish file {}: an earlier write to it failed",
               file_.filename_);
    if (file_.fd_ == -1)
        co_return file_size_;
    auto fail = folly::makeGuard([&] { FailAppend(); });
    if (buffered_)
        co_await AppendBlock(buffer_.get(), buffered_, ring);
    if (fdatasync_on_finish_ && !file_.direct_ && file_size_) {
        int result;
        do {
            result = ring ? co_await ring->SyncData(file_.fd_) : SyncFileData();
        } while (result == -EINTR);
        if (result < 0)
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "Failed to sync file data: {}, error: {}",
                      file_.filename_,
                      strerror(-result));
    }
    buffer_.reset();
    int result;
    if (file_.direct_ && (file_size_ & ALIGNMENT_MASK)) {
        // ftruncate is blocking. Reuse the close worker for both syscalls.
        auto trim = [&] { result = file_.TruncateAndClose(file_size_); };
        if (ring)
            co_await RunLocalFileIOAsync(trim, WorkerPriority(file_.priority_));
        else
            trim();
    } else {
        result = ring ? co_await ring->Close(file_.fd_) : file_.Close();
    }
    fail.dismiss();
    file_.CheckCloseResult(result);
    co_return file_size_;
}

namespace {

size_t
CheckedFileSize(size_t size) {
    AssertInfo(size <= static_cast<size_t>(std::numeric_limits<off_t>::max()),
               "File size {} exceeds off_t range",
               size);
    return size;
}

}  // namespace

PositionedFileWriter::PositionedFileWriter(
    std::string filename,
    size_t file_size,
    io::Priority priority,
    std::optional<FileWriter::WriteMode> mode)
    : PositionedFileWriter(
          DeferOpen{}, std::move(filename), file_size, priority, mode) {
    file_.Open();
}

PositionedFileWriter::PositionedFileWriter(
    DeferOpen,
    std::string filename,
    size_t file_size,
    io::Priority priority,
    std::optional<FileWriter::WriteMode> mode)
    : file_size_(CheckedFileSize(file_size)),
      file_(std::move(filename),
            priority,
            mode ? *mode == FileWriter::WriteMode::DIRECT
                 : priority != io::Priority::HIGH &&
                       FileWriter::GetMode() == FileWriter::WriteMode::DIRECT) {
}

folly::coro::Task<std::unique_ptr<PositionedFileWriter>>
PositionedFileWriter::OpenAsync(std::string filename,
                                size_t file_size,
                                io::Priority priority,
                                AsyncFileIO::Backend backend,
                                std::optional<FileWriter::WriteMode> mode) {
    CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    auto writer =
        std::unique_ptr<PositionedFileWriter>(new PositionedFileWriter(
            DeferOpen{}, std::move(filename), file_size, priority, mode));
    co_await writer->file_.OpenAsync(backend);
    co_return writer;
}

void
PositionedFileWriter::ValidateWrite(size_t file_offset,
                                    const void* data,
                                    size_t size) const {
    AssertInfo(file_.fd_ != -1, "File is not open: {}", file_.filename_);
    if (!size)
        return;
    AssertInfo(
        data != nullptr, "Cannot write null data to file: {}", file_.filename_);
    AssertInfo(
        file_offset <= file_size_ && size <= file_size_ - file_offset,
        "Positioned write exceeds file size: offset {}, size {}, file size {}",
        file_offset,
        size,
        file_size_);
    if (!file_.direct_)
        return;
    AssertInfo((file_offset & FileWriter::ALIGNMENT_MASK) == 0,
               "Direct positioned write offset must be {}-byte aligned, got {}",
               FileWriter::ALIGNMENT_BYTES,
               file_offset);
    AssertInfo(
        !(size & FileWriter::ALIGNMENT_MASK) ||
            file_offset + size == file_size_,
        "Unaligned direct write must end at file size {}, offset {}, size {}",
        file_size_,
        file_offset,
        size);
    const auto bytes = RoundUpToAlignment(size);
    AssertInfo(bytes <= static_cast<size_t>(std::numeric_limits<off_t>::max()) -
                            file_offset,
               "Padded write exceeds off_t range: {}",
               file_.filename_);
}

void
PositionedFileWriter::WriteAt(size_t file_offset,
                              const void* data,
                              size_t size,
                              const folly::CancellationToken& token) {
    CheckCancelled(token);
    ValidateWrite(file_offset, data, size);
    const bool needs_copy =
        file_.direct_ &&
        ((reinterpret_cast<uintptr_t>(data) & FileWriter::ALIGNMENT_MASK) ||
         (size & FileWriter::ALIGNMENT_MASK));
    if (needs_copy ||
        io::WriteRateLimiter::GetInstance().IsLimited(file_.priority_))
        return folly::coro::blockingWait(folly::coro::co_withCancellation(
            token, file_.WriteAt(file_offset, data, size)));
    file_.WriteAll(file_offset, data, size);
}

folly::coro::Task<void>
PositionedFileWriter::WriteAtAsync(size_t file_offset,
                                   const void* data,
                                   size_t size) {
    CheckCancelled(co_await folly::coro::co_current_cancellation_token);
    ValidateWrite(file_offset, data, size);
    if (auto* ring = file_.Ring())
        co_await file_.WriteAt(file_offset, data, size, ring);
    else
        co_await RunOnWorker(file_.priority_,
                             file_.WriteAt(file_offset, data, size));
}

size_t
PositionedFileWriter::Finish() {
    AssertInfo(file_.fd_ != -1, "Finish() has already been called");
    file_.CheckCloseResult(file_.TruncateAndClose(file_size_));
    return file_size_;
}

folly::coro::Task<size_t>
PositionedFileWriter::FinishAsync() {
    const auto& token = co_await folly::coro::co_current_cancellation_token;
    co_await RunLocalFileIOAsync(
        [&] {
            CheckCancelled(token);
            Finish();
        },
        WorkerPriority(file_.priority_));
    co_return file_size_;
}

std::mutex SequentialFileWriter::config_mutex_;
SequentialFileWriter::WriteMode SequentialFileWriter::mode_ =
    SequentialFileWriter::WriteMode::BUFFERED;
size_t SequentialFileWriter::buffer_size_ = DEFAULT_BUFFER_SIZE;

void
SequentialFileWriter::Configure(WriteMode mode, size_t buffer_size) {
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
SequentialFileWriter::NormalizeBufferSize(size_t buffer_size) {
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

SequentialFileWriter::WriteMode
SequentialFileWriter::GetMode() {
    std::lock_guard lock(config_mutex_);
    return mode_;
}

size_t
SequentialFileWriter::GetBufferSize() {
    std::lock_guard lock(config_mutex_);
    return buffer_size_;
}

}  // namespace milvus::storage
