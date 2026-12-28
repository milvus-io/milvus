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

#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "folly/CancellationToken.h"
#include "folly/coro/Task.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "pb/common.pb.h"
#include "storage/AsyncFileIO.h"

namespace milvus {
class ChunkWritePlan;
class MmapChunkTarget;
class ChunkWritePlanTestAccessor;
}  // namespace milvus

namespace milvus::storage {

class FileWriterTestAccessor;

namespace io {
enum class Priority { HIGH = 0, MIDDLE = 1, LOW = 2, NR_PRIORITY = 3 };

inline Priority
GetPriorityFromLoadPriority(milvus::proto::common::LoadPriority priority) {
    return priority == milvus::proto::common::LoadPriority::HIGH
               ? io::Priority::HIGH
               : io::Priority::LOW;
}

class WriteRateLimiter {
 public:
    static constexpr int MAX_EMPTY_LOOPS = 20;
    static constexpr int64_t MAX_WAIT_US = 5000000;  // 5s

    // Retained across partial grants for one logical write; not shared between
    // concurrent writes. Only forced progress resets the accumulated waits.
    struct WaitState {
        int32_t empty_loops{0};
        int64_t total_wait_us{0};
    };

    static WriteRateLimiter&
    GetInstance() {
        static WriteRateLimiter instance;
        return instance;
    }

    // Validates rate settings without changing shared limiter state.
    static void
    ValidateConfig(int64_t refill_period_us,
                   int64_t avg_bps,
                   int64_t max_burst_bps) {
        if (refill_period_us <= 0 || avg_bps <= 0 || max_burst_bps <= 0 ||
            avg_bps > max_burst_bps) {
            // These come from milvus.yaml via initcore (queryNode.segcore.load.localFileIO.rateLimiter.*),
            // never from a request, so this is a server misconfiguration --
            // ConfigInvalid, the same code storage_c.cpp already uses for a bad
            // write-mode string. InvalidParameter carries InputError, which
            // makes the proxy abort cross-replica failover for what is really a
            // deployment error.
            ThrowInfo(ErrorCode::ConfigInvalid,
                      "All parameters must be positive, but got: "
                      "refill_period_us: {}, "
                      "avg_bps: {}, max_burst_bps: {}",
                      refill_period_us,
                      avg_bps,
                      max_burst_bps);
        }
    }

    void
    Configure(int64_t refill_period_us,
              int64_t avg_bps,
              int64_t max_burst_bps,
              int32_t high_priority_ratio,
              int32_t middle_priority_ratio,
              int32_t low_priority_ratio) {
        ValidateConfig(refill_period_us, avg_bps, max_burst_bps);
        refill_period_us = std::max<int64_t>(1000, refill_period_us);
        const auto refill_bytes =
            std::max<int64_t>(1, avg_bps * refill_period_us / 1000000);
        const auto expire_periods = std::max<int64_t>(
            1, max_burst_bps * refill_period_us / 1000000 / refill_bytes);
        const std::array<int32_t, 3> ratios = {
            high_priority_ratio, middle_priority_ratio, low_priority_ratio};

        std::lock_guard lock(mutex_);
        // Pool resizes and watcher registration also apply the limiter settings.
        if (refill_period_us_ == refill_period_us &&
            refill_bytes_per_period_ == refill_bytes &&
            expire_periods_ == expire_periods &&
            std::equal(ratios.begin(), ratios.end(), priority_ratio_.begin())) {
            return;
        }
        refill_period_us_ = refill_period_us;
        refill_bytes_per_period_ = refill_bytes;
        expire_periods_ = expire_periods;
        capacity_ = refill_bytes * expire_periods;
        available_bytes_ = 0;
        advance_bytes_ = 0;
        last_refill_time_ = std::chrono::steady_clock::now();
        for (size_t i = 0; i < ratios.size(); ++i) {
            priority_ratio_[i].store(ratios[i], std::memory_order_relaxed);
        }
        LOG_INFO(
            "Disk rate limiter configured with refill_period_us: {}, "
            "refill_bytes_per_period: {},avg_bps: {}, max_burst_bps: {}, "
            "expire_periods: {}, high_priority_ratio: {}, "
            "middle_priority_ratio: {}, low_priority_ratio: {}",
            refill_period_us_,
            refill_bytes_per_period_,
            avg_bps,
            max_burst_bps,
            expire_periods_,
            high_priority_ratio,
            middle_priority_ratio,
            low_priority_ratio);
    }

    size_t
    Acquire(size_t bytes,
            size_t alignment_bytes = 1,
            Priority priority = Priority::MIDDLE) {
        // Disabled priorities read no bucket state. Recheck under the lock
        // before consuming credit from a possibly reconfigured bucket.
        const auto& configured_ratio =
            priority_ratio_[static_cast<size_t>(priority)];
        if (configured_ratio.load(std::memory_order_relaxed) <= 0) {
            return bytes;
        }

        std::lock_guard lock(mutex_);
        const auto amplification_ratio =
            configured_ratio.load(std::memory_order_relaxed);
        if (amplification_ratio <= 0) {
            return bytes;
        }

        const auto now = std::chrono::steady_clock::now();
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::microseconds>(
                now - last_refill_time_)
                .count();
        const uint64_t periods = elapsed / refill_period_us_;
        const size_t ratio = amplification_ratio;
        // Buffered refills must preserve enough room for the largest aligned
        // charge seen since Configure, even with a smaller burst setting.
        capacity_ =
            std::max(capacity_,
                     alignment_bytes / ratio + (alignment_bytes % ratio != 0));
        if (periods > 0) {
            const size_t refill = refill_bytes_per_period_;
            const size_t needed = capacity_ + advance_bytes_;
            // Cap elapsed credit before multiplication, including after a long idle.
            const auto credit =
                periods > needed / refill ? needed : periods * refill;
            const auto repayment = std::min(credit, advance_bytes_);
            advance_bytes_ -= repayment;
            available_bytes_ =
                std::min(capacity_, available_bytes_ + (credit - repayment));
            last_refill_time_ +=
                std::chrono::microseconds(periods * refill_period_us_);
        }
        auto ret =
            available_bytes_ > bytes / ratio ? bytes : available_bytes_ * ratio;
        ret -= ret % alignment_bytes;
        available_bytes_ -= ret / ratio + (ret % ratio != 0);
        return ret;
    }

    size_t
    GetRateLimitPeriod() const {
        std::lock_guard lock(mutex_);
        return refill_period_us_;
    }

    // After the retry threshold all writers share one advance against future
    // refills. Keep state across partial grants for the entire logical write.
    [[nodiscard]] size_t
    AcquireWithWait(size_t bytes,
                    WaitState& state,
                    size_t alignment_bytes = 1,
                    Priority priority = Priority::MIDDLE,
                    const folly::CancellationToken& token = {});

    // Same grant policy as AcquireWithWait, but suspends instead of sleeping
    // the thread. Borrows state until completion. Cancellation throws
    // OperationCancelled before a grant; granted bytes are not refundable.
    [[nodiscard]] folly::coro::Task<size_t>
    AcquireAsync(size_t bytes,
                 WaitState& state,
                 size_t alignment_bytes = 1,
                 Priority priority = Priority::MIDDLE,
                 folly::CancellationToken cancellation_token = {});

    WriteRateLimiter(const WriteRateLimiter&) = delete;
    WriteRateLimiter&
    operator=(const WriteRateLimiter&) = delete;

    ~WriteRateLimiter() = default;

 private:
    friend class WriteRateLimiterTestAccessor;
    WriteRateLimiter() = default;

    size_t
    TryAdvance(size_t bytes, size_t alignment, Priority priority);

    // Advances the shared retry policy; no duration means force progress and
    // reset the counters, just as the synchronous writer did previously.
    std::optional<std::chrono::microseconds>
    NextWait(WaitState& state, int consecutive_misses) const;

    // Set the default rate limit to a valid, reasonable value.
    // These values should always be overridden by the yaml configuration, but
    // if not, the default can still serve as a reasonable "no-limit" fallback.
    int64_t refill_period_us_ = 100000;                       // 100ms
    int64_t refill_bytes_per_period_ = 1024ll * 1024 * 1024;  // 1GB
    int64_t expire_periods_ = 10;                             // 10 periods
    std::chrono::steady_clock::time_point last_refill_time_ =
        std::chrono::steady_clock::now();
    size_t available_bytes_ = 0;
    size_t capacity_ = refill_bytes_per_period_ * expire_periods_;
    size_t advance_bytes_ = 0;
    std::array<std::atomic<int32_t>, 3> priority_ratio_ = {-1, -1, -1};
    mutable std::mutex mutex_;
};

}  // namespace io

enum class WriteMode : uint8_t { BUFFERED = 0, DIRECT = 1 };

// An explicit mode overrides the priority policy. Otherwise HIGH is
// buffered and other priorities use the configured mode.
struct FileWriterOptions {
    io::Priority priority;
    AsyncFileIO::Backend backend;
    std::optional<WriteMode> mode{};
    std::optional<LoadOrder> order{};
    // Sync buffered data before mapping or closing. Direct I/O skips this step.
    bool fdatasync_on_finish{false};
};

struct FileWriterConfig {
    static constexpr size_t ALIGNMENT_BYTES = 4096;
    static constexpr size_t ALIGNMENT_MASK = ALIGNMENT_BYTES - 1;
    static constexpr size_t MAX_BUFFER_SIZE = 64 * 1024 * 1024;  // 64MB
    static constexpr size_t MIN_BUFFER_SIZE = 4 * 1024;          // 4KB
    static constexpr size_t DEFAULT_BUFFER_SIZE = 64 * 1024;     // 64KB

    WriteMode mode = WriteMode::BUFFERED;
    size_t buffer_size = DEFAULT_BUFFER_SIZE;

    static void
    Configure(WriteMode mode, size_t buffer_size);

    // A writer must see the mode and buffer size from the same update.
    static FileWriterConfig
    Get();

 private:
    static size_t
    NormalizeBufferSize(size_t buffer_size);
};

class PositionedFileWriter;
class SequentialFileWriter;
class AsyncFileWriterTestAccessor;

namespace detail {

class FileHandle {
    friend class storage::PositionedFileWriter;
    friend class storage::SequentialFileWriter;
    friend class storage::FileWriterTestAccessor;
    friend class storage::AsyncFileWriterTestAccessor;
    friend class milvus::ChunkWritePlanTestAccessor;

    FileHandle(std::string filename,
               const FileWriterOptions& options,
               WriteMode configured_mode,
               const folly::Executor* executor);
    ~FileHandle();
    FileHandle(const FileHandle&) = delete;
    FileHandle&
    operator=(const FileHandle&) = delete;

    folly::coro::Task<void>
    RunAsync(folly::coro::Task<void> operation) const;
    void
    CheckCancelled(const folly::CancellationToken& token) const;
    folly::coro::Task<void>
    OpenInlineAsync();
    folly::coro::Task<void>
    BeginFinish(size_t file_size, bool fully_written);
    folly::coro::Task<void>
    CloseAsync();

    void
    WriteInline(size_t offset,
                const void* data,
                size_t size,
                const folly::CancellationToken& token,
                io::WriteRateLimiter::WaitState& waits);

    folly::coro::Task<void>
    WriteAllAsync(size_t offset,
                  const void* data,
                  size_t size,
                  folly::CancellationToken token,
                  io::WriteRateLimiter::WaitState& waits);

    // Per-writer completion injection for short-write/cancellation tests.
    std::function<folly::coro::Task<int>(int, const void*, size_t, size_t)>
        write_hook_for_test_;
    std::function<int()> sync_file_data_hook_for_test_;

    void
    Cleanup() noexcept;

    int fd_{-1};
    const std::string filename_;
    const bool use_direct_io_;
    bool finished_{false};
    const bool fdatasync_on_finish_;
    const AsyncFileIO::Backend async_backend_;
    const LoadOrder order_;

    const io::Priority priority_;
    io::WriteRateLimiter& rate_limiter_;
};

}  // namespace detail

// The caller serializes appends and keeps each input alive until it completes.
class SequentialFileWriter {
 public:
    [[nodiscard]] static std::unique_ptr<SequentialFileWriter>
    Open(std::string filename, FileWriterOptions options);

    [[nodiscard]] static folly::coro::Task<
        std::unique_ptr<SequentialFileWriter>>
    OpenAsync(std::string filename, FileWriterOptions options);

    SequentialFileWriter(const SequentialFileWriter&) = delete;
    SequentialFileWriter&
    operator=(const SequentialFileWriter&) = delete;

    void
    Write(const void* data,
          size_t size,
          const folly::CancellationToken& token = {});

    [[nodiscard]] folly::coro::Task<void>
    WriteAsync(const void* data, size_t size);

    // Return the logical byte count without padding. Only a successful
    // finish can be repeated to retrieve the same count.
    size_t
    Finish(const folly::CancellationToken& token = {});
    [[nodiscard]] folly::coro::Task<size_t>
    FinishAsync();

 private:
    friend class FileWriterTestAccessor;
    friend class AsyncFileWriterTestAccessor;

    SequentialFileWriter(std::string filename,
                         const FileWriterOptions& options,
                         const FileWriterConfig& config,
                         const folly::Executor* executor);
    bool
    TryBuffer(const void* data, size_t size);
    folly::coro::Task<void>
    WriteBlocksAsync(const void* data, size_t size);
    folly::coro::Task<void>
    AppendBlockAsync(const void* data, size_t size);
    folly::coro::Task<void>
    FinishInlineAsync();

    detail::FileHandle file_;
    size_t file_size_{0};
    const size_t capacity_;
    size_t buffered_{0};
    std::unique_ptr<void, decltype(&std::free)> buffer_;
};

class PositionedFileWriter {
 public:
    // The declared length bounds writes but may include holes.
    [[nodiscard]] static std::unique_ptr<PositionedFileWriter>
    Open(std::string filename, size_t file_size, FileWriterOptions options);

    [[nodiscard]] static folly::coro::Task<
        std::unique_ptr<PositionedFileWriter>>
    OpenAsync(std::string filename,
              size_t file_size,
              FileWriterOptions options);

    PositionedFileWriter(const PositionedFileWriter&) = delete;
    PositionedFileWriter&
    operator=(const PositionedFileWriter&) = delete;

    // Borrows this writer and data until completion, including cancellation
    // drain. Concurrent non-overlapping writes are allowed; Finish/destruction
    // must wait for every write. Reports cancellation as ErrorCode::FollyCancel.
    [[nodiscard]] folly::coro::Task<void>
    WriteAtAsync(size_t file_offset,
                 const void* data,
                 size_t size,
                 folly::CancellationToken token = {});

    void
    Finish();

    [[nodiscard]] folly::coro::Task<void>
    FinishAsync();

 private:
    friend class AsyncFileWriterTestAccessor;
    friend class milvus::ChunkWritePlanTestAccessor;
    friend class milvus::MmapChunkTarget;

    // Chunk finalization already owns its worker, including inside blockingWait.
    static folly::coro::Task<std::unique_ptr<PositionedFileWriter>>
    OpenInlineAsync(std::string filename,
                    size_t file_size,
                    FileWriterOptions options);

    folly::coro::Task<void>
    FinishInlineAsync();

    // Borrows the complete plan until all writes drain, including on failure.
    [[nodiscard]] folly::coro::Task<void>
    WriteChunkAsync(const ChunkWritePlan& plan);

    // Only for a complete chunk plan that wrote every byte through file_size.
    // Returns a read-only shared mapping owned by the caller.
    folly::coro::Task<char*>
    FinishAndMapAsync(bool populate);

    PositionedFileWriter(std::string filename,
                         size_t file_size,
                         const FileWriterOptions& options,
                         const folly::Executor* executor);

    bool
    CanWriteWithoutCopy(size_t offset,
                        const void* data,
                        size_t size) const noexcept {
        return !file_.use_direct_io_ ||
               ((offset | reinterpret_cast<uintptr_t>(data) | size) &
                FileWriterConfig::ALIGNMENT_MASK) == 0;
    }

    // One batch per serial write loop. Await each write before reusing it.
    class WriteBatch {
     public:
        explicit WriteBatch(PositionedFileWriter& writer) : writer_(writer) {
        }

        // Reused for assembly and direct I/O padding until the next write.
        std::span<uint8_t>
        Buffer(size_t size);

        // The caller must already be on the blocking file worker.
        void
        WriteAtInline(size_t offset,
                      std::span<const uint8_t> data,
                      const folly::CancellationToken& token);

        [[nodiscard]] folly::coro::Task<void>
        WriteAtAsync(size_t offset,
                     std::span<const uint8_t> data,
                     folly::CancellationToken token);

     private:
        friend class AsyncFileWriterTestAccessor;

        std::span<const uint8_t>
        PrepareWrite(size_t offset, std::span<const uint8_t> data);

        PositionedFileWriter& writer_;
        io::WriteRateLimiter::WaitState waits_;
        std::unique_ptr<void, decltype(&std::free)> buffer_{nullptr, std::free};
        size_t capacity_{0};
    };

    bool
    UsingIoUring() const;

    detail::FileHandle file_;
    const size_t file_size_;
};

}  // namespace milvus::storage
