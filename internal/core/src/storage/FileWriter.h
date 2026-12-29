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
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "pb/common.pb.h"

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
        const auto per_period = [refill_period_us](int64_t rate) {
            const auto bytes =
                static_cast<__int128>(rate) * refill_period_us / 1000000;
            return static_cast<int64_t>(std::clamp<__int128>(
                bytes, 1, std::numeric_limits<int64_t>::max()));
        };
        const auto refill_bytes = per_period(avg_bps);
        const auto expire_periods = per_period(max_burst_bps) / refill_bytes;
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

    // After repeated misses, borrow one refill or one aligned block.
    // All limited priorities repay the same outstanding advance.
    size_t
    TryAdvance(size_t bytes, size_t alignment, Priority priority);

    size_t
    GetRateLimitPeriod() const {
        std::lock_guard lock(mutex_);
        return refill_period_us_;
    }

    WriteRateLimiter(const WriteRateLimiter&) = delete;
    WriteRateLimiter&
    operator=(const WriteRateLimiter&) = delete;

    ~WriteRateLimiter() = default;

 private:
    WriteRateLimiter() = default;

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

/**
 * FileWriter is a class that sequentially writes data to new files, designed
 * specifically for saving temporary data downloaded from remote storage. It
 * supports both buffered and direct I/O. All methods execute synchronously on
 * the calling thread. FileWriter is not thread-safe, so you should take care of
 * the thread safety when using the same FileWriter object in multiple threads.
 * For now, only QueryNode uses FileWriter to write data to files. If you want
 * to use it in DataNode, you need to add it to the configuration.
 *
 * The basic usage is:
 *
 * auto file_writer = FileWriter("path/to/file", io::Priority::MIDDLE);
 * file_writer.Write(data, size);
 * ...
 * file_writer.Write(data, size);
 * file_writer.Finish();
 */
class FileWriter {
 public:
    enum class WriteMode : uint8_t { BUFFERED = 0, DIRECT = 1 };

    static constexpr size_t ALIGNMENT_BYTES = 4096;
    static constexpr size_t ALIGNMENT_MASK = ALIGNMENT_BYTES - 1;
    static constexpr size_t MAX_BUFFER_SIZE = 64 * 1024 * 1024;  // 64MB
    static constexpr size_t MIN_BUFFER_SIZE = 4 * 1024;          // 4KB
    static constexpr size_t DEFAULT_BUFFER_SIZE = 64 * 1024;     // 64KB
    // for rate limiter
    static constexpr int MAX_EMPTY_LOOPS = 20;
    static constexpr int64_t MAX_WAIT_US = 5000000;  // 5s

    // Deferred loads can reserve a capacity before the global defaults change.
    explicit FileWriter(
        std::string filename,
        io::Priority priority = io::Priority::MIDDLE,
        std::optional<size_t> reserved_buffer_size = std::nullopt);

    ~FileWriter();

    // Synchronously appends bytes on the calling thread.
    void
    SetFdatasyncOnFinish();

    void
    Write(const void* data, size_t size);

    // Flushes pending bytes, closes the file, and returns its logical size.
    size_t
    Finish();

    // Publish the mode and per-writer buffer size in bytes for new writers.
    static void
    Configure(WriteMode mode, size_t buffer_size);

    static WriteMode
    GetMode();

    static size_t
    GetBufferSize();

 private:
    friend class FileWriterTestAccessor;

    void
    WriteInternal(const void* data, size_t nbyte);

    void
    SyncFileData();

    void
    FlushWithDirectIO();

    void
    FlushWithBufferedIO();

    bool
    PositionedWrite(const void* data, size_t nbyte, size_t file_offset);

    void
    PositionedWriteWithCheck(const void* data,
                             size_t nbyte,
                             size_t file_offset);

    void
    Cleanup() noexcept;

    int fd_{-1};
    std::string filename_{""};
    size_t file_size_{0};

    // for direct io
    bool use_direct_io_{false};
    void* aligned_buf_{nullptr};
    size_t capacity_{0};
    size_t offset_{0};
    bool fdatasync_on_finish_{false};
    // set when a write, truncate or sync failed: the file's contents are no
    // longer what the caller wrote, so Finish() must not report success
    bool write_failed_{false};
    // Used by FileWriterTestAccessor to block the sync point deterministically.
    std::function<int()> sync_file_data_hook_for_test_;

    static size_t
    NormalizeBufferSize(size_t buffer_size);

    static std::mutex config_mutex_;
    static WriteMode
        mode_;  // The write mode, which can be 'buffered' (default) or 'direct'.
    static size_t buffer_size_;

    // for rate limiter
    io::Priority priority_;
    io::WriteRateLimiter& rate_limiter_;
};

class PositionedFileWriter {
 public:
    // A specified mode is pinned for this file. Otherwise retain the existing
    // priority/global policy (HIGH is buffered; other priorities use GetMode()).
    explicit PositionedFileWriter(
        std::string filename,
        size_t file_size,
        io::Priority priority = io::Priority::MIDDLE,
        std::optional<FileWriter::WriteMode> mode = std::nullopt);

    ~PositionedFileWriter();

    PositionedFileWriter(const PositionedFileWriter&) = delete;
    PositionedFileWriter&
    operator=(const PositionedFileWriter&) = delete;

    void
    WriteAt(size_t file_offset, const void* data, size_t size);

    size_t
    Finish();

 private:
    void
    WriteBufferedAt(size_t file_offset, const void* data, size_t size);

    void
    WriteDirectAlignedAt(size_t file_offset, const void* data, size_t size);

    void
    Cleanup() noexcept;

    int fd_{-1};
    std::string filename_{""};
    size_t file_size_{0};
    FileWriter::WriteMode mode_{FileWriter::WriteMode::BUFFERED};
    bool use_direct_io_{false};
    bool finished_{false};

    io::Priority priority_;
    io::WriteRateLimiter& rate_limiter_;
};

}  // namespace milvus::storage
