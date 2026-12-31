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

#include <cstddef>
#include <cstdint>
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/Types.h"
#include "exec/expression/EntryPool.h"

namespace milvus {
namespace exec {
class ExprCacheFlightCoordinator;

// Forward declarations for backend types
class EntryPool;
class DiskSlotFile;
class ExprCacheDiskBudget;
class ExprCacheMaterializationBudgetState;
class ExprCacheMemoryBudget;
class ExprCacheTestPeer;

// Run only optional expression-cache work through this boundary. Callers must
// keep source-of-truth expression evaluation outside the callback so cache
// allocation, lookup, or storage failures can be ignored without hiding real
// query failures.
template <typename Fn>
bool
RunExprCacheBestEffort(Fn&& operation) noexcept {
    try {
        std::forward<Fn>(operation)();
        return true;
    } catch (...) {
        return false;
    }
}

// Lightweight frequency tracker using direct-mapped counter array.
// Used for cache admission control: only cache keys seen >= threshold times.
// Approximate — hash collisions cause shared counters, which is acceptable.
class FrequencyTracker {
 public:
    // Record a cache-key hash and return whether it has reached the threshold.
    bool
    RecordAndCheck(uint64_t key_hash, uint8_t threshold) {
        if (threshold <= 1) {
            return true;  // no admission control
        }
        size_t slot = key_hash % kNumSlots;
        uint8_t old = counters_[slot].fetch_add(1, std::memory_order_relaxed);
        // Cap at 255 to prevent overflow
        if (old >= 254) {
            counters_[slot].store(254, std::memory_order_relaxed);
        }

        // Periodic decay: every kDecayInterval records, halve all counters.
        uint64_t count = total_records_.fetch_add(1, std::memory_order_relaxed);
        if ((count + 1) % kDecayInterval == 0) {
            Decay();
        }

        return (old + 1) >= threshold;
    }

    void
    Reset() {
        for (auto& c : counters_) {
            c.store(0, std::memory_order_relaxed);
        }
        total_records_.store(0, std::memory_order_relaxed);
    }

 private:
    void
    Decay() {
        for (auto& c : counters_) {
            uint8_t val = c.load(std::memory_order_relaxed);
            c.store(val / 2, std::memory_order_relaxed);
        }
    }

    static constexpr size_t kNumSlots = 256 * 1024;  // 256K slots = 256 KiB
    static constexpr uint64_t kDecayInterval =
        10000;  // decay every 10K records

    std::atomic<uint8_t> counters_[kNumSlots]{};
    std::atomic<uint64_t> total_records_{0};
};

// Cache mode: Memory (EntryPool) or Disk (DiskSlotFile).
enum class CacheMode { Memory, Disk };

// Configuration for ExprResCacheManager.
struct CacheConfig {
    CacheMode mode{CacheMode::Disk};
    uint8_t admission_threshold{2};
    // Full bitmap pairs materialized by cache hits and raw-expression capture.
    // This heap budget is shared by memory and disk modes.
    size_t materialization_max_bytes{256ULL * 1024 * 1024};
    // Memory mode
    size_t mem_max_bytes{256ULL * 1024 * 1024};
    bool compression_enabled{true};
    int64_t mem_min_eval_duration_us{1000};
    // Disk mode
    std::string disk_base_path;
    uint64_t disk_max_bytes{10ULL * 1024 * 1024 * 1024};
    uint64_t disk_max_file_size{256ULL * 1024 * 1024};
    int64_t disk_min_eval_duration_us{1000};

    bool
    PassesLatencyGate(std::optional<int64_t> duration_us) const {
        const auto minimum = mode == CacheMode::Memory
                                 ? mem_min_eval_duration_us
                                 : disk_min_eval_duration_us;
        return !duration_us || *duration_us >= minimum;
    }
};

// Process-level expression result cache with mode dispatch.
// Routes to EntryPool (memory mode) or per-segment DiskSlotFile (disk mode).
class ExprResCacheManager {
 public:
    // A move-only reservation for one full result/validity bitmap pair.
    // Destruction returns the reserved bytes to the process-level budget.
    class MaterializationLease {
     public:
        MaterializationLease() = default;
        MaterializationLease(const MaterializationLease&) = delete;
        MaterializationLease&
        operator=(const MaterializationLease&) = delete;
        MaterializationLease(MaterializationLease&& other) noexcept;
        MaterializationLease&
        operator=(MaterializationLease&& other) noexcept;
        ~MaterializationLease();

        void
        Release();

     private:
        friend class ExprResCacheManager;

        MaterializationLease(
            std::shared_ptr<ExprCacheMaterializationBudgetState> budget,
            size_t bytes);

        std::shared_ptr<ExprCacheMaterializationBudgetState> budget_;
        size_t bytes_{0};
    };

    enum class LookupResult {
        Hit,
        Miss,
        ResourceLimit,
    };

    struct Key {
        int64_t segment_id{0};
        ExprCacheSignature signature;
        ExprCacheGenerationPtr generation;

        ExprCacheSegmentKey
        SegmentKey() const {
            return {segment_id, generation ? generation->id : 0};
        }

        bool
        operator==(const Key& other) const {
            return SegmentKey() == other.SegmentKey() &&
                   signature == other.signature;
        }
    };

    struct KeyHasher {
        size_t
        operator()(const Key& k) const noexcept {
            ExprCacheSignatureHasher h2;
            return ExprCacheSegmentKeyHasher{}(k.SegmentKey()) ^
                   h2(k.signature);
        }
    };

    struct Value {
        std::shared_ptr<TargetBitmap> result;        // filter result bits
        std::shared_ptr<TargetBitmap> valid_result;  // valid bits
        int64_t active_count{0};                     // active count when cached
        size_t bytes{0};  // approximate size in bytes
        // An untimed evaluation skips the cost check. Measured sub-microsecond
        // evaluations have duration zero and still participate in admission.
        std::optional<int64_t> eval_duration_us;
    };

    // A forward-admission decision for batched evaluators that need to know
    // whether a miss is frequent enough before allocating full-segment capture
    // buffers. Tickets are valid only for the config epoch, full cache key,
    // and active count that produced them.
    struct AdmissionTicket {
        uint64_t config_epoch{0};
        uint64_t key_hash{0};  // Includes active_count, unlike the storage Key.
        bool admitted{false};
        // Zero denotes the existing leaf and two-stage policy.
        uint64_t whole_filter_epoch{0};
    };

 public:
    static ExprResCacheManager&
    Instance();
    ~ExprResCacheManager();

    ExprCacheFlightCoordinator&
    Flights() {
        return *flights_;
    }

    uint64_t
    ConfigEpoch() const {
        return config_epoch_.load(std::memory_order_acquire);
    }
    static void
    SetEnabled(bool enabled);
    static bool
    IsEnabled() noexcept;

    // Zero disables ordinary whole-filter reads and writes. The independent
    // epoch rejects stale observations on refresh without cooling leaf entries.
    static uint64_t
    WholeFilterEpoch() noexcept {
        return whole_filter_epoch_.load(std::memory_order_acquire);
    }

    static void
    ConfigureWholeFilter(uint8_t threshold);

    // Configure the cache mode and parameters.
    bool
    SetConfig(const CacheConfig& config);

    CacheMode
    GetMode() const;

    // Both backends support only sealed snapshots.
    bool
    CanCacheSegment(SegmentType segment_type) const noexcept;

    // Backward-compatible shim: maps old SetDiskConfig parameters to CacheConfig.
    void
    SetDiskConfig(const std::string& base_path,
                  uint64_t max_total_size,
                  uint64_t max_segment_file_size,
                  bool compression_enabled,
                  uint8_t admission_threshold = 1,
                  int64_t min_eval_duration_us = 0,
                  bool in_memory = false);

    void
    SetCapacityBytes(size_t capacity_bytes);
    size_t
    GetCurrentBytes() const;
    size_t
    GetEntryCount() const;

    // Current full-bitmap bytes retained by cache hits and raw-expression
    // captures. This excludes persistent memory-mode entries.
    size_t
    GetMaterializationBytes() const;

    // Includes reader-held compressed payloads from retired memory backends,
    // even when the active backend is disk.
    size_t
    GetMemoryBytes() const;

    // Non-blocking reservation for one full result/validity pair. Returns no
    // lease when the request would exceed materialization_max_bytes.
    std::optional<MaterializationLease>
    TryAcquireMaterialization(int64_t active_count);

    // Try to get cached value. If found, returns true and fills out_value.
    // NOTE: caller must pre-set out_value.active_count for staleness check.
    bool
    Get(const Key& key, Value& out_value) noexcept;

    // Same lookup with an explicit resource-limit result so batched callers
    // can bypass cache capture rather than turning memory pressure into a miss.
    // Missing or stale entries return Miss without reserving bitmap capacity.
    LookupResult
    GetWithStatus(const Key& key, Value& out_value);

    // Insert or update cache entry. The provided value.result must be non-null.
    void
    Put(const Key& key, const Value& value) noexcept;

    // Observe one real cache-miss evaluation and decide frequency admission
    // before the caller allocates a full-segment result. Count each active-count
    // snapshot separately. Call at most once per physical expression instance,
    // not once per batch. Validate segment eligibility under the same config
    // lock used to stamp the ticket's epoch.
    AdmissionTicket
    ObserveMiss(const Key& key,
                int64_t active_count,
                SegmentType segment_type,
                std::optional<int64_t> eval_duration_us = std::nullopt,
                uint64_t whole_filter_epoch = 0);

    // Put a value using a ticket returned by ObserveMiss. This bypasses only
    // the duplicate frequency check; latency, backend eligibility, capacity,
    // compression, and eviction policies still apply.
    void
    PutAdmitted(const Key& key,
                const Value& value,
                const AdmissionTicket& ticket) noexcept;

    void
    Clear();

    // Retire the token and detach under the cache lock. Online publication
    // must first Retire() the token under its PublishLease, then call this
    // after releasing the lease: even acquiring the cache lock can wait for
    // unrelated I/O. Tokens that never registered backend use skip that lock.
    // No allocation on the retirement path.
    struct RetiredGeneration {
        EntryPool::RetiredEntries memory;
        std::shared_ptr<DiskSlotFile> disk;
        RetiredGeneration();
        RetiredGeneration(RetiredGeneration&&) noexcept;
        ~RetiredGeneration();
    };

    RetiredGeneration
    RetireGeneration(int64_t segment_id,
                     const ExprCacheGenerationPtr& generation);

 private:
    ExprResCacheManager();

    // Keep backend ownership only for the duration of an immediate read.
    // Callers receive the materialized pair rather than a backend handle.
    struct ReadHandle {
        EntryPool::Handle memory;
        std::shared_ptr<DiskSlotFile> disk;
        ExprCacheSignature signature;
        int64_t active_count{0};
        explicit operator bool() const {
            return memory || disk;
        }
    };

    // Acquire ownership without probing disk slots. DiskSlotFile::Get checks
    // the signature and row count before materialization, outside manager locks.
    ReadHandle
    AcquireReadHandle(const Key& key, int64_t active_count);

    LookupResult
    ReadWithStatus(const ReadHandle& handle,
                   Value& out_value,
                   const std::function<void()>& before_decode = {});

    size_t
    GetDiskCurrentBytesLocked() const;

    // No manager locks held by the caller. Reclaim outside locks, then retry
    // the shared reservation; detachment alone never returns disk capacity.
    bool
    TryAcquireDiskBytes(size_t bytes,
                        ExprCacheSegmentKey protected_segment_id,
                        uint64_t epoch);

    // Private injection points for testing disk-put exception safety.
    enum class DiskPutStage {
        ClockAppend,
        ClockIndexInsert,
        ClockUsageInsert,
        FileCreate,
        FilePublish,
        SlotWrite,
        SlotWritten,
    };
    using DiskPutHook = std::function<void(DiskPutStage)>;

    void
    TouchDiskSegment(ExprCacheSegmentKey segment_id, const DiskPutHook& hook);

    void
    TryTouchDiskSegment(ExprCacheSegmentKey segment_id);

    void
    RemoveDiskClockSegment(ExprCacheSegmentKey segment_id);

    void
    RemoveDiskSegmentFile(ExprCacheSegmentKey segment_id,
                          std::vector<std::shared_ptr<DiskSlotFile>>& detached);

    friend class ExprCacheTestPeer;
    friend class ExprCacheFlightTestPeer;
    // The test peer can suspend/fail a real hit before decoding or disk I/O.
    // Public callers use the overload without a callback.
    LookupResult
    GetWithStatus(const Key& key,
                  Value& out_value,
                  const std::function<void()>& before_decode);

    void
    PutInternal(const Key& key,
                const Value& value,
                const AdmissionTicket* ticket,
                const DiskPutHook& hook = {});

    static std::atomic<bool> enabled_;

    mutable std::shared_mutex state_mutex_;
    CacheConfig config_;

    // Memory mode backend
    std::shared_ptr<ExprCacheMemoryBudget> memory_budget_;
    std::unique_ptr<EntryPool> entry_pool_;

    // Disk mode backend
    std::shared_ptr<ExprCacheDiskBudget> disk_budget_;
    mutable std::shared_mutex disk_files_mutex_;
    std::unordered_map<ExprCacheSegmentKey,
                       std::shared_ptr<DiskSlotFile>,
                       ExprCacheSegmentKeyHasher>
        disk_files_;
    // Protected by disk_files_mutex_. Competing puts skip even published files
    // until the creating Put finishes cleanup and removes its key. Keep these
    // markers across Clear/SetConfig until those in-flight puts finish.
    std::unordered_set<ExprCacheSegmentKey, ExprCacheSegmentKeyHasher>
        disk_creating_segments_;
    std::unordered_set<ExprCacheSegmentKey, ExprCacheSegmentKeyHasher>
        disk_ineligible_segments_;
    mutable std::mutex disk_clock_mutex_;
    std::vector<ExprCacheSegmentKey> disk_clock_segments_;
    std::unordered_map<ExprCacheSegmentKey, size_t, ExprCacheSegmentKeyHasher>
        disk_clock_index_;
    std::unordered_map<ExprCacheSegmentKey, uint8_t, ExprCacheSegmentKeyHasher>
        disk_segment_usage_;
    size_t disk_clock_hand_{0};

    FrequencyTracker frequency_tracker_;
    static std::atomic<uint64_t> whole_filter_epoch_;
    uint64_t next_whole_filter_epoch_{1};
    uint8_t whole_filter_threshold_{0};
    std::unique_ptr<FrequencyTracker> whole_filter_tracker_;
    std::shared_ptr<ExprCacheMaterializationBudgetState>
        materialization_budget_;
    std::atomic<uint64_t> config_epoch_{1};
    // Independent of backend/state locks; destroyed before the cache budgets.
    std::unique_ptr<ExprCacheFlightCoordinator> flights_;
};

}  // namespace exec
}  // namespace milvus
