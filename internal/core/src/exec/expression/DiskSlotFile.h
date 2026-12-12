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

#include <fcntl.h>
#include <unistd.h>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/Types.h"
#include "common/ExprCacheSignature.h"

namespace prometheus {
class Gauge;
}

namespace milvus {
namespace exec {

// Shared across backend rebuilds. Detached files and staged writes retain their
// reservations until the owning file is closed and removed.
class ExprCacheDiskBudget {
 public:
    explicit ExprCacheDiskBudget(size_t capacity);
    bool
    TryAcquire(size_t bytes);
    void
    Release(size_t bytes) noexcept;
    void
    SetCapacity(size_t capacity);
    size_t
    GetUsedBytes() const;

 private:
    mutable std::mutex mutex_;
    size_t capacity_;
    size_t used_{0};
    prometheus::Gauge& gauge_;
};

// Disk-backed expression cache for one sealed segment.
// Fixed-size slots, pread/pwritev IO, Clock eviction.
// No compression — stores raw bitset directly.
// Growing segments are intentionally not supported: slot size is derived from
// the segment row_count at file creation time.
//
// File layout:
//   [FileHeader 64B][slot_0][slot_1]...[slot_N-1]
//
// Each slot has a fixed header (17B) + raw result and validity bitsets.
// Slot size = 17 + 2 * ((row_count + 63) / 64) * 8
// All slots in one file are the same size.

class DiskSlotFile {
 public:
    static constexpr uint32_t kMagic = 0x45584352;  // "EXCR"
    static constexpr uint32_t kVersion = 2;
    static constexpr size_t kFileHeaderSize = 64;
    static constexpr size_t kSlotHeaderSize =
        17;  // sig_hash(8) + active_count(8) + flags(1)

#pragma pack(push, 1)
    struct FileHeader {
        uint32_t magic;
        uint32_t version;
        int64_t segment_id;
        uint32_t slot_size;
        uint32_t num_slots;
        uint32_t used_count;
        char reserved[36];
    };

    struct SlotHeader {
        uint64_t sig_hash;
        int64_t active_count;
        uint8_t flags;  // bit 0 = valid_all_ones
    };
#pragma pack(pop)

    static_assert(sizeof(FileHeader) == 64, "FileHeader must be 64 bytes");
    static_assert(sizeof(SlotHeader) == 17, "SlotHeader must be 17 bytes");

    class Reservation {
     public:
        Reservation(std::shared_ptr<ExprCacheDiskBudget> budget,
                    std::function<bool(size_t)> acquire);
        ~Reservation();
        Reservation(const Reservation&) = delete;
        Reservation&
        operator=(const Reservation&) = delete;
        bool
        Grow(size_t bytes);

     private:
        std::shared_ptr<ExprCacheDiskBudget> budget_;
        std::function<bool(size_t)> acquire_;
        size_t bytes_{0};
    };

    // Create/open a disk slot file for a sealed segment.
    // row_count determines slot size. max_file_size determines number of slots.
    DiskSlotFile(int64_t segment_id,
                 const std::string& path,
                 int64_t row_count,
                 uint64_t max_file_size,
                 std::unique_ptr<Reservation> reservation = {});

    ~DiskSlotFile();

    // Non-copyable, non-movable
    DiskSlotFile(const DiskSlotFile&) = delete;
    DiskSlotFile&
    operator=(const DiskSlotFile&) = delete;

    bool
    Contains(const ExprCacheSignature& signature, int64_t active_count) const;

    // Get cached bitsets. Returns false on miss/mismatch.
    // Runs before_materialize only after a matching slot is found, while
    // holding its shared lock and before any pread or bitmap allocation.
    // Returning false skips the read; the callback must not reenter the file.
    bool
    Get(ExprCacheSignature signature,
        int64_t active_count,
        TargetBitmap& out_result,
        TargetBitmap& out_valid,
        const std::function<bool()>& before_materialize = {});

    // Store raw bitsets for a new exact signature. Existing results are kept.
    // May evict via Clock if full.
    // Synchronously writes the input buffers; they must stay valid and
    // unmodified until this call returns.
    void
    Put(ExprCacheSignature signature,
        int64_t active_count,
        const TargetBitmap& result,
        const TargetBitmap& valid,
        const std::function<void()>& before_write = {});

    void
    Close();

    // Remove this exact file, even after a newer generation is installed.
    void
    Remove() noexcept;

    uint32_t
    GetUsedCount() const;

    uint32_t
    GetSlotSize() const {
        return slot_size_;
    }

    uint64_t
    GetUsedBytes() const;

    int64_t
    GetRowCount() const {
        return row_count_;
    }

 private:
    friend struct DiskSlotFileTestAccess;

    struct SlotMeta {
        uint32_t slot_id;
        int64_t active_count;
        std::atomic<uint8_t> usage_count{0};
    };

    void
    WriteFileHeader();

    uint32_t
    AllocateSlot();  // find free or evict, returns slot_id

    void
    EvictOne();  // Clock sweep

    void
    RebuildClockKeys();

    // Destroyed after the destructor body closes/unlinks the file.
    std::unique_ptr<Reservation> reservation_;
    uint32_t reserved_slots_{0};
    int64_t segment_id_;
    std::string path_;
    int64_t row_count_;
    int fd_{-1};
    uint32_t slot_size_{0};
    uint32_t num_slots_{0};
    uint32_t next_unused_slot_{0};
    uint32_t bitset_bytes_{0};  // raw bitset size = ((row_count+63)/64)*8

    std::mutex writer_mutex_;
    mutable std::shared_mutex mutex_;
    std::atomic<uint32_t> used_count_{0};
    std::unordered_map<ExprCacheSignature,
                       std::unique_ptr<SlotMeta>,
                       ExprCacheSignatureHasher>
        slot_index_;
    // Recycled IDs only; never-used slots are represented by next_unused_slot_.
    std::vector<uint32_t> free_slots_;

    // Clock state
    std::vector<ExprCacheSignature> clock_keys_;
    uint32_t clock_hand_{0};
    bool clock_dirty_{true};
};

}  // namespace exec
}  // namespace milvus
