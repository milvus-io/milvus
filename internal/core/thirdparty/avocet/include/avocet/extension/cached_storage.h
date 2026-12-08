// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "avocet/components.h"
#include "avocet/extension/read_plan.h"
#include "folly/coro/Task.h"

namespace folly {
class Executor;
}

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
struct CachedEntry {
    EntrySource source;
    bool evictable = true;
};

/** @brief Own authorized read ranges, backing and pins until destruction.
 * Move transfers ownership; previously returned spans remain valid under the
 * destination lease. A moved-from lease rejects access. Bytes never copies.
 */
class ReadLease {
 public:
    ~ReadLease();
    ReadLease(ReadLease&&) noexcept;
    ReadLease&
    operator=(ReadLease&&) noexcept;
    ReadLease(const ReadLease&) = delete;
    ReadLease&
    operator=(const ReadLease&) = delete;

    // Returned bytes are valid only while this lease lives. Rejects unrequested
    // bytes even when their containing slices happen to be pinned.
    std::span<const uint8_t>
    Bytes(ByteRange range) const;

    // Nonzero load identity for a nonempty authorized range, not a source version.
    // Compare only the same range of the same backing. Equal values across leases
    // mean no covering slice was replaced; unrelated loads do not change it.
    // The maximum covering generation needs no allocation and remains valid after
    // CachedStorage destruction while this lease retains its pins.
    uint64_t
    LoadGeneration(ByteRange range) const;

 private:
    friend class CachedStorage;
    struct Impl;
    explicit ReadLease(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

/** @brief Per-index backing with a common CacheSlot per entry.
 * common Manager must already be configured by the host. Creation performs no
 * source reads. Memory requires an empty directory; LocalFile requires an existing
 * absolute directory. slice_bytes must be a positive page-size multiple.
 * Prepare is synchronous and returns all requested pins or throws.
 * A lease retains its backing and slots after this owner is destroyed.
 * An optional shared host executor runs entry continuations; null drives them
 * on the waiting thread (Prepare) or caller executor (PrepareAsync). Loads await source ReadAtAsync and the optional host
 * LocalFile write scheduler. Reclamation and unscheduled writes remain synchronous.
 * Prepare must not block a worker needed by either scheduler or the supplied
 * InputStream. Issued loads and writes finish before return.
 */
class CachedStorage {
 public:
    CachedStorage(std::vector<CachedEntry> entries,
                  CacheBacking kind,
                  const std::string& directory = {},
                  uint64_t slice_bytes = 1024 * 1024,
                  std::shared_ptr<folly::Executor> read_executor = {},
                  LocalFileIO local_file_io = {});
    ~CachedStorage();

    // Reported cache administration: Avocet owners/translators and array capacities,
    // plus common slot/cell objects. Excludes payloads, host sources, shared-pointer
    // control blocks and allocator overhead. Does not reserve or charge resources.
    uint64_t
    MetadataBytes() const noexcept;
    CachedStorage(const CachedStorage&) = delete;
    CachedStorage&
    operator=(const CachedStorage&) = delete;

    // Expand a validated request to exactly its cache slices, clipped to the entry.
    // Does no I/O or allocation. Empty requests stay empty; Prepare enforces budgets.
    ByteRange
    SliceWindow(ByteRange range) const;

    // Page-rounded payload pin charge for one range's clipped slices; no I/O or allocation.
    // Excludes cache metadata. Deduplicate overlapping slice windows before summing ranges.
    uint64_t
    SlicePinBytes(ByteRange range) const;

    // Rejects a batch exceeding max_pin_bytes before expanding slice IDs or I/O.
    ReadLease
    Prepare(std::span<const ByteRange> requests,
            uint64_t max_pin_bytes,
            milvus::OpContext* context);

    // Prepare the union once, then retain one independently releasable lease per
    // request, in order. Redistribution cannot start I/O; publish all or throw.
    // The union obeys max_pin_bytes, including overlapping requests only once.
    // memory owns the returned vector and must outlive it.
    std::pmr::vector<ReadLease>
    PrepareIndependent(std::span<const ByteRange> requests,
                       uint64_t max_pin_bytes,
                       milvus::OpContext* context,
                       std::pmr::memory_resource& memory);

    // Acquire only already loaded pins. A miss starts no I/O and retains no pins;
    // invalid requests, cancellation and ready failures still throw.
    std::optional<ReadLease>
    TryPrepare(std::span<const ByteRange> requests,
               uint64_t max_pin_bytes,
               milvus::OpContext* context);

    // Borrows this owner, requests and context until completion. Waits without
    // blocking the caller executor; cancellation drains all issued shared loads.
    folly::coro::Task<ReadLease>
    PrepareAsync(std::span<const ByteRange> requests,
                 uint64_t max_pin_bytes,
                 milvus::OpContext* context);

    // Pin every nonempty entry and verify complete CRCs, including cached bytes.
    // Retain the lease to prevent eviction; the limit covers the whole backing.
    ReadLease
    PrepareAll(uint64_t max_pin_bytes, milvus::OpContext* context);

    // Same full-CRC contract; borrows this owner and context until completion.
    folly::coro::Task<ReadLease>
    PrepareAllAsync(uint64_t max_pin_bytes, milvus::OpContext* context);

    // Maintenance hook: evict currently unpinned, evictable cells only.
    // Returns true if any cell was evicted; pinned cells can remain.
    bool
    Evict();

 private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::CachedEntry;
using detail::CachedStorage;
using detail::ReadLease;
}  // namespace avocet::extension
