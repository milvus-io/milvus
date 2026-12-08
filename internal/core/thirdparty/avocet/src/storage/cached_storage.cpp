// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "storage/cached_storage.h"
#include "storage/mapped_backing.h"
#include "storage/cache_metadata.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <limits>
#include <mutex>
#include <tuple>
#include <unistd.h>
#include "cachinglayer/Manager.h"
#include "base/context.h"
#include "storage/entry_reader.h"
#include "folly/hash/Checksum.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/WithCancellation.h"

namespace avocet::detail {
MetadataCharge::MetadataCharge()
    : manager(milvus::cachinglayer::Manager::GetInstance()) {
}

MetadataCharge::~MetadataCharge() {
    if (bytes)
        manager.RefundLoadedResource({static_cast<int64_t>(bytes), 0});
}

void
MetadataCharge::Grow(uint64_t extra) {
    if (extra > uint64_t{INT64_MAX} - bytes)
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet cache metadata exceeds resource limits");
    if (!extra)
        return;

    const milvus::cachinglayer::ResourceUsage usage{static_cast<int64_t>(extra),
                                                    0};
    if (!manager.ReserveLoadingResourceWithTimeout(
            usage, std::chrono::milliseconds(0)))
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet cache metadata exceeds available memory");

    auto release =
        folly::makeGuard([&] { manager.ReleaseLoadingResource(usage); });
    manager.ChargeLoadedResource(usage);
    bytes += extra;
}

namespace {
namespace cache = milvus::cachinglayer;
constexpr size_t kReadBuffer = 4 * 1024 * 1024;

[[noreturn]] void
Invalid(const char* message) {
    throw milvus::SegcoreError(milvus::UnexpectedError, message);
}

// Explicit and inherited cancellation share the existing Avocet error category.
void
CheckPreparationCancelled(const milvus::OpContext* context,
                          const folly::CancellationToken& token) {
    CheckCancelled(context);
    if (token.isCancellationRequested())
        throw milvus::SegcoreError(milvus::FollyCancel,
                                   "Avocet operation cancelled");
}

uint64_t
Rounded(uint64_t size, uint64_t page) {
    return (size + page - 1) / page * page;
}

struct BackingState {
    BackingState(const std::vector<CachedEntry>& entries,
                 CacheBacking kind,
                 const std::string& directory,
                 uint64_t slice,
                 uint64_t page,
                 LocalFileIO local_io)
        : kind(kind),
          slice_bytes(slice),
          page_bytes(page),
          manager(cache::Manager::GetInstance()),
          local_file_io(std::move(local_io)) {
        uint64_t total = 0;
        sizes.reserve(entries.size());
        offsets.reserve(entries.size());

        for (const auto& entry : entries) {
            EntryReader checked(entry.source);
            const auto size = checked.Size();
            if (size > uint64_t{INT64_MAX} - (page_bytes - 1) ||
                Rounded(size, page_bytes) > uint64_t{INT64_MAX} - total)
                Invalid("Avocet cache backing exceeds its address domain");
            sizes.push_back(size);
            offsets.push_back(total);
            total += Rounded(size, page_bytes);
        }

        backing = std::make_unique<MappedBacking>(total, kind, directory);
    }

    ~BackingState() {
        backing.reset();
        const auto retained = retained_bytes.load();
        if (retained != 0)
            manager.RefundLoadedResource(Usage(retained));
    }

    // Allocate before I/O; failed loads may consume IDs, but IDs must never wrap.
    uint64_t
    NextLoadGeneration() {
        auto previous = load_generation.load(std::memory_order_relaxed);
        do {
            if (previous == UINT64_MAX)
                Invalid("Avocet cache load generation is exhausted");
        } while (!load_generation.compare_exchange_weak(
            previous, previous + 1, std::memory_order_relaxed));
        return previous + 1;
    }

    cache::ResourceUsage
    Usage(uint64_t bytes) const noexcept {
        return kind == CacheBacking::Memory
                   ? cache::ResourceUsage{static_cast<int64_t>(bytes), 0}
                   : cache::ResourceUsage{0, static_cast<int64_t>(bytes)};
    }

    void
    CheckHealthy() const {
        if (broken.load(std::memory_order_acquire)) {
            std::lock_guard lock(error_mutex);
            std::rethrow_exception(error);
        }
    }

    bool
    TryRelease(uint64_t offset, uint64_t length) noexcept {
        const auto physical = Rounded(length, page_bytes);
        try {
            backing->Discard(offset, physical);
            return true;
        } catch (...) {
            {
                std::lock_guard lock(error_mutex);
                if (!error)
                    error = std::current_exception();
                broken.store(true, std::memory_order_release);
            }
            return false;
        }
    }

    void
    ReleaseOnDestruction(uint64_t offset, uint64_t length) noexcept {
        if (!TryRelease(offset, length)) {
            const auto physical = Rounded(length, page_bytes);

            // Final destruction cannot retain the cell. Keep its unreclaimed
            // pages charged until the shared backing is closed.
            manager.ChargeLoadedResource(Usage(physical));
            retained_bytes.fetch_add(physical);
        }
    }

    CacheBacking kind;
    uint64_t slice_bytes, page_bytes;
    std::vector<uint64_t> sizes, offsets;
    cache::Manager& manager;
    std::unique_ptr<MappedBacking> backing;
    LocalFileIO local_file_io;
    std::atomic<uint64_t> load_generation{0};
    std::atomic<uint64_t> retained_bytes{0};
    std::atomic<bool> broken{false};
    mutable std::mutex error_mutex;
    std::exception_ptr error;
};

struct CacheSlice {
    CacheSlice(std::shared_ptr<BackingState> state,
               uint64_t offset,
               uint64_t length)
        : state(std::move(state)),
          offset(offset),
          length(length),
          generation(this->state->NextLoadGeneration()) {
    }

    ~CacheSlice() {
        if (written)
            state->ReleaseOnDestruction(offset, length);
    }

    bool
    TryRelease() noexcept {
        if (written && !state->TryRelease(offset, length))
            return false;
        written = false;
        return true;
    }

    cache::ResourceUsage
    CellByteSize() const {
        return state->Usage(Rounded(length, state->page_bytes)) +
               cache::ResourceUsage{sizeof(CacheSlice), 0};
    }

    std::shared_ptr<BackingState> state;
    uint64_t offset, length;
    const uint64_t generation;
    bool written = false;
};

static_assert(cache::CacheSlot<CacheSlice>::supports_fallible_release,
              "Avocet requires common's fallible cell reclamation contract");

class SliceTranslator final : public cache::Translator<CacheSlice> {
    using Cells =
        std::vector<std::pair<cache::cid_t, std::unique_ptr<CacheSlice>>>;

    struct ReadChunk {
        uint64_t offset = 0;
        size_t first = 0, last = 0;
        std::span<uint8_t> bytes;
    };

    static constexpr size_t kReadLanes = 4;

 public:
    SliceTranslator(CachedEntry entry,
                    std::shared_ptr<BackingState> state,
                    size_t index)
        : reader_(std::move(entry.source)),
          state_(std::move(state)),
          index_(index),
          meta_(state_->kind == CacheBacking::Memory
                    ? cache::StorageType::MEMORY
                    : cache::StorageType::DISK,
                cache::CellIdMappingMode::IDENTICAL,
                cache::CellDataType::SCALAR_INDEX,
                CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                entry.evictable) {
        static std::atomic<uint64_t> next_id{0};
        key_ = "avocet-entry-" + std::to_string(next_id.fetch_add(1));
        if (reader_.Size() == 0)
            reader_.Verify({});
    }

    size_t
    num_cells() const override {
        return reader_.Size() / state_->slice_bytes +
               (reader_.Size() % state_->slice_bytes != 0);
    }

    uint64_t
    metadata_bytes() const noexcept override {
        return sizeof(SliceTranslator) + key_.capacity() + 1;
    }

    cache::cid_t
    cell_id_of(cache::uid_t uid) const override {
        Validate(uid);
        return uid;
    }

    cache::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<cache::cid_t>& cids) const override {
        cache::LoadingResourceUsage usage;
        for (const auto cid : cids)
            usage.resident +=
                state_->Usage(Rounded(Length(cid), state_->page_bytes)) +
                cache::ResourceUsage{sizeof(CacheSlice), 0};

        if (!cids.empty())
            usage.private_overhead = {
                static_cast<int64_t>(
                    ReadBufferSize(cids) +
                    kReadLanes *
                        (sizeof(ReadChunk) + sizeof(folly::Try<void>)) +
                    cids.size() *
                        (sizeof(std::pair<cache::cid_t,
                                          std::unique_ptr<CacheSlice>>) +
                         sizeof(cache::cid_t))),
                0};
        return usage;
    }

    const std::string&
    key() const override {
        return key_;
    }

    cache::Meta*
    meta() override {
        return &meta_;
    }

    int64_t
    cells_storage_bytes(const std::vector<cache::cid_t>& cids) const override {
        uint64_t bytes = 0;
        for (auto cid : cids) bytes += Length(cid);
        return bytes;
    }

    Cells
    get_cells(milvus::OpContext* context,
              const std::vector<cache::cid_t>& cids) override {
        return folly::coro::blockingWait(LoadCells<false>(context, cids));
    }

    folly::coro::Task<Cells>
    get_cells_async(milvus::OpContext* context,
                    const std::vector<cache::cid_t>& cids) override {
        return LoadCells<true>(context, cids);
    }

 private:
    // Share publication and cleanup; asynchronous writes retain the same scratch.
    template <bool Async>
    folly::coro::Task<Cells>
    LoadCells(milvus::OpContext* context,
              const std::vector<cache::cid_t>& cids) {
        state_->CheckHealthy();
        CheckCancelled(context);
        auto sorted = cids;
        std::sort(sorted.begin(), sorted.end());
        for (size_t i = 0; i < sorted.size(); ++i) {
            Validate(sorted[i]);
            if (i != 0 && sorted[i] == sorted[i - 1])
                Invalid("Avocet cache load repeats a slice");
        }

        const bool whole_entry = sorted.size() == num_cells();
        uint32_t crc = ~uint32_t{0};
        std::vector<uint8_t> buffer(ReadBufferSize(cids));
        Cells result;
        result.reserve(sorted.size());
        for (auto cid : sorted)
            result.emplace_back(
                cid,
                std::make_unique<CacheSlice>(
                    state_,
                    state_->offsets[index_] + cid * state_->slice_bytes,
                    Length(cid)));

        size_t first = 0, end = 0;
        uint64_t begin = 0, length = 0, done = 0;
        while (first < sorted.size()) {
            std::array<ReadChunk, kReadLanes> chunks{};
            size_t count = 0, used = 0;
            while (first < sorted.size() && count < (Async ? kReadLanes : 1)) {
                if (first == end) {
                    end = first + 1;
                    while (end < sorted.size() &&
                           sorted[end] == sorted[end - 1] + 1)
                        ++end;
                    begin = sorted[first] * state_->slice_bytes;
                    length = sorted[end - 1] * state_->slice_bytes +
                             Length(sorted[end - 1]) - begin;
                    done = 0;
                }
                const auto bytes =
                    std::min(length - done, uint64_t{buffer.size()});

                // Keep contiguous requests intact; gaps never consume scratch or I/O.
                if (bytes > buffer.size() - used)
                    break;
                chunks[count++] = {
                    begin + done,
                    first + done / state_->slice_bytes,
                    first + (done + bytes - 1) / state_->slice_bytes,
                    std::span(buffer).subspan(used, bytes)};
                used += bytes;
                done += bytes;
                if (done == length)
                    first = end;
            }

            state_->CheckHealthy();
            if constexpr (Async) {
                if (count == 1) {
                    co_await reader_.ReadAtAsync(chunks[0].offset,
                                                 chunks[0].bytes,
                                                 context,
                                                 kReadBuffer);
                } else {
                    // Drain every issued read before errors can release shared scratch.
                    auto results = co_await folly::coro::collectAllTry(
                        reader_.ReadAtAsync(chunks[0].offset,
                                            chunks[0].bytes,
                                            context,
                                            kReadBuffer),
                        reader_.ReadAtAsync(chunks[1].offset,
                                            chunks[1].bytes,
                                            context,
                                            kReadBuffer),
                        reader_.ReadAtAsync(chunks[2].offset,
                                            chunks[2].bytes,
                                            context,
                                            kReadBuffer),
                        reader_.ReadAtAsync(chunks[3].offset,
                                            chunks[3].bytes,
                                            context,
                                            kReadBuffer));
                    std::apply([](auto&... result) { (result.value(), ...); },
                               results);
                }
            } else {
                reader_.ReadAt(
                    chunks[0].offset, chunks[0].bytes, context, kReadBuffer);
            }

            for (size_t i = 0; i < count; ++i) {
                const auto& chunk = chunks[i];

                // Mark every possibly touched slice before a positioned write can fail.
                for (size_t j = chunk.first; j <= chunk.last; ++j)
                    result[j].second->written = true;
                const auto write = [&] {
                    state_->backing->WriteAt(
                        state_->offsets[index_] + chunk.offset,
                        chunk.bytes,
                        context);
                };
                if constexpr (Async) {
                    if (state_->kind == CacheBacking::LocalFile &&
                        state_->local_file_io)
                        co_await folly::coro::co_withCancellation(
                            folly::CancellationToken{},
                            state_->local_file_io(write));
                    else
                        write();
                } else {
                    write();
                }
                if (whole_entry)
                    crc = folly::crc32c(
                        chunk.bytes.data(), chunk.bytes.size(), crc);
            }
        }

        if (whole_entry)
            reader_.VerifyWholeChecksum(reader_.Size(), ~crc);
        CheckCancelled(context);
        co_return result;
    }

    uint64_t
    ReadBufferSize(const std::vector<cache::cid_t>& cids) const {
        uint64_t size = 0;
        for (const auto cid : cids) {
            size += std::min(Length(cid), kReadBuffer - size);
            if (size == kReadBuffer)
                break;
        }
        return size;
    }

    void
    Validate(cache::cid_t cid) const {
        if (cid < 0 || static_cast<uint64_t>(cid) >= num_cells())
            Invalid("Avocet cache slice ID is out of bounds");
    }

    uint64_t
    Length(cache::cid_t cid) const {
        Validate(cid);
        return std::min(state_->slice_bytes,
                        reader_.Size() - cid * state_->slice_bytes);
    }

    EntryReader reader_;
    std::shared_ptr<BackingState> state_;
    size_t index_;
    cache::Meta meta_;
    std::string key_;
};
}  // namespace

struct ReadLease::Impl {
    Impl(std::shared_ptr<BackingState> state, ReadPlan plan)
        : state(std::move(state)), plan(std::move(plan)) {
    }

    std::shared_ptr<BackingState> state;
    ReadPlan plan;
    std::vector<std::shared_ptr<cache::CellAccessor<CacheSlice>>> pins;
};

struct CachedStorage::Impl {
    using Pin = std::shared_ptr<cache::CellAccessor<CacheSlice>>;
    using Results = std::vector<folly::Try<Pin>>;

    // Own the plan and pins while every issued load completes, even on failure.
    struct PendingPrepare {
        std::unique_ptr<ReadLease::Impl> lease;

        // Invalid when every pin was already ready and transferred into the lease.
        folly::SemiFuture<Results> reads;

        ReadLease
        Finish(Results results, milvus::OpContext* context) && {
            for (auto& result : results)
                lease->pins.push_back(std::move(result).value());
            CheckCancelled(context);
            lease->state->CheckHealthy();
            return ReadLease(std::move(lease));
        }
    };

    PendingPrepare
    StartPrepare(std::span<const ByteRange> requests,
                 uint64_t max_pin_bytes,
                 milvus::OpContext* context,
                 bool ready_only = false);
    std::vector<ByteRange>
    AllRanges(milvus::OpContext* context,
              const folly::CancellationToken& token = {}) const;
    void
    VerifyAll(const ReadLease& lease,
              std::span<const ByteRange> ranges,
              milvus::OpContext* context,
              const folly::CancellationToken& token = {}) const;
    std::shared_ptr<folly::Executor> read_executor;
    std::shared_ptr<BackingState> state;
    std::vector<std::shared_ptr<cache::CacheSlot<CacheSlice>>> slots;

    // Translators only verify all-cold loads; full preparation also checks cache hits.
    std::vector<uint32_t> checksums;
};

ReadLease::ReadLease(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {
}

ReadLease::~ReadLease() = default;
ReadLease::ReadLease(ReadLease&&) noexcept = default;
ReadLease&
ReadLease::operator=(ReadLease&&) noexcept = default;

std::span<const uint8_t>
ReadLease::Bytes(ByteRange range) const {
    if (!impl_ || !impl_->plan.Covers(range))
        Invalid("Avocet bytes are outside this read lease");
    return impl_->state->backing->Bytes(
        impl_->state->offsets[range.entry] + range.offset, range.length);
}

uint64_t
ReadLease::LoadGeneration(ByteRange range) const {
    if (!impl_ || !impl_->plan.Covers(range))
        Invalid("Avocet bytes are outside this read lease");

    const auto slices = impl_->plan.Slices();
    size_t pin = 0, next = 0;

    // StartPrepare groups pins by entry, omitting entries with no requested bytes.
    while (next < slices.size() && slices[next].entry < range.entry) {
        const auto entry = slices[next].entry;
        do {
            ++next;
        } while (next < slices.size() && slices[next].entry == entry);
        ++pin;
    }

    // One accessor covers all requested slices of this entry, including disjoint ranges.
    const auto first = range.offset / impl_->state->slice_bytes;
    const auto last =
        (range.offset + range.length - 1) / impl_->state->slice_bytes;
    uint64_t generation = 0;
    for (auto cid = first; cid <= last; ++cid)
        generation = std::max(generation,
                              impl_->pins[pin]->get_ith_cell(cid)->generation);

    // A reload waits for all old pins, then gets an ID above every old slice ID.
    return generation;
}

CachedStorage::CachedStorage(std::vector<CachedEntry> entries,
                             CacheBacking kind,
                             const std::string& directory,
                             uint64_t slice_bytes,
                             std::shared_ptr<folly::Executor> read_executor,
                             LocalFileIO local_file_io) {
    const auto page = sysconf(_SC_PAGESIZE);
    if (page <= 0 || slice_bytes == 0 || slice_bytes % page != 0 ||
        slice_bytes > INT64_MAX)
        Invalid(
            "Avocet cache slice must be a positive multiple of the page size");

    impl_ = std::make_unique<Impl>();
    impl_->read_executor = std::move(read_executor);
    impl_->state = std::make_shared<BackingState>(
        entries, kind, directory, slice_bytes, page, std::move(local_file_io));
    impl_->slots.reserve(entries.size());
    impl_->checksums.reserve(entries.size());

    for (size_t i = 0; i < entries.size(); ++i) {
        impl_->checksums.push_back(entries[i].source.crc32c);
        auto translator = std::make_unique<SliceTranslator>(
            std::move(entries[i]), impl_->state, i);
        auto slot = impl_->state->manager.CreateCacheSlot<CacheSlice>(
            std::move(translator));
        impl_->slots.push_back(std::move(slot));
    }
}

CachedStorage::~CachedStorage() = default;

uint64_t
CachedStorage::MetadataBytes() const noexcept {
    uint64_t bytes =
        sizeof(Impl) + sizeof(BackingState) + sizeof(MappedBacking) +
        impl_->slots.capacity() * sizeof(impl_->slots[0]) +
        impl_->checksums.capacity() * sizeof(uint32_t) +
        (impl_->state->sizes.capacity() + impl_->state->offsets.capacity()) *
            sizeof(uint64_t);
    for (const auto& slot : impl_->slots) bytes += slot->MetadataBytes();
    return bytes;
}

CachedStorage::Impl::PendingPrepare
CachedStorage::Impl::StartPrepare(std::span<const ByteRange> requests,
                                  uint64_t max_pin_bytes,
                                  milvus::OpContext* context,
                                  bool ready_only) {
    CheckCancelled(context);
    state->CheckHealthy();
    const auto& backing = *state;
    ReadPlan plan(backing.sizes, requests, backing.slice_bytes);
    uint64_t total = 0;
    for (const auto range : plan.Slices()) {
        const auto size = backing.sizes[range.entry];
        const auto begin = range.first * backing.slice_bytes;
        const auto last = (range.first + range.count - 1) * backing.slice_bytes;
        const auto end = last + std::min(backing.slice_bytes, size - last);
        const auto bytes = Rounded(end - begin, backing.page_bytes);
        if (bytes > max_pin_bytes - total)
            throw milvus::SegcoreError(
                milvus::InsufficientResource,
                "Avocet requested pins exceed the batch byte limit");
        total += bytes;
    }

    // The byte limit is checked before expanding ranges into potentially many cell IDs.
    auto lease = std::make_unique<ReadLease::Impl>(state, std::move(plan));
    lease->pins.reserve(slots.size());
    const auto ranges = lease->plan.Slices();
    std::vector<
        folly::SemiFuture<std::shared_ptr<cache::CellAccessor<CacheSlice>>>>
        loads;
    loads.reserve(std::min(ranges.size(), slots.size()));

    for (size_t i = 0; i < ranges.size();) {
        const auto entry = ranges[i].entry;
        size_t next = i;
        uint64_t count = 0;
        while (next < ranges.size() && ranges[next].entry == entry)
            count += ranges[next++].count;

        std::vector<cache::uid_t> ids;
        ids.reserve(count);
        for (; i < next; ++i)
            for (uint64_t cid = ranges[i].first;
                 cid < ranges[i].first + ranges[i].count;
                 ++cid)
                ids.push_back(cid);
        CheckCancelled(context);

        // Lazy futures own their IDs. No query context is borrowed by shared loads.
        // Earlier entries may already hold pins, so resource admission must not wait.
        loads.push_back(
            slots[entry]->PinCells(nullptr, ids, std::chrono::milliseconds(0)));
    }

    // Warm pins need no aggregate promise, callbacks or executor handoff.
    if (std::all_of(loads.begin(), loads.end(), [](const auto& load) {
            return load.isReady();
        })) {
        for (auto& load : loads) lease->pins.push_back(std::move(load).value());
        return {std::move(lease), folly::SemiFuture<Results>::makeEmpty()};
    }

    if (ready_only) {
        // Unstarted lazy futures may be discarded, but ready errors are not misses.
        for (auto& load : loads)
            if (load.isReady())
                (void)load.value();
        return {nullptr, folly::SemiFuture<Results>::makeEmpty()};
    }
    return {std::move(lease), folly::collectAll(loads.begin(), loads.end())};
}

ByteRange
CachedStorage::SliceWindow(ByteRange range) const {
    const auto& state = *impl_->state;
    if (range.entry >= state.sizes.size() ||
        range.offset > state.sizes[range.entry] ||
        range.length > state.sizes[range.entry] - range.offset)
        throw milvus::SegcoreError(milvus::DataFormatBroken,
                                   "Avocet requested range exceeds its entry");
    if (range.length == 0)
        return range;

    const auto first = range.offset / state.slice_bytes * state.slice_bytes;
    const auto last = (range.offset + range.length - 1) / state.slice_bytes *
                      state.slice_bytes;
    const auto end =
        last + std::min(state.slice_bytes, state.sizes[range.entry] - last);
    return {range.entry, first, end - first};
}

uint64_t
CachedStorage::SlicePinBytes(ByteRange range) const {
    return Rounded(SliceWindow(range).length, impl_->state->page_bytes);
}

ReadLease
CachedStorage::Prepare(std::span<const ByteRange> requests,
                       uint64_t max_pin_bytes,
                       milvus::OpContext* context) {
    auto pending = impl_->StartPrepare(requests, max_pin_bytes, context);
    if (!pending.reads.valid())
        return std::move(pending).Finish({}, context);

    auto results =
        impl_->read_executor
            ? std::move(pending.reads).via(impl_->read_executor.get()).get()
            : cache::SemiInlineGet(std::move(pending.reads));
    return std::move(pending).Finish(std::move(results), context);
}

std::pmr::vector<ReadLease>
CachedStorage::PrepareIndependent(std::span<const ByteRange> requests,
                                  uint64_t max_pin_bytes,
                                  milvus::OpContext* context,
                                  std::pmr::memory_resource& memory) {
    CheckCancelled(context);
    std::pmr::vector<ReadLease> leases(&memory);
    leases.reserve(requests.size());

    // Keep the union pinned while creating separate leases, preventing eviction
    // between loading the batch and transferring each request.
    auto batch = Prepare(requests, max_pin_bytes, context);
    if (requests.size() == 1) {
        leases.push_back(std::move(batch));
    } else {
        for (const auto request : requests) {
            auto lease =
                TryPrepare(std::array{request}, max_pin_bytes, context);
            if (!lease)
                Invalid("Avocet prepared bytes lost their live pins");
            leases.push_back(std::move(*lease));
        }
    }

    CheckCancelled(context);
    return leases;
}

std::optional<ReadLease>
CachedStorage::TryPrepare(std::span<const ByteRange> requests,
                          uint64_t max_pin_bytes,
                          milvus::OpContext* context) {
    auto pending = impl_->StartPrepare(requests, max_pin_bytes, context, true);
    if (!pending.lease) {
        CheckCancelled(context);
        impl_->state->CheckHealthy();
        return std::nullopt;
    }
    return std::move(pending).Finish({}, context);
}

folly::coro::Task<ReadLease>
CachedStorage::PrepareAsync(std::span<const ByteRange> requests,
                            uint64_t max_pin_bytes,
                            milvus::OpContext* context) {
    const auto token = co_await folly::coro::co_current_cancellation_token;
    CheckPreparationCancelled(context, token);

    auto pending = impl_->StartPrepare(requests, max_pin_bytes, context);
    Impl::Results results;
    if (pending.reads.valid()) {
        if (impl_->read_executor)
            pending.reads =
                std::move(pending.reads).via(impl_->read_executor.get()).semi();

        // Shared reads must finish before cancellation releases their destinations.
        results = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{}, std::move(pending.reads));
    }

    auto lease = std::move(pending).Finish(std::move(results), context);
    CheckPreparationCancelled(context, token);
    co_return lease;
}

std::vector<ByteRange>
CachedStorage::Impl::AllRanges(milvus::OpContext* context,
                               const folly::CancellationToken& token) const {
    CheckPreparationCancelled(context, token);
    std::vector<ByteRange> ranges;
    ranges.reserve(state->sizes.size());
    for (size_t i = 0; i < state->sizes.size(); ++i) {
        CheckPreparationCancelled(context, token);
        if (const auto size = state->sizes[i])
            ranges.push_back({i, 0, size});
    }
    return ranges;
}

void
CachedStorage::Impl::VerifyAll(const ReadLease& lease,
                               std::span<const ByteRange> ranges,
                               milvus::OpContext* context,
                               const folly::CancellationToken& token) const {
    for (const auto range : ranges) {
        const auto bytes = lease.Bytes(range);
        uint32_t crc = ~uint32_t{0};
        for (size_t done = 0; done < bytes.size();) {
            CheckPreparationCancelled(context, token);
            const auto count = std::min(kReadBuffer, bytes.size() - done);
            crc = folly::crc32c(bytes.data() + done, count, crc);
            done += count;
        }

        CheckPreparationCancelled(context, token);
        if (~crc != checksums[range.entry])
            throw milvus::SegcoreError(milvus::DataFormatBroken,
                                       "Avocet entry CRC-32C mismatch");
    }
}

ReadLease
CachedStorage::PrepareAll(uint64_t max_pin_bytes, milvus::OpContext* context) {
    const auto ranges = impl_->AllRanges(context);
    auto lease = Prepare(ranges, max_pin_bytes, context);
    impl_->VerifyAll(lease, ranges, context);
    return lease;
}

folly::coro::Task<ReadLease>
CachedStorage::PrepareAllAsync(uint64_t max_pin_bytes,
                               milvus::OpContext* context) {
    const auto token = co_await folly::coro::co_current_cancellation_token;
    const auto ranges = impl_->AllRanges(context, token);
    auto lease = co_await PrepareAsync(ranges, max_pin_bytes, context);
    impl_->VerifyAll(lease, ranges, context, token);
    co_return lease;
}

bool
CachedStorage::Evict() {
    bool evicted = false;
    for (const auto& slot : impl_->slots)
        if (slot->meta()->support_eviction)
            evicted = slot->ManualEvictAll() || evicted;
    return evicted;
}
}  // namespace avocet::detail
