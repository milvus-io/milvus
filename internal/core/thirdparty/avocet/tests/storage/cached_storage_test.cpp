// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "storage/cached_storage.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <future>
#include <iostream>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <unistd.h>
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/hash/Checksum.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/CPUThreadPoolExecutor.h"

namespace {
std::atomic<bool> fail_discard{false};
}

extern "C" {
int
__real_fallocate(int, int, off_t, off_t);

int
__wrap_fallocate(int fd, int mode, off_t offset, off_t length) {
    if (fail_discard) {
        errno = EIO;
        return -1;
    }
    return __real_fallocate(fd, mode, offset, length);
}
}

namespace {
using avocet::CacheBacking;
using avocet::detail::ByteRange;
using avocet::detail::CachedEntry;
using avocet::detail::CachedStorage;
using milvus::cachinglayer::Manager;
constexpr uint64_t kSlice = 1024 * 1024;
constexpr int64_t kCapacity = 16 * kSlice;

class Input : public milvus::MemoryInputStream {
 public:
    explicit Input(std::vector<uint8_t> bytes)
        : milvus::MemoryInputStream(bytes.data(), bytes.size()),
          data(std::move(bytes)) {
    }

    std::vector<uint8_t> data;
    std::atomic<size_t> reads{0};
    std::atomic<int> fail_after{-1};
    size_t short_read = SIZE_MAX;
    std::vector<std::pair<size_t, size_t>> requests;
    std::mutex requests_mutex;
    std::function<void()> on_read;

    size_t
    ReadAt(void* output, size_t offset, size_t size) override {
        const auto call = reads.fetch_add(1);
        {
            std::lock_guard lock(requests_mutex);
            requests.emplace_back(offset, size);
        }
        if (on_read)
            on_read();
        if (fail_after >= 0 && call >= static_cast<size_t>(fail_after.load()))
            throw milvus::SegcoreError(milvus::FileReadFailed,
                                       "injected read failure");
        return milvus::MemoryInputStream::ReadAt(
            output, offset, std::min(size, short_read));
    }

    avocet::EntrySource
    Source() {
        return {owner.lock(),
                0,
                data.size(),
                ~folly::crc32c(data.data(), data.size())};
    }

    std::weak_ptr<Input> owner;
};

std::shared_ptr<Input>
MakeInput(size_t size) {
    std::vector<uint8_t> bytes(size);
    for (size_t i = 0; i < size; ++i) bytes[i] = (i * 7 + 13) % 251;
    auto input = std::make_shared<Input>(std::move(bytes));
    input->owner = input;
    return input;
}

bool
Equal(std::span<const uint8_t> a, std::span<const uint8_t> b) {
    return std::equal(a.begin(), a.end(), b.begin(), b.end());
}

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        return e.get_error_code() == code;
    }
    return false;
}

bool
ReserveAll() {
    auto& manager = Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage all{kCapacity, kCapacity};
    const bool reserved = manager.ReserveLoadingResourceWithTimeout(
        all, std::chrono::milliseconds(0));
    if (reserved)
        manager.ReleaseLoadingResource(all);
    return reserved;
}

// One read wave returns separate ownership and authorization, including duplicates.
bool
CheckIndependentPreparation(CacheBacking kind, int failure) {
    auto input = MakeInput(3 * kSlice + 17);
    auto other = MakeInput(kSlice);
    auto storage = std::make_unique<CachedStorage>(
        std::vector<CachedEntry>{{input->Source(), true},
                                 {other->Source(), true}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "");
    std::pmr::unsynchronized_pool_resource memory;
    const std::array requests{ByteRange{0, 2 * kSlice + 7, 17},
                              ByteRange{1, 13, 19},
                              ByteRange{0, 7, 17},
                              ByteRange{0, 7, 17}};
    const auto prepare = [&](milvus::OpContext* context = nullptr) {
        return storage->PrepareIndependent(
            requests, 3 * kSlice, context, memory);
    };
    if (!Fails(
            [&] {
                storage->PrepareIndependent(
                    requests, 2 * kSlice, nullptr, memory);
            },
            milvus::InsufficientResource) ||
        input->reads || other->reads)
        throw std::runtime_error("independent lease check 1 failed");

    const std::array invalid{requests[0], ByteRange{2, 0, 1}};
    if (!Fails(
            [&] {
                storage->PrepareIndependent(
                    invalid, 3 * kSlice, nullptr, memory);
            },
            milvus::DataFormatBroken) ||
        input->reads || other->reads)
        throw std::runtime_error("independent lease check 2 failed");

    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    milvus::OpContext cancelled_context(cancelled.getToken());
    if (!Fails([&] { prepare(&cancelled_context); }, milvus::FollyCancel) ||
        !Fails(
            [&] {
                storage->PrepareIndependent(
                    {}, kSlice, &cancelled_context, memory);
            },
            milvus::FollyCancel) ||
        input->reads || other->reads)
        throw std::runtime_error("independent lease check 3 failed");

    if (failure) {
        folly::CancellationSource cancel;
        milvus::OpContext context(cancel.getToken());
        if (failure == 1)
            other->fail_after = 0;
        if (failure == 2)
            other->on_read = [&] { cancel.requestCancellation(); };
        if (failure == 3)
            other->short_read = 0;
        if (!Fails([&] { prepare(&context); },
                   failure == 2 ? milvus::FollyCancel : milvus::FileReadFailed))
            throw std::runtime_error("independent lease check 4 failed");
        other->on_read = {};
        other->fail_after = -1;
        other->short_read = SIZE_MAX;
        storage->Evict();
        if (!ReserveAll())
            throw std::runtime_error("independent lease check 5 failed");
    }

    auto leases = prepare();
    if (leases.size() != requests.size() ||
        leases.get_allocator().resource() != &memory)
        throw std::runtime_error("independent lease check 6 failed");
    const auto reads = input->reads + other->reads;
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto request = requests[i];
        const auto& bytes = request.entry ? other->data : input->data;
        if (!Equal(leases[i].Bytes(request),
                   std::span(bytes).subspan(request.offset, request.length)))
            throw std::runtime_error("independent lease check 7 failed");
    }
    if (!Fails([&] { leases[0].Bytes(requests[2]); }, milvus::UnexpectedError))
        throw std::runtime_error("independent lease check 8 failed");

    // Retain one request while releasing siblings; eviction must respect each lease separately.
    const auto generation = leases[0].LoadGeneration(requests[0]);
    auto retained = std::move(leases[0]);
    leases.clear();
    storage->Evict();
    if (storage->TryPrepare(std::array{requests[1]}, kSlice, nullptr) ||
        storage->TryPrepare(std::array{requests[2]}, kSlice, nullptr) ||
        input->reads + other->reads != reads ||
        retained.LoadGeneration(requests[0]) != generation)
        throw std::runtime_error("independent lease check 9 failed");
    if (!storage->PrepareIndependent({}, 0, nullptr, memory).empty())
        throw std::runtime_error("independent lease check 10 failed");

    const std::array empty_request{ByteRange{0, input->data.size(), 0}};
    auto empty = storage->PrepareIndependent(empty_request, 0, nullptr, memory);
    if (empty.size() != 1 ||
        !Fails([&] { empty[0].Bytes(requests[0]); }, milvus::UnexpectedError))
        throw std::runtime_error("empty independent lease authorized bytes");

    auto single = storage->PrepareIndependent(
        std::array{requests[0]}, kSlice, nullptr, memory);
    storage.reset();
    return single.size() == 1 &&
           Equal(retained.Bytes(requests[0]), single[0].Bytes(requests[0])) &&
           single[0].LoadGeneration(requests[0]) == generation;
}

// A fixed range keeps its identity until one of its pinned slices is reloaded.
bool
CheckLoadGenerations(CacheBacking kind, bool async) {
    auto input = MakeInput(3 * kSlice + 17);
    auto ignored = MakeInput(31);
    auto other = MakeInput(53);
    auto storage = std::make_unique<CachedStorage>(
        std::vector<CachedEntry>{{input->Source(), true},
                                 {ignored->Source(), true},
                                 {other->Source(), true}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "");
    const ByteRange first{0, 0, kSlice}, second{0, kSlice, kSlice};
    const ByteRange both{0, 0, 2 * kSlice}, foreign{2, 0, 53};
    const auto prepare = [&](std::span<const ByteRange> ranges) {
        if (async)
            return folly::coro::blockingWait(
                storage->PrepareAsync(ranges, 4 * kSlice, nullptr));
        return storage->Prepare(ranges, 4 * kSlice, nullptr);
    };
    std::optional<avocet::detail::ReadLease> held;
    uint64_t first_generation, second_generation, whole_generation;
    {
        const std::array ranges{foreign, both};
        auto initial = prepare(ranges);
        first_generation = initial.LoadGeneration(first);
        second_generation = initial.LoadGeneration(second);
        whole_generation = initial.LoadGeneration(both);
        if (!first_generation || !second_generation ||
            first_generation == second_generation ||
            whole_generation != std::max(first_generation, second_generation) ||
            initial.LoadGeneration(foreign) == whole_generation)
            throw std::runtime_error(
                "load generations did not distinguish pinned slices");
        const auto reads = input->reads.load() + other->reads.load();
        auto warm = prepare(ranges);
        if (warm.LoadGeneration(both) != whole_generation ||
            warm.LoadGeneration(foreign) != initial.LoadGeneration(foreign) ||
            reads != input->reads.load() + other->reads.load())
            throw std::runtime_error("warm pins changed their load generation");

        // Loading unrelated bytes must not invalidate a still-pinned range.
        auto unrelated = prepare(std::array{ByteRange{0, 2 * kSlice, 1}});
        if (unrelated.LoadGeneration({0, 2 * kSlice, 1}) <= whole_generation ||
            initial.LoadGeneration(both) != whole_generation)
            throw std::runtime_error(
                "unrelated load invalidated a range generation");

        // Sparse ranges of one entry still correspond to a single accessor.
        auto sparse = prepare(std::array{
            foreign, ByteRange{0, 2 * kSlice, 1}, ByteRange{0, 0, 1}});
        if (sparse.LoadGeneration({0, 0, 1}) != first_generation ||
            sparse.LoadGeneration({0, 2 * kSlice, 1}) !=
                unrelated.LoadGeneration({0, 2 * kSlice, 1}) ||
            sparse.LoadGeneration(foreign) != initial.LoadGeneration(foreign) ||
            !Fails([&] { (void)sparse.LoadGeneration(second); },
                   milvus::UnexpectedError))
            throw std::runtime_error("sparse range selected the wrong pin");
        held.emplace(prepare(std::array{second}));
    }
    if (!storage->Evict() ||
        held->LoadGeneration(second) != second_generation ||
        !Equal(held->Bytes(second),
               std::span(input->data).subspan(kSlice, kSlice)))
        throw std::runtime_error("partial eviction changed a pinned slice");

    const auto reads_before_reload = input->reads.load();
    uint64_t reloaded_generation;
    {
        auto reloaded = prepare(std::array{both});
        reloaded_generation = reloaded.LoadGeneration(both);
        if (reloaded.LoadGeneration(first) <= whole_generation ||
            reloaded.LoadGeneration(second) != second_generation ||
            reloaded_generation <= whole_generation ||
            held->LoadGeneration(second) != second_generation ||
            input->reads != reads_before_reload + 1)
            throw std::runtime_error(
                "partial reload reused a stale range generation");
    }
    held.reset();
    if (!storage->Evict())
        return false;
    input->fail_after = input->reads.load();
    if (!Fails([&] { (void)prepare(std::array{first}); },
               milvus::FileReadFailed))
        return false;

    input->fail_after = -1;

    auto lease = prepare(std::array{ByteRange{0, 7, 1}});
    const auto generation = lease.LoadGeneration({0, 7, 1});
    if (generation <= reloaded_generation)
        return false;
    for (const ByteRange bad : {ByteRange{0, 6, 1},
                                {0, 7, 0},
                                {0, 8, 1},
                                {0, UINT64_MAX, 2},
                                {1, 7, 1},
                                {3, 7, 1}})
        if (!Fails([&] { (void)lease.LoadGeneration(bad); },
                   milvus::UnexpectedError))
            return false;

    auto moved = std::move(lease);
    if (!Fails([&] { (void)lease.LoadGeneration({0, 7, 1}); },
               milvus::UnexpectedError))
        return false;
    storage.reset();
    return moved.LoadGeneration({0, 7, 1}) == generation &&
           moved.Bytes({0, 7, 1})[0] == input->data[7];
}

// Concurrent readers share a cell generation; separate cells cannot reuse one.
bool
CheckConcurrentGenerations(CacheBacking kind) {
    auto input = MakeInput(4 * kSlice);
    CachedStorage storage({{input->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "");
    using Result = std::pair<avocet::detail::ReadLease, uint64_t>;
    std::vector<std::future<Result>> tasks;
    tasks.reserve(8);
    for (size_t i = 0; i < 8; ++i)
        tasks.push_back(std::async(std::launch::async, [&, i] {
            const ByteRange range{0, (i % 4) * kSlice, 1};
            auto lease = storage.Prepare(std::array{range}, kSlice, nullptr);
            const auto generation = lease.LoadGeneration(range);
            return Result{std::move(lease), generation};
        }));

    std::vector<Result> results;
    results.reserve(8);
    for (auto& task : tasks) results.push_back(task.get());
    for (size_t i = 0; i < 4; ++i) {
        if (!results[i].second || results[i].second != results[i + 4].second)
            return false;
        for (size_t j = 0; j < i; ++j)
            if (results[i].second == results[j].second)
                return false;
    }
    return input->reads == 4 && !storage.Evict();
}

bool
CheckCoalescedReads() {
    auto input = MakeInput(6 * kSlice + 13);
    CachedStorage storage({{input->Source(), true}}, CacheBacking::Memory);
    const std::array<ByteRange, 4> ranges{
        {{0, 7, 1}, {0, kSlice, 1}, {0, 4 * kSlice, 1}, {0, 5 * kSlice, 1}}};
    auto lease = storage.Prepare(ranges, 4 * kSlice, nullptr);
    for (const auto range : ranges)
        if (!Equal(lease.Bytes(range),
                   std::span(input->data).subspan(range.offset, range.length)))
            return false;

    // Adjacent missing slices form one source read; the two-slice gap is not fetched.
    return input->requests == std::vector<std::pair<size_t, size_t>>{
                                  {0, 2 * kSlice}, {4 * kSlice, 2 * kSlice}};
}

// A batch must not split a contiguous range merely to fill remaining scratch.
bool
CheckDisjointReadBatches(CacheBacking kind) {
    auto input = MakeInput(8 * kSlice);
    CachedStorage storage({{input->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "");
    const std::array<ByteRange, 3> ranges{{{0, 0, 2 * kSlice},
                                           {0, 3 * kSlice, 3 * kSlice},
                                           {0, 7 * kSlice, kSlice}}};
    {
        auto lease = storage.Prepare(ranges, 6 * kSlice, nullptr);
        for (const auto range : ranges)
            if (!Equal(
                    lease.Bytes(range),
                    std::span(input->data).subspan(range.offset, range.length)))
                return false;
    }
    std::sort(input->requests.begin(), input->requests.end());
    const bool exact =
        input->requests ==
        std::vector<std::pair<size_t, size_t>>{
            {0, 2 * kSlice}, {3 * kSlice, 3 * kSlice}, {7 * kSlice, kSlice}};
    storage.Evict();
    return exact && ReserveAll();
}

// Explicitly requesting the containing slices must preserve I/O and pin limits.
bool
CheckSliceWindows(CacheBacking kind, uint64_t slice) {
    auto input = MakeInput(2 * slice + 17);
    auto other = MakeInput(53);
    CachedStorage storage({{input->Source(), true}, {other->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "",
                          slice);
    const std::array<uint64_t, 2> sizes{input->data.size(), other->data.size()};
    for (const ByteRange range : {ByteRange{0, 7, 1},
                                  {0, slice - 1, 2},
                                  {0, 2 * slice + 16, 1},
                                  {1, 1, 52},
                                  {0, input->data.size(), 0},
                                  {1, 0, 0}}) {
        const auto reads = input->reads.load() + other->reads.load();
        const auto window = storage.SliceWindow(range);
        const auto charge = storage.SlicePinBytes(range);
        if (input->reads.load() + other->reads.load() != reads ||
            window.entry != range.entry)
            return false;
        avocet::detail::ReadPlan before(sizes, std::array{range}, slice);
        avocet::detail::ReadPlan after(sizes, std::array{window}, slice);
        if (!std::ranges::equal(before.Slices(), after.Slices()))
            return false;
        if (!range.length) {
            if (window != range || charge != 0)
                return false;
            continue;
        }
        if (window.offset % slice || window.offset > range.offset ||
            window.length > sizes[window.entry] - window.offset ||
            range.offset + range.length > window.offset + window.length)
            return false;
        if (!charge || !Fails(
                           [&] {
                               storage.Prepare(
                                   std::array{range}, charge - 1, nullptr);
                           },
                           milvus::InsufficientResource))
            return false;
        if (input->reads.load() + other->reads.load() != reads)
            return false;
        {
            auto lease = storage.Prepare(std::array{range}, charge, nullptr);
            if (window != range &&
                !Fails([&] { lease.Bytes(window); }, milvus::UnexpectedError))
                return false;
        }
        const auto requests = input->requests, other_requests = other->requests;
        if (!storage.Evict())
            return false;
        input->requests.clear();
        other->requests.clear();
        {
            auto lease =
                storage.Prepare(std::array{window}, 3 * slice, nullptr);
            const auto& bytes = window.entry == 0 ? input->data : other->data;
            if (!Equal(lease.Bytes(window),
                       std::span(bytes).subspan(window.offset, window.length)))
                return false;
        }
        if (input->requests != requests || other->requests != other_requests)
            return false;
        if (!storage.Evict())
            return false;
        input->requests.clear();
        other->requests.clear();
    }
    for (const ByteRange bad : {ByteRange{2, 0, 0},
                                {0, UINT64_MAX, 1},
                                {0, 1, UINT64_MAX},
                                {1, 54, 0}})
        if (!Fails([&] { storage.SliceWindow(bad); },
                   milvus::DataFormatBroken) ||
            !Fails([&] { storage.SlicePinBytes(bad); },
                   milvus::DataFormatBroken))
            return false;

    const auto cross = storage.SliceWindow({0, slice - 1, 2});
    if (!Fails([&] { storage.Prepare(std::array{cross}, slice, nullptr); },
               milvus::InsufficientResource))
        return false;
    return input->requests.empty() && other->requests.empty() && ReserveAll();
}

bool
CheckReadWindows(uint64_t slice_bytes) {
    auto input = MakeInput(8 * kSlice + 17);
    CachedStorage storage(
        {{input->Source(), true}}, CacheBacking::Memory, "", slice_bytes);
    const std::array<ByteRange, 1> ranges{{{0, 0, input->data.size()}}};
    {
        auto lease = storage.Prepare(ranges, 9 * kSlice, nullptr);
        if (!Equal(lease.Bytes(ranges[0]), input->data) ||
            input->requests !=
                std::vector<std::pair<size_t, size_t>>{{0, 4 * kSlice},
                                                       {4 * kSlice, 4 * kSlice},
                                                       {8 * kSlice, 17}})
            return false;
    }
    return storage.Evict() && ReserveAll();
}

bool
CheckCache(CacheBacking kind) {
    auto input = MakeInput(2 * kSlice + 17);
    auto meta = MakeInput(53);
    auto storage = std::make_unique<CachedStorage>(
        std::vector<CachedEntry>{{input->Source(), true},
                                 {meta->Source(), false}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "");
    if (input->reads != 0 || meta->reads != 0)
        return false;
    const std::array<ByteRange, 2> ranges{{{0, kSlice - 19, 38}, {1, 0, 53}}};
    {
        auto lease = storage->Prepare(ranges, 3 * kSlice, nullptr);
        if (!Equal(lease.Bytes(ranges[0]),
                   std::span(input->data).subspan(kSlice - 19, 38)) ||
            !Equal(lease.Bytes(ranges[1]), meta->data))
            return false;
        if (!Fails([&] { (void)lease.Bytes({0, 0, 1}); },
                   milvus::UnexpectedError))
            return false;
        const auto reads = input->reads.load();
        if (reads == 0 || storage->Evict())
            return false;
        auto again = storage->Prepare(ranges, 3 * kSlice, nullptr);
        if (input->reads != reads ||
            !Equal(again.Bytes(ranges[0]), lease.Bytes(ranges[0])))
            return false;
    }
    if (!storage->Evict())
        return false;

    const auto before = input->reads.load();
    const auto meta_reads = meta->reads.load();
    auto lease = storage->Prepare(ranges, 3 * kSlice, nullptr);
    if (input->reads <= before || meta->reads != meta_reads)
        return false;
    storage.reset();
    return Equal(lease.Bytes(ranges[0]),
                 std::span(input->data).subspan(kSlice - 19, 38));
}

bool
CheckFailures() {
    auto input = MakeInput(2 * kSlice + 17);
    CachedStorage storage({{input->Source(), true}}, CacheBacking::Memory);
    const std::array<ByteRange, 1> both{{{0, 0, 2 * kSlice}}};
    if (!Fails([&] { (void)storage.Prepare(both, kSlice, nullptr); },
               milvus::InsufficientResource) ||
        input->reads != 0)
        return false;
    input->short_read = 64 * 1024;
    input->fail_after = 1;
    if (!Fails([&] { (void)storage.Prepare(both, 2 * kSlice, nullptr); },
               milvus::FileReadFailed))
        return false;

    input->fail_after = -1;
    {
        auto lease = storage.Prepare(both, 2 * kSlice, nullptr);
        if (!Equal(lease.Bytes(both[0]),
                   std::span(input->data).first(2 * kSlice)))
            return false;
    }
    storage.Evict();

    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    milvus::OpContext context(cancelled.getToken());
    const auto reads = input->reads.load();
    if (!Fails([&] { (void)storage.Prepare(both, 2 * kSlice, &context); },
               milvus::FollyCancel) ||
        input->reads != reads)
        return false;

    auto small = MakeInput(123);
    auto source = small->Source();
    source.crc32c ^= 1;
    CachedStorage corrupt({{source, true}}, CacheBacking::Memory);
    const std::array<ByteRange, 1> range{{{0, 0, 1}}};
    return Fails([&] { (void)corrupt.Prepare(range, kSlice, nullptr); },
                 milvus::DataFormatBroken);
}

bool
CheckPartialPrepare(CacheBacking kind) {
    auto first = MakeInput(kSlice + 17);
    auto second = MakeInput(31);
    auto empty = MakeInput(0);
    CachedStorage storage({{first->Source(), true},
                           {second->Source(), true},
                           {empty->Source(), false}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "");
    const std::array<ByteRange, 3> ranges{
        {{0, kSlice, 17}, {1, 0, 31}, {2, 0, 0}}};
    second->fail_after = 0;
    if (!Fails([&] { (void)storage.Prepare(ranges, 2 * kSlice, nullptr); },
               milvus::FileReadFailed) ||
        first->reads != 1 || !storage.Evict())
        return false;

    // A failed multi-entry Prepare must release all previously acquired pins.
    if (!ReserveAll())
        return false;
    second->fail_after = -1;

    auto lease = storage.Prepare(ranges, 2 * kSlice, nullptr);
    return first->reads == 2 && empty->reads == 0 &&
           Equal(lease.Bytes(ranges[0]), std::span(first->data).last(17)) &&
           Equal(lease.Bytes(ranges[1]), second->data);
}

bool
CheckCleanupFailure(CacheBacking kind, bool failed_load) {
    auto input = MakeInput(5 * kSlice);
    auto storage = std::make_unique<CachedStorage>(
        std::vector<CachedEntry>{{input->Source(), true}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "");
    const std::array<ByteRange, 1> range{{{0, 0, 5 * kSlice}}};
    fail_discard = true;
    bool ok;
    if (failed_load) {
        input->fail_after = 1;
        ok = Fails([&] { (void)storage->Prepare(range, 5 * kSlice, nullptr); },
                   milvus::FileReadFailed) &&
             !ReserveAll();
        input->fail_after = -1;
        ok = Fails([&] { (void)storage->Prepare(range, 5 * kSlice, nullptr); },
                   milvus::FileWriteFailed) &&
             ok;
        storage.reset();
    } else {
        // The lease keeps the backing alive after its owner is destroyed.
        auto lease = storage->Prepare(range, 5 * kSlice, nullptr);
        storage.reset();
        ok = Equal(lease.Bytes(range[0]), std::span(input->data));
    }

    // Even when punching fails during destruction, closing the backing frees it.
    ok = ReserveAll() && ok;
    fail_discard = false;
    return ok;
}

bool
CheckAdmission() {
    auto input = MakeInput(kSlice);
    CachedStorage storage({{input->Source(), true}}, CacheBacking::Memory);
    const milvus::cachinglayer::ResourceUsage all{kCapacity, kCapacity};
    auto& manager = Manager::GetInstance();
    if (!manager.ReserveLoadingResourceWithTimeout(
            all, std::chrono::milliseconds(0)))
        return false;
    const std::array<ByteRange, 1> range{{{0, 0, 1}}};
    const bool denied =
        Fails([&] { (void)storage.Prepare(range, kSlice, nullptr); },
              milvus::InsufficientResource);
    manager.ReleaseLoadingResource(all);
    if (!denied || input->reads != 0)
        return false;
    auto lease = storage.Prepare(range, kSlice, nullptr);
    return Equal(lease.Bytes(range[0]), std::span(input->data).first(1));
}

// A batch must not wait for resources retained by its already-completed entries.
bool
CheckBatchAdmission(CacheBacking kind, bool async, bool executor) {
    auto first = MakeInput(9 * kSlice), second = MakeInput(9 * kSlice);
    {
        CachedStorage storage(
            {{first->Source(), true}, {second->Source(), true}},
            kind,
            kind == CacheBacking::LocalFile ? "/tmp" : "",
            kSlice,
            executor ? std::make_shared<folly::CPUThreadPoolExecutor>(2)
                     : nullptr);
        const std::array<ByteRange, 2> ranges{
            {{0, 0, 9 * kSlice}, {1, 0, 9 * kSlice}}};
        const bool denied = Fails(
            [&] {
                if (async)
                    (void)folly::coro::blockingWait(
                        storage.PrepareAsync(ranges, 18 * kSlice, nullptr));
                else
                    (void)storage.Prepare(ranges, 18 * kSlice, nullptr);
            },
            milvus::InsufficientResource);
        if (!denied || first->reads + second->reads != 3)
            return false;
        auto retry =
            storage.Prepare(std::span(ranges).first(1), 9 * kSlice, nullptr);
        if (!Equal(retry.Bytes(ranges[0]), first->data))
            return false;
    }
    return ReserveAll();
}

bool
CheckSharedLoad(std::shared_ptr<folly::Executor> executor = {}) {
    auto input = MakeInput(kSlice + 1);
    CachedStorage storage({{input->Source(), true}},
                          CacheBacking::Memory,
                          "",
                          kSlice,
                          std::move(executor));
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false, released = false;
    input->on_read = [&] {
        std::unique_lock lock(mutex);
        entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return released; });
    };

    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    const std::array<ByteRange, 1> range{{{0, 1, 8}}};
    auto first = std::async(std::launch::async, [&] {
        return Fails([&] { (void)storage.Prepare(range, kSlice, &context); },
                     milvus::FollyCancel);
    });
    {
        std::unique_lock lock(mutex);
        if (!cv.wait_for(
                lock, std::chrono::seconds(5), [&] { return entered; })) {
            released = true;
            cv.notify_all();
            return false;
        }
    }

    std::promise<void> second_started;
    auto second = std::async(std::launch::async, [&] {
        second_started.set_value();
        auto lease = storage.Prepare(range, kSlice, nullptr);
        return Equal(lease.Bytes(range[0]),
                     std::span(input->data).subspan(1, 8));
    });
    second_started.get_future().wait();
    const bool second_waited = second.wait_for(std::chrono::milliseconds(25)) ==
                               std::future_status::timeout;
    cancellation.requestCancellation();
    {
        std::lock_guard lock(mutex);
        released = true;
        cv.notify_all();
    }

    const bool ok = first.get() && second.get();
    return ok && second_waited && input->reads == 1;
}

// A cache-only attempt owns every requested pin or starts no read and retains none.
bool
CheckTryPreparation(CacheBacking kind) {
    auto input = MakeInput(17), other = MakeInput(31);
    CachedStorage storage({{input->Source(), true}, {other->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "");
    const std::array<ByteRange, 2> ranges{{{0, 1, 9}, {1, 3, 7}}};
    if (storage.TryPrepare(ranges, 2 * kSlice, nullptr) || input->reads ||
        other->reads)
        return false;
    {
        auto first =
            storage.Prepare(std::span(ranges).first(1), kSlice, nullptr);
    }
    if (storage.TryPrepare(ranges, 2 * kSlice, nullptr) || input->reads != 1 ||
        other->reads || !storage.Evict())
        return false;

    { auto all = storage.Prepare(ranges, 2 * kSlice, nullptr); }
    const auto reads = input->reads + other->reads;
    auto ready = storage.TryPrepare(ranges, 2 * kSlice, nullptr);
    if (!ready)
        throw std::runtime_error(
            "cache-only preparation did not return ready pins");
    if (!Equal(ready->Bytes(ranges[0]), std::span(input->data).subspan(1, 9)) ||
        !Equal(ready->Bytes(ranges[1]), std::span(other->data).subspan(3, 7)) ||
        input->reads + other->reads != reads || storage.Evict())
        return false;
    if (!storage.TryPrepare({}, 0, nullptr) ||
        !Fails([&] { (void)storage.TryPrepare(ranges, 0, nullptr); },
               milvus::InsufficientResource))
        return false;

    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    milvus::OpContext context(cancellation.getToken());
    if (!Fails([&] { (void)storage.TryPrepare(ranges, 2 * kSlice, &context); },
               milvus::FollyCancel))
        return false;

    ready.reset();
    if (!storage.Evict())
        return false;

    input->fail_after = 0;
    if (storage.TryPrepare(ranges, 2 * kSlice, nullptr) ||
        input->reads + other->reads != reads)
        return false;
    if (!Fails([&] { (void)storage.Prepare(ranges, 2 * kSlice, nullptr); },
               milvus::FileReadFailed))
        return false;

    input->fail_after = -1;

    { auto all = storage.Prepare(ranges, 2 * kSlice, nullptr); }
    return storage.TryPrepare(ranges, 2 * kSlice, nullptr).has_value();
}

// Ready pins must not enqueue work or reread the source, including full opens.
bool
CheckReadyPreparation(CacheBacking kind, bool async, bool full) {
    class CountingExecutor final : public folly::Executor {
     public:
        void
        add(folly::Func task) override {
            ++calls;
            task();
        }

        std::atomic<size_t> calls{0};
    };

    auto executor = std::make_shared<CountingExecutor>();
    auto input = MakeInput(kSlice + 17);
    auto other = MakeInput(53);
    CachedStorage storage({{input->Source(), true}, {other->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "",
                          kSlice,
                          executor);
    const std::array<ByteRange, 2> ranges{{{0, 7, 9}, {1, 3, 5}}};
    const auto prepare = [&](milvus::OpContext* context = nullptr) {
        if (async)
            return folly::coro::blockingWait(
                full ? storage.PrepareAllAsync(3 * kSlice, context)
                     : storage.PrepareAsync(ranges, 3 * kSlice, context));
        return full ? storage.PrepareAll(3 * kSlice, context)
                    : storage.Prepare(ranges, 3 * kSlice, context);
    };
    const auto valid = [&](const avocet::detail::ReadLease& lease) {
        return Equal(lease.Bytes(ranges[0]),
                     std::span(input->data).subspan(7, 9)) &&
               Equal(lease.Bytes(ranges[1]),
                     std::span(other->data).subspan(3, 5));
    };
    if (!valid(prepare()) || executor->calls == 0)
        return false;

    const auto calls = executor->calls.load();
    const auto reads = input->reads.load() + other->reads.load();
    for (int repeat = 0; repeat < 3; ++repeat)
        if (!valid(prepare()) || executor->calls != calls ||
            input->reads + other->reads != reads) {
            std::cerr << "ready preparation dispatched or reread: async="
                      << async << " full=" << full
                      << " local_file=" << (kind == CacheBacking::LocalFile)
                      << '\n';
            return false;
        }

    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    milvus::OpContext context(cancellation.getToken());
    if (!Fails([&] { (void)prepare(&context); }, milvus::FollyCancel) ||
        executor->calls != calls || !valid(prepare()))
        return false;
    if (!storage.Evict())
        return false;

    input->fail_after = 0;
    if (!Fails([&] { (void)prepare(); }, milvus::FileReadFailed) ||
        executor->calls <= calls)
        return false;

    input->fail_after = -1;
    return valid(prepare()) && input->reads + other->reads > reads;
}

bool
CheckParallelPrepare(CacheBacking kind,
                     bool fail_first,
                     bool cancel,
                     bool full = false) {
    auto first = MakeInput(kSlice);
    auto second = MakeInput(kSlice);
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(2);
    CachedStorage storage({{first->Source(), true}, {second->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "",
                          kSlice,
                          pool);
    std::mutex mutex;
    std::condition_variable cv;
    std::array<bool, 2> entered{}, released{}, finished{};
    const std::array inputs{first, second};
    for (size_t i = 0; i < inputs.size(); ++i)
        inputs[i]->on_read = [&, i] {
            std::unique_lock lock(mutex);
            entered[i] = true;
            cv.notify_all();
            cv.wait(lock, [&] { return released[i]; });
            finished[i] = true;
            cv.notify_all();
        };
    if (fail_first)
        first->fail_after = 0;

    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    const std::array<ByteRange, 2> ranges{{{0, 0, 1}, {1, 0, 1}}};

    auto prepare = std::async(std::launch::async, [&] {
        const auto load = [&] {
            auto lease = full ? storage.PrepareAll(2 * kSlice, &context)
                              : storage.Prepare(ranges, 2 * kSlice, &context);
            return Equal(lease.Bytes(ranges[0]),
                         std::span(first->data).first(1)) &&
                   Equal(lease.Bytes(ranges[1]),
                         std::span(second->data).first(1));
        };
        return fail_first ? Fails(load, milvus::FileReadFailed)
               : cancel   ? Fails(load, milvus::FollyCancel)
                          : load();
    });
    bool concurrent;
    {
        std::unique_lock lock(mutex);
        concurrent = cv.wait_for(lock, std::chrono::seconds(5), [&] {
            return entered[0] && entered[1];
        });
        if (cancel)
            cancellation.requestCancellation();
        released[0] = true;
        cv.notify_all();
        cv.wait_for(lock, std::chrono::seconds(5), [&] { return finished[0]; });
    }

    // A failed or cancelled first entry cannot abandon the second entry's I/O.
    const bool drained = prepare.wait_for(std::chrono::milliseconds(25)) ==
                         std::future_status::timeout;
    {
        std::lock_guard lock(mutex);
        released[1] = true;
        cv.notify_all();
    }
    return prepare.get() && concurrent && drained && storage.Evict() &&
           ReserveAll();
}

// Keep the missing-API check executable before the production implementation exists.
template <typename Storage>
folly::coro::Task<avocet::detail::ReadLease>
PrepareAsync(Storage& storage,
             std::span<const ByteRange> ranges,
             uint64_t limit,
             milvus::OpContext* context) {
    if constexpr (requires { storage.PrepareAsync(ranges, limit, context); })
        return storage.PrepareAsync(ranges, limit, context);
    else
        throw std::runtime_error(
            "asynchronous cache preparation API is missing");
}

template <typename Storage>
folly::coro::Task<avocet::detail::ReadLease>
PrepareAllAsync(Storage& storage, uint64_t limit, milvus::OpContext* context) {
    if constexpr (requires { storage.PrepareAllAsync(limit, context); })
        return storage.PrepareAllAsync(limit, context);
    else
        throw std::runtime_error(
            "asynchronous full cache preparation API is missing");
}

template <typename Storage>
avocet::detail::ReadLease
PrepareAll(Storage& storage,
           uint64_t limit,
           milvus::OpContext* context,
           int mode) {
    if (mode < 2)
        return storage.PrepareAll(limit, context);
    return folly::coro::blockingWait(PrepareAllAsync(storage, limit, context));
}

// 0: synchronous caller; 1/2: async with caller/configured executor; 3: inherited
// cancellation; 4/5: full preparation with caller/inherited cancellation.
// Two pending reads must coexist with the parent on one worker.
bool
CheckCoroutinePrepare(CacheBacking kind, bool fail, bool cancel, int mode = 0) {
    class DeferredInput final : public Input {
     public:
        using Input::Input;
        std::promise<void> issued;
        folly::Promise<folly::Unit> release;

        size_t
        ReadAt(void*, size_t, size_t) override {
            throw milvus::SegcoreError(milvus::Unsupported,
                                       "fixture requires asynchronous reads");
        }

        folly::SemiFuture<size_t>
        ReadAtAsync(void* output, size_t offset, size_t size) override {
            auto future = release.getSemiFuture().deferValue(
                [this, output, offset, size](folly::Unit) {
                    return Input::ReadAt(output, offset, size);
                });
            issued.set_value();
            return future;
        }
    };

    auto first =
        std::make_shared<DeferredInput>(std::vector<uint8_t>(kSlice, 17));
    auto second =
        std::make_shared<DeferredInput>(std::vector<uint8_t>(kSlice, 29));
    first->owner = first;
    second->owner = second;
    if (fail)
        first->fail_after = 0;
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    CachedStorage storage({{first->Source(), true}, {second->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "",
                          kSlice,
                          (mode == 1 || mode == 4) ? nullptr : pool);

    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    const std::array<ByteRange, 2> ranges{{{0, 0, 1}, {1, 0, 1}}};
    auto prepared = std::async(std::launch::async, [&] {
        const auto load = [&] {
            auto lease =
                mode == 0
                    ? storage.Prepare(ranges, 2 * kSlice, &context)
                    : folly::coro::co_withCancellation(
                          (mode == 3 || mode == 5) ? cancellation.getToken()
                                                   : folly::CancellationToken{},
                          mode >= 4
                              ? PrepareAllAsync(storage,
                                                2 * kSlice,
                                                mode == 5 ? nullptr : &context)
                              : PrepareAsync(storage,
                                             ranges,
                                             2 * kSlice,
                                             mode == 3 ? nullptr : &context))
                          .semi()
                          .via(pool.get())
                          .get();
            return Equal(lease.Bytes(ranges[0]),
                         std::span(first->data).first(1)) &&
                   Equal(lease.Bytes(ranges[1]),
                         std::span(second->data).first(1));
        };
        return fail     ? Fails(load, milvus::FileReadFailed)
               : cancel ? Fails(load, milvus::FollyCancel)
                        : load();
    });

    const auto timeout = std::chrono::seconds(2);
    const bool both_issued = first->issued.get_future().wait_for(timeout) ==
                                 std::future_status::ready &&
                             second->issued.get_future().wait_for(timeout) ==
                                 std::future_status::ready;

    auto probe = std::async(std::launch::async, [&] {
        return storage.TryPrepare(ranges, 2 * kSlice, nullptr);
    });
    const bool probe_ready =
        probe.wait_for(timeout) == std::future_status::ready;

    std::promise<void> other;
    pool->add([&] { other.set_value(); });
    const bool worker_free =
        other.get_future().wait_for(timeout) == std::future_status::ready;

    if (cancel)
        cancellation.requestCancellation();
    first->release.setValue();
    const bool drains_second =
        prepared.wait_for(std::chrono::milliseconds(25)) ==
        std::future_status::timeout;

    // Always release issued work before asserting, including on a failed regression.
    second->release.setValue();
    const bool probe_missed = !probe.get();
    bool correct = false;
    try {
        correct = prepared.get();
    } catch (const std::exception& error) {
        std::cerr << error.what() << "\n";
    }

    pool->join();
    storage.Evict();
    const bool refunded = ReserveAll();
    const bool ok = both_issued && probe_ready && probe_missed && worker_free &&
                    drains_second && correct && refunded;
    if (!ok)
        std::cerr << "coroutine load: backing=" << static_cast<int>(kind)
                  << " mode=" << mode << " fail=" << fail
                  << " cancel=" << cancel << " issued=" << both_issued
                  << " probe_ready=" << probe_ready
                  << " probe_missed=" << probe_missed
                  << " worker_free=" << worker_free
                  << " drained=" << drains_second << " correct=" << correct
                  << " refunded=" << refunded << '\n';
    return ok;
}

// Four disjoint slices of one entry share a bounded read wave, even on one worker.
bool
CheckDisjointReadWave(CacheBacking kind, bool fail, bool cancel) {
    class DeferredInput final : public Input {
     public:
        using Input::Input;
        std::array<std::promise<void>, 4> issued;
        std::array<folly::Promise<folly::Unit>, 4> release;

        size_t
        ReadAt(void*, size_t, size_t) override {
            throw std::runtime_error("fixture requires asynchronous reads");
        }

        folly::SemiFuture<size_t>
        ReadAtAsync(void* output, size_t offset, size_t size) override {
            const auto i = offset / (2 * kSlice);
            if (i >= issued.size() || offset != i * 2 * kSlice ||
                size != kSlice)
                throw std::runtime_error(
                    "disjoint read fetched a gap or changed its size");
            auto future = release[i].getSemiFuture().deferValue(
                [this, output, offset, size](folly::Unit) {
                    return Input::ReadAt(output, offset, size);
                });
            issued[i].set_value();
            return future;
        }
    };

    auto input =
        std::make_shared<DeferredInput>(std::vector<uint8_t>(7 * kSlice, 29));
    input->owner = input;
    if (fail)
        input->fail_after = 0;
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    CachedStorage storage({{input->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "",
                          kSlice,
                          pool);
    const std::array<ByteRange, 4> ranges{{{0, 0, 1},
                                           {0, 2 * kSlice, 1},
                                           {0, 4 * kSlice, 1},
                                           {0, 6 * kSlice, 1}}};
    if (!Fails([&] { storage.Prepare(ranges, 4 * kSlice - 1, nullptr); },
               milvus::InsufficientResource) ||
        input->reads != 0)
        return false;

    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    auto prepared = std::async(std::launch::async, [&] {
        const auto load = [&] {
            auto lease = storage.Prepare(ranges, 4 * kSlice, &context);
            for (const auto range : ranges)
                if (!Equal(lease.Bytes(range),
                           std::span(input->data).subspan(range.offset, 1)))
                    return false;
            return true;
        };
        return fail     ? Fails(load, milvus::FileReadFailed)
               : cancel ? Fails(load, milvus::FollyCancel)
                        : load();
    });

    const auto timeout = std::chrono::seconds(2);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    bool together = true;
    for (auto& issued : input->issued)
        together = (issued.get_future().wait_until(deadline) ==
                    std::future_status::ready) &&
                   together;

    std::promise<void> other;
    pool->add([&] { other.set_value(); });
    const bool worker_free =
        other.get_future().wait_for(timeout) == std::future_status::ready;

    const milvus::cachinglayer::ResourceUsage remaining{
        (kind == CacheBacking::Memory ? 7 : 11) * static_cast<int64_t>(kSlice),
        (kind == CacheBacking::LocalFile ? 11 : 15) *
            static_cast<int64_t>(kSlice)};
    auto& manager = Manager::GetInstance();
    const bool bounded = manager.ReserveLoadingResourceWithTimeout(
        remaining, std::chrono::milliseconds(0));
    if (bounded)
        manager.ReleaseLoadingResource(remaining);

    if (cancel)
        cancellation.requestCancellation();
    input->release[0].setValue();
    const bool drained = prepared.wait_for(std::chrono::milliseconds(25)) ==
                         std::future_status::timeout;

    // Release all buffers before checking the outcome, including a failing regression.
    for (size_t i = 1; i < input->release.size(); ++i)
        input->release[i].setValue();
    bool correct = false;
    try {
        correct = prepared.get();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
    }

    if (!fail && !cancel) {
        auto warm = storage.Prepare(ranges, 4 * kSlice, nullptr);
        correct = correct && input->reads == 4;
    }

    pool->join();
    storage.Evict();
    const bool refunded = ReserveAll();
    const bool ok =
        together && worker_free && bounded && drained && correct && refunded;
    if (!ok)
        std::cerr << "disjoint wave: backing=" << static_cast<int>(kind)
                  << " fail=" << fail << " cancel=" << cancel
                  << " together=" << together << " worker_free=" << worker_free
                  << " bounded=" << bounded << " drained=" << drained
                  << " correct=" << correct << " refunded=" << refunded << '\n';
    return ok;
}

// Inherited cancellation must reject even empty/all-cached preparations before I/O.
bool
CheckPreCancelled(CacheBacking kind) {
    const auto input = MakeInput(kSlice);
    CachedStorage storage({{input->Source(), true}},
                          kind,
                          kind == CacheBacking::LocalFile ? "/tmp" : "");

    folly::CancellationSource cancellation;
    cancellation.requestCancellation();
    const std::array ranges{ByteRange{0, 0, 1}};
    for (const bool all : {false, true}) {
        if (!Fails(
                [&] {
                    (void)folly::coro::blockingWait(
                        folly::coro::co_withCancellation(
                            cancellation.getToken(),
                            all ? PrepareAllAsync(storage, kSlice, nullptr)
                                : PrepareAsync(
                                      storage, ranges, kSlice, nullptr)));
                },
                milvus::FollyCancel) ||
            input->reads != 0)
            return false;
    }

    CachedStorage empty(
        {}, kind, kind == CacheBacking::LocalFile ? "/tmp" : "");
    return Fails(
               [&] {
                   (void)folly::coro::blockingWait(
                       folly::coro::co_withCancellation(
                           cancellation.getToken(),
                           PrepareAllAsync(empty, 0, nullptr)));
               },
               milvus::FollyCancel) &&
           ReserveAll();
}

bool
CheckResidentPrepare(CacheBacking kind, int mode) {
    const std::array inputs{MakeInput(53),
                            MakeInput(2 * kSlice + 17),
                            MakeInput(kSlice + 31),
                            MakeInput(0)};
    std::vector<CachedEntry> entries;
    entries.reserve(inputs.size());
    uint64_t pinned = 0;
    const auto page = static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
    for (const auto& input : inputs) {
        entries.push_back({input->Source(), true});
        pinned += (input->data.size() + page - 1) / page * page;
    }
    auto storage = std::make_unique<CachedStorage>(
        std::move(entries),
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "",
        kSlice,
        (mode % 2) ? std::make_shared<folly::CPUThreadPoolExecutor>(2)
                   : nullptr);
    if (!Fails([&] { (void)PrepareAll(*storage, pinned - 1, nullptr, mode); },
               milvus::InsufficientResource))
        return false;

    folly::CancellationSource cancelled;
    cancelled.requestCancellation();
    milvus::OpContext context(cancelled.getToken());
    if (!Fails([&] { (void)PrepareAll(*storage, pinned, &context, mode); },
               milvus::FollyCancel))
        return false;
    for (const auto& input : inputs)
        if (input->reads)
            return false;
    {
        auto whole = PrepareAll(*storage, pinned, nullptr, mode);
        std::array<size_t, 4> reads{};
        for (size_t i = 0; i < inputs.size(); ++i) {
            reads[i] = inputs[i]->reads;
            if (!inputs[i]->data.empty() &&
                !Equal(whole.Bytes({i, 0, inputs[i]->data.size()}),
                       inputs[i]->data))
                return false;
            if (reads[i] != (inputs[i]->data.empty() ? 0 : 1))
                return false;
        }
        if (storage->Evict())
            return false;
        {
            auto warm = PrepareAll(*storage, pinned, nullptr, mode);
            for (size_t i = 0; i < inputs.size(); ++i)
                if (inputs[i]->reads != reads[i])
                    return false;
        }

        // The lease retains backing and slots even if the storage owner goes away.
        storage.reset();
        for (size_t i = 0; i < inputs.size(); ++i)
            if (!inputs[i]->data.empty() &&
                !Equal(whole.Bytes({i, 0, inputs[i]->data.size()}),
                       inputs[i]->data))
                return false;
    }
    if (!ReserveAll())
        return false;

    CachedStorage empty(
        {}, kind, kind == CacheBacking::LocalFile ? "/tmp" : "");
    auto no_entries = PrepareAll(empty, 0, nullptr, mode);
    auto input = MakeInput(0);
    CachedStorage empty_entry({{input->Source(), true}},
                              kind,
                              kind == CacheBacking::LocalFile ? "/tmp" : "");
    auto zero = PrepareAll(empty_entry, 0, nullptr, mode);
    return input->reads == 0 && ReserveAll();
}

bool
CheckResidentFailures(CacheBacking kind, int mode) {
    auto first = MakeInput(5 * kSlice + 17), second = MakeInput(kSlice);
    CachedStorage storage(
        {{first->Source(), true}, {second->Source(), true}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "",
        kSlice,
        (mode % 2) ? std::make_shared<folly::CPUThreadPoolExecutor>(2)
                   : nullptr);
    auto& manager = Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage all{kCapacity, kCapacity};
    if (!manager.ReserveLoadingResourceWithTimeout(
            all, std::chrono::milliseconds(0)))
        return false;
    const bool denied =
        Fails([&] { (void)PrepareAll(storage, 8 * kSlice, nullptr, mode); },
              milvus::InsufficientResource);
    manager.ReleaseLoadingResource(all);
    if (!denied || first->reads || second->reads)
        return false;

    // Fail after a full 4 MiB window has already been written into backing.
    first->fail_after = 1;
    if (!Fails([&] { (void)PrepareAll(storage, 8 * kSlice, nullptr, mode); },
               milvus::FileReadFailed))
        return false;
    first->fail_after = -1;
    storage.Evict();
    if (!ReserveAll())
        return false;
    folly::CancellationSource cancel;
    milvus::OpContext context(cancel.getToken());
    first->on_read = [&] { cancel.requestCancellation(); };
    if (!Fails([&] { (void)PrepareAll(storage, 8 * kSlice, &context, mode); },
               milvus::FollyCancel))
        return false;
    first->on_read = {};
    storage.Evict();
    if (!ReserveAll())
        return false;
    first->data.back() ^= 1;
    if (!Fails([&] { (void)PrepareAll(storage, 8 * kSlice, nullptr, mode); },
               milvus::DataFormatBroken))
        return false;
    first->data.back() ^= 1;
    storage.Evict();
    if (!ReserveAll())
        return false;
    {
        auto lease = PrepareAll(storage, 8 * kSlice, nullptr, mode);
        if (!Equal(lease.Bytes({0, 0, first->data.size()}), first->data) ||
            !Equal(lease.Bytes({1, 0, second->data.size()}), second->data))
            return false;
    }
    return storage.Evict() && ReserveAll();
}

bool
CheckResidentMixedCrc(CacheBacking kind, int mode) {
    auto input = MakeInput(2 * kSlice + 17);
    CachedStorage storage(
        {{input->Source(), true}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "",
        kSlice,
        (mode % 2) ? std::make_shared<folly::CPUThreadPoolExecutor>(2)
                   : nullptr);
    {
        auto partial =
            storage.Prepare(std::array{ByteRange{0, 0, 1}}, kSlice, nullptr);
        input->data.back() ^= 1;
        if (!Fails(
                [&] { (void)PrepareAll(storage, 3 * kSlice, nullptr, mode); },
                milvus::DataFormatBroken)) {
            std::cerr << "full preparation accepted mixed-cache corruption\n";
            return false;
        }
        const auto reads = input->reads.load();
        if (!Fails(
                [&] { (void)PrepareAll(storage, 3 * kSlice, nullptr, mode); },
                milvus::DataFormatBroken) ||
            input->reads != reads)
            return false;
        input->data.back() ^= 1;
    }
    if (!storage.Evict() || !ReserveAll())
        return false;
    {
        auto whole = PrepareAll(storage, 3 * kSlice, nullptr, mode);
        if (!Equal(whole.Bytes({0, 0, input->data.size()}), input->data) ||
            storage.Evict())
            return false;
    }
    return storage.Evict() && ReserveAll();
}

bool
CheckRetainedCharge(CacheBacking kind, bool automatic) {
    auto input = MakeInput(kSlice);
    auto storage = std::make_unique<CachedStorage>(
        std::vector<CachedEntry>{{input->Source(), true}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "");
    const std::array<ByteRange, 1> range{{{0, 0, 1}}};
    { auto lease = storage->Prepare(range, kSlice, nullptr); }
    fail_discard = true;
    const bool refused = automatic ? !ReserveAll() : !storage->Evict();
    const bool retained = !ReserveAll();
    fail_discard = false;
    if (!refused || !retained)
        return false;
    if (!Fails([&] { (void)storage->Prepare(range, kSlice, nullptr); },
               milvus::FileWriteFailed))
        return false;
    storage.reset();
    return ReserveAll();
}
}  // namespace

TEST(AvocetCachedStorage, Contracts) {
    Manager::ConfigureTieredStorage(
        {},
        {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    bool ok = true;
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        for (int failure = 0; failure < 4; ++failure)
            ok = CheckIndependentPreparation(kind, failure) && ok;
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        ok = CheckTryPreparation(kind) && ok;
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile}) {
        for (const bool async : {false, true})
            ok = CheckLoadGenerations(kind, async) && ok;
        ok = CheckConcurrentGenerations(kind) && ok;
    }
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        for (const bool async : {false, true})
            for (const bool full : {false, true})
                ok = CheckReadyPreparation(kind, async, full) && ok;
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        for (const bool fail : {false, true})
            for (const bool cancel : {false, true})
                for (int mode = 0; mode < 6; ++mode)
                    ok = CheckCoroutinePrepare(kind, fail, cancel, mode) && ok;
    for (auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        for (int mode = 0; mode < 4; ++mode) {
            ok = CheckResidentMixedCrc(kind, mode) && ok;
            ok = CheckResidentPrepare(kind, mode) && ok;
            ok = CheckResidentFailures(kind, mode) && ok;
        }
    ok = CheckPreCancelled(CacheBacking::Memory) && ok;
    ok = CheckPreCancelled(CacheBacking::LocalFile) && ok;
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        for (const bool fail : {false, true})
            for (const bool cancel : {false, true})
                ok = CheckDisjointReadWave(kind, fail, cancel) && ok;
    ok = CheckCoalescedReads() && ok;
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        ok = CheckDisjointReadBatches(kind) && ok;
    for (auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        for (uint64_t slice : {uint64_t{4096}, kSlice, 2 * kSlice})
            ok = CheckSliceWindows(kind, slice) && ok;
    ok = CheckReadWindows(kSlice) && ok;
    ok = CheckReadWindows(8 * kSlice) && ok;
    ok = CheckCache(CacheBacking::Memory) && ok;
    ok = CheckCache(CacheBacking::LocalFile) && ok;
    ok = CheckFailures() && ok;
    ok = CheckSharedLoad() && ok;
    ok = CheckSharedLoad(std::make_shared<folly::CPUThreadPoolExecutor>(2)) &&
         ok;
    ok = CheckAdmission() && ok;
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile}) {
        ok = CheckParallelPrepare(kind, false, false) && ok;
        ok = CheckParallelPrepare(kind, true, false) && ok;
        ok = CheckParallelPrepare(kind, false, true) && ok;
        ok = CheckParallelPrepare(kind, false, false, true) && ok;
        ok = CheckParallelPrepare(kind, true, false, true) && ok;
        ok = CheckParallelPrepare(kind, false, true, true) && ok;
        ok = CheckPartialPrepare(kind) && ok;
        ok = CheckCleanupFailure(kind, true) && ok;
        ok = CheckCleanupFailure(kind, false) && ok;
        ok = CheckRetainedCharge(kind, false) && ok;
        ok = CheckRetainedCharge(kind, true) && ok;
    }
    ok = ReserveAll() && ok;
    Manager::UpdateConfig(
        std::chrono::milliseconds(-1), std::chrono::milliseconds(0), false, {});
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile})
        for (const bool async : {false, true})
            for (const bool executor : {false, true})
                ok = CheckBatchAdmission(kind, async, executor) && ok;
    if (!ok)
        std::cerr << "cached storage contract failed\n";
    ASSERT_TRUE((ok));
}
