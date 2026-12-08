// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "storage/cached_storage.h"

#include <array>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <future>
#include <iostream>
#include <mutex>
#include <unistd.h>
#include "cachinglayer/Manager.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/hash/Checksum.h"

namespace {
using avocet::CacheBacking;
enum class Fault { None, Io, Full, Short, Interrupted, Zero };

struct WriteGate {
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false;
    bool released = false;
    Fault fault;
    size_t calls = 0;
};

std::atomic<WriteGate*> active_gate{nullptr};
}  // namespace

extern "C" {
ssize_t
__real_pwrite(int, const void*, size_t, off_t);

ssize_t
__wrap_pwrite(int fd, const void* data, size_t size, off_t offset) {
    if (auto* gate = active_gate.load()) {
        std::unique_lock lock(gate->mutex);
        const auto call = ++gate->calls;
        if (call == 1) {
            gate->entered = true;
            gate->cv.notify_all();
            gate->cv.wait(lock, [&] { return gate->released; });
        }
        if (call > 1 &&
            (gate->fault == Fault::Io || gate->fault == Fault::Full)) {
            errno = gate->fault == Fault::Io ? EIO : ENOSPC;
            return -1;
        }
        if (gate->fault == Fault::Interrupted && call == 1) {
            errno = EINTR;
            return -1;
        }
        if (gate->fault == Fault::Zero)
            return 0;
        if (gate->fault == Fault::Short)
            size = std::min(size, size_t{7001});
    }
    return __real_pwrite(fd, data, size, offset);
}
}

namespace {
using namespace avocet::detail;
constexpr size_t kSlice = 1024 * 1024;
constexpr int64_t kCapacity = 16 * kSlice;

bool
AllFree() {
    auto& manager = milvus::cachinglayer::Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage usage{kCapacity, kCapacity};
    if (!manager.ReserveLoadingResourceWithTimeout(
            usage, std::chrono::milliseconds(0)))
        return false;
    manager.ReleaseLoadingResource(usage);
    return true;
}

bool
CheckSchedulingFailureAndMemory() {
    std::vector<uint8_t> bytes(kSlice, 19);
    auto input =
        std::make_shared<milvus::MemoryInputStream>(bytes.data(), bytes.size());
    bool reject = true;
    size_t scheduled = 0;
    const avocet::LocalFileIO schedule =
        [&](std::function<void()> operation) -> folly::coro::Task<void> {
        ++scheduled;
        if (reject)
            throw milvus::SegcoreError(milvus::InsufficientResource,
                                       "injected scheduling failure");
        operation();
        co_return;
    };

    const std::array<ByteRange, 1> range{{{0, 0, kSlice}}};
    for (const auto kind : {CacheBacking::Memory, CacheBacking::LocalFile}) {
        CachedStorage storage({{{input,
                                 0,
                                 bytes.size(),
                                 ~folly::crc32c(bytes.data(), bytes.size())},
                                true}},
                              kind,
                              kind == CacheBacking::LocalFile ? "/tmp" : "",
                              kSlice,
                              {},
                              schedule);
        try {
            const auto lease = storage.Prepare(range, kSlice, nullptr);
            if (kind == CacheBacking::LocalFile || scheduled != 0)
                return false;
        } catch (const milvus::SegcoreError& error) {
            if (kind != CacheBacking::LocalFile ||
                error.get_error_code() != milvus::InsufficientResource)
                return false;
        }

        storage.Evict();
        if (!AllFree())
            return false;
        if (kind == CacheBacking::LocalFile) {
            reject = false;
            { const auto lease = storage.Prepare(range, kSlice, nullptr); }
            storage.Evict();
            if (scheduled != 2 || !AllFree())
                return false;
        }
    }
    return true;
}

bool
Check(Fault fault, bool cancel, bool async) {
    std::vector<uint8_t> bytes(kSlice, 37);
    auto input =
        std::make_shared<milvus::MemoryInputStream>(bytes.data(), bytes.size());
    auto reads = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    auto writes = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    std::atomic<size_t> scheduled{0};
    const avocet::LocalFileIO schedule =
        [writes, &scheduled](
            std::function<void()> operation) -> folly::coro::Task<void> {
        ++scheduled;
        const auto run = [&]() -> folly::coro::Task<void> {
            operation();
            co_return;
        };
        co_await folly::coro::co_withCancellation(
            folly::CancellationToken{},
            folly::coro::co_withExecutor(writes.get(), run()));
    };

    CachedStorage storage(
        {{{input, 0, bytes.size(), ~folly::crc32c(bytes.data(), bytes.size())},
          true}},
        CacheBacking::LocalFile,
        "/tmp",
        kSlice,
        reads,
        schedule);

    WriteGate gate{.fault = fault};
    active_gate = &gate;
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());

    const std::array<ByteRange, 1> range{{{0, 0, kSlice}}};
    auto prepared = std::async(std::launch::async, [&] {
        try {
            const auto lease =
                async ? folly::coro::co_withCancellation(
                            cancellation.getToken(),
                            storage.PrepareAsync(range, kSlice, nullptr))
                            .semi()
                            .via(reads.get())
                            .get()
                      : storage.Prepare(range, kSlice, &context);
            const auto result = lease.Bytes(range[0]);
            return std::equal(
                       result.begin(), result.end(), bytes.begin(), bytes.end())
                       ? 0
                       : -1;
        } catch (const milvus::SegcoreError& error) {
            return static_cast<int>(error.get_error_code());
        }
    });

    bool entered;
    {
        std::unique_lock lock(gate.mutex);
        entered = gate.cv.wait_for(
            lock, std::chrono::seconds(2), [&] { return gate.entered; });
    }

    auto other = std::make_shared<std::promise<void>>();
    reads->add([other] { other->set_value(); });
    const bool worker_free =
        other->get_future().wait_for(std::chrono::seconds(2)) ==
        std::future_status::ready;

    if (cancel)
        cancellation.requestCancellation();
    const bool pending = prepared.wait_for(std::chrono::milliseconds(25)) ==
                         std::future_status::timeout;
    const bool charged = !AllFree();
    {
        std::lock_guard lock(gate.mutex);
        gate.released = true;
    }
    gate.cv.notify_all();

    // Drain even a failed regression before destroying its borrowed write buffer.
    const auto result = prepared.get();
    active_gate = nullptr;
    const int expected = fault == Fault::Io || fault == Fault::Zero
                             ? milvus::FileWriteFailed
                         : fault == Fault::Full ? milvus::InsufficientResource
                         : cancel               ? milvus::FollyCancel
                                                : 0;
    storage.Evict();
    const bool refunded = AllFree();

    bool recovered;
    {
        const auto lease = storage.Prepare(range, kSlice, nullptr);
        const auto result = lease.Bytes(range[0]);
        recovered = std::equal(
            result.begin(), result.end(), bytes.begin(), bytes.end());
    }
    storage.Evict();

    const bool ok = entered && worker_free && pending && charged &&
                    result == expected && scheduled > 0 && refunded &&
                    recovered && AllFree();
    if (!ok)
        std::cerr << "write fault=" << static_cast<int>(fault)
                  << " async=" << async << " cancel=" << cancel
                  << " entered=" << entered << " worker_free=" << worker_free
                  << " pending=" << pending << " charged=" << charged
                  << " result=" << result << " expected=" << expected
                  << " scheduled=" << scheduled << " refunded=" << refunded
                  << " recovered=" << recovered << '\n';
    return ok;
}
}  // namespace

TEST(AvocetCachedWrite, Contracts) {
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    bool ok = CheckSchedulingFailureAndMemory();
    for (const auto fault : {Fault::None,
                             Fault::Io,
                             Fault::Full,
                             Fault::Short,
                             Fault::Interrupted,
                             Fault::Zero})
        for (const bool cancel : {false, true})
            for (const bool async : {false, true})
                ok = Check(fault, cancel, async) && ok;
    ASSERT_TRUE((ok && AllFree()));
}
