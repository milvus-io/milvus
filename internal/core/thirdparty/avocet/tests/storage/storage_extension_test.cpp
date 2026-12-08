// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include "avocet/extension/cached_storage.h"
#include "cachinglayer/Manager.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/coro/BlockingWait.h"
#include "folly/hash/Checksum.h"
#include <array>
#include <atomic>
#include <unistd.h>

namespace {
using namespace avocet::extension;
class Input : public milvus::MemoryInputStream {
 public:
    explicit Input(size_t size) : Input(std::vector<uint8_t>(size, 73)) {
    }
    size_t
    ReadAt(void* out, size_t offset, size_t size) override {
        ++reads;
        if (fail)
            throw milvus::SegcoreError(milvus::FileReadFailed,
                                       "injected source failure");
        return milvus::MemoryInputStream::ReadAt(out, offset, size);
    }
    std::vector<uint8_t> data;
    std::atomic<size_t> reads{0};
    bool fail = false;

 private:
    explicit Input(std::vector<uint8_t> bytes)
        : milvus::MemoryInputStream(bytes.data(), bytes.size()),
          data(std::move(bytes)) {
    }
};

template <class F>
void
Fails(F&& action, milvus::ErrorCode code) {
    try {
        action();
        FAIL() << "expected read failure";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), code);
    }
}
}  // namespace

TEST(AvocetStorageExtension, PinsAndAuthorizationSurviveOwnerRelease) {
    using namespace avocet::extension;
    constexpr int64_t capacity = 32 * 1024 * 1024;
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {capacity, capacity, capacity, capacity, capacity, capacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    const auto page_size = sysconf(_SC_PAGESIZE);
    ASSERT_GT(page_size, 0);
    const uint64_t page = page_size;
    const uint64_t size = 4 * page;
    const std::array<EntryRange, 2> requests{{{0, 10, 20}, {0, page + 11, 15}}};
    const std::array<uint64_t, 1> sizes{size};
    ReadPlan plan(sizes, requests, page);
    EXPECT_EQ(plan.Bytes().size(), 2);
    ASSERT_EQ(plan.Slices().size(), 1);
    EXPECT_EQ(plan.Slices()[0], (EntrySliceRange{0, 0, 2}));
    EXPECT_FALSE(plan.Covers({0, 0, 1}));

    for (const auto backing :
         {avocet::CacheBacking::Memory, avocet::CacheBacking::LocalFile}) {
        const std::string directory =
            backing == avocet::CacheBacking::LocalFile ? "/tmp" : "";
        for (bool async : {false, true}) {
            auto input = std::make_shared<Input>(size + 7);
            const avocet::EntrySource source{
                input, 7, size, ~folly::crc32c(input->data.data() + 7, size)};
            auto storage = std::make_unique<CachedStorage>(
                std::vector<CachedEntry>{{source, true}},
                backing,
                directory,
                page);
            EXPECT_FALSE(storage->TryPrepare(requests, 2 * page, nullptr));
            EXPECT_EQ(input->reads, 0);
            Fails([&] { storage->Prepare(requests, page, nullptr); },
                  milvus::InsufficientResource);
            EXPECT_EQ(input->reads, 0);
            std::optional<ReadLease> lease;
            if (async)
                lease.emplace(folly::coro::blockingWait(
                    storage->PrepareAsync(requests, 2 * page, nullptr)));
            else
                lease.emplace(storage->Prepare(requests, 2 * page, nullptr));
            const auto generation = lease->LoadGeneration(requests[0]);
            EXPECT_GT(generation, 0);
            const auto bytes = lease->Bytes(requests[0]);
            ASSERT_EQ(bytes.size(), 20);
            EXPECT_EQ(bytes.front(), 73);
            Fails([&] { lease->Bytes({0, 0, 1}); }, milvus::UnexpectedError);
            EXPECT_FALSE(storage->Evict());
            lease.reset();
            EXPECT_TRUE(storage->Evict());
            const auto reads = input->reads.load();
            EXPECT_FALSE(storage->TryPrepare(requests, 2 * page, nullptr));
            EXPECT_EQ(input->reads, reads);
            lease.emplace(storage->Prepare(requests, 2 * page, nullptr));
            EXPECT_GT(lease->LoadGeneration(requests[0]), generation);
            auto moved = std::move(*lease);
            Fails([&] { lease->Bytes(requests[0]); }, milvus::UnexpectedError);
            storage.reset();
            input.reset();
            EXPECT_EQ(moved.Bytes(requests[1]).front(), 73);
            EXPECT_GT(moved.LoadGeneration(requests[1]), 0);
        }
        auto input = std::make_shared<Input>(size);
        avocet::EntrySource source{
            input, 0, size, ~folly::crc32c(input->data.data(), size)};
        CachedStorage resident({{source, false}}, backing, directory, page);
        {
            auto all = resident.PrepareAll(size, nullptr);
            EXPECT_EQ(all.Bytes({0, 0, size}).size(), size);
        }
        EXPECT_FALSE(resident.Evict());
        const std::array<EntryRange, 1> whole{{{0, 0, size}}};
        EXPECT_TRUE(resident.TryPrepare(whole, size, nullptr));
        source.crc32c ^= 1;
        CachedStorage corrupt({{source, true}}, backing, directory, page);
        Fails([&] { corrupt.PrepareAll(size, nullptr); },
              milvus::DataFormatBroken);
        input->fail = true;
        CachedStorage failed({{source, true}}, backing, directory, page);
        Fails([&] { failed.Prepare(whole, size, nullptr); },
              milvus::FileReadFailed);
        folly::CancellationSource cancellation;
        milvus::OpContext context(cancellation.getToken());
        cancellation.requestCancellation();
        const auto reads = input->reads.load();
        Fails([&] { failed.Prepare(whole, size, &context); },
              milvus::FollyCancel);
        EXPECT_EQ(input->reads, reads);
    }
}
