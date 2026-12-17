// Copyright (C) 2019-2025 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <thread>

#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Utils.h"
#include "cachinglayer/lrucache/DList.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/executors/ManualExecutor.h"
#include "gtest/gtest.h"
#include "segcore/storagev1translator/ChunkTranslator.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/ThreadPools.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::segcore::storagev1translator;

class ChunkTranslatorAwaitTest : public ::testing::TestWithParam<bool> {};

TEST_P(ChunkTranslatorAwaitTest, DownloadYieldsAndDrainsBeforeCancellation) {
    auto schema = std::make_shared<Schema>();
    const auto field = schema->AddDebugField("value", DataType::INT64);
    const auto dataset = DataGen(schema, 16);
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    const auto load_info = PrepareInsertBinlog(
        kCollectionID, kPartitionID, kSegmentID, dataset, cm);
    const auto& info = load_info.field_infos.at(field.get());
    auto& pool = ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
    const auto previous_threads = pool.numThreads();
    pool.setNumThreads(1);
    auto restore =
        folly::makeGuard([&] { pool.setNumThreads(previous_threads); });
    folly::CPUThreadPoolExecutor caller(1);
    for (const bool cancel : {false, true}) {
        ChunkTranslator translator(
            kSegmentID,
            (*schema)[field],
            FieldDataInfo(field.get(), 16, TestMmapPath),
            {{info.insert_files.front(), 16, info.memory_sizes.front()}},
            GetParam(),
            true,
            proto::common::LoadPriority::LOW,
            "disable",
            MmapChunkWritebackMode::Disabled);
        const std::vector<cachinglayer::cid_t> cids{0};
        std::promise<void> started;
        auto started_future = started.get_future();
        std::promise<void> release;
        auto released = release.get_future().share();
        pool.add([&] {
            started.set_value();
            released.wait();
        });
        folly::CancellationSource cancellation;
        std::future<
            std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<Chunk>>>>
            operation;
        auto cleanup = folly::makeGuard([&] { release.set_value(); });
        ASSERT_EQ(started_future.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        operation = std::async(std::launch::async, [&] {
            return folly::coro::blockingWait(folly::coro::co_withExecutor(
                &caller,
                folly::coro::co_withCancellation(
                    cancellation.getToken(),
                    translator.get_cells_async(nullptr, cids))));
        });
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (pool.getPendingTaskCount() == 0 &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_GT(pool.getPendingTaskCount(), 0);
        auto marker = std::make_shared<std::promise<void>>();
        auto marker_future = marker->get_future();
        caller.add([marker] { marker->set_value(); });
        EXPECT_EQ(marker_future.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        if (cancel) {
            cancellation.requestCancellation();
        }
        EXPECT_EQ(operation.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
        release.set_value();
        cleanup.dismiss();
        ASSERT_EQ(operation.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        if (cancel) {
            try {
                operation.get();
                FAIL() << "expected cancellation after issued download drains";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
            }
        } else {
            auto cells = operation.get();
            ASSERT_EQ(cells.size(), 1);
            EXPECT_EQ(cells.front().first, 0);
            ASSERT_EQ(cells.front().second->RowNums(), 16);
            const auto* actual = reinterpret_cast<const int64_t*>(
                cells.front().second->RawData());
            const auto expected = dataset.get_col<int64_t>(field);
            for (size_t i = 0; i < expected.size(); ++i) {
                EXPECT_EQ(actual[i], expected[i]);
            }
        }
    }
}

TEST_P(ChunkTranslatorAwaitTest,
       DualFileDemandRealErrorWinsOverCancellationWithoutRetry) {
    using namespace std::chrono_literals;
    namespace cache = milvus::cachinglayer;

    class FaultInjectingChunkManager final : public storage::ChunkManager {
     public:
        explicit FaultInjectingChunkManager(
            storage::ChunkManagerPtr base,
            std::function<void(const std::string&)> on_size)
            : base_(std::move(base)), on_size_(std::move(on_size)) {
        }

        bool
        Exist(const std::string& filepath) override {
            return base_->Exist(filepath);
        }
        uint64_t
        Size(const std::string& filepath) override {
            if (on_size_) {
                on_size_(filepath);
            }
            return base_->Size(filepath);
        }
        uint64_t
        Read(const std::string& filepath, void* buf, uint64_t len) override {
            return base_->Read(filepath, buf, len);
        }
        void
        Write(const std::string& filepath, void* buf, uint64_t len) override {
            base_->Write(filepath, buf, len);
        }
        uint64_t
        Read(const std::string& filepath,
             uint64_t offset,
             void* buf,
             uint64_t len) override {
            return base_->Read(filepath, offset, buf, len);
        }
        void
        Write(const std::string& filepath,
              uint64_t offset,
              void* buf,
              uint64_t len) override {
            base_->Write(filepath, offset, buf, len);
        }
        std::vector<std::string>
        ListWithPrefix(const std::string& filepath) override {
            return base_->ListWithPrefix(filepath);
        }
        void
        Remove(const std::string& filepath) override {
            base_->Remove(filepath);
        }
        std::string
        GetName() const override {
            return base_->GetName();
        }
        std::string
        GetRootPath() const override {
            return base_->GetRootPath();
        }
        std::string
        GetBucketName() const override {
            return base_->GetBucketName();
        }

     private:
        storage::ChunkManagerPtr base_;
        std::function<void(const std::string&)> on_size_;
    };

    auto schema = std::make_shared<Schema>();
    const auto field = schema->AddDebugField("value", DataType::INT64);
    auto base_cm = storage::RemoteChunkManagerSingleton::GetInstance()
                       .GetRemoteChunkManager();
    const auto dataset0 = DataGen(schema, 16);
    const auto dataset1 = DataGen(schema, 16);
    const auto load0 = PrepareInsertBinlog(kCollectionID,
                                           kPartitionID,
                                           kSegmentID + 100,
                                           dataset0,
                                           base_cm,
                                           "",
                                           {},
                                           TestRemotePath + "/v1_dual_a_");
    const auto load1 = PrepareInsertBinlog(kCollectionID,
                                           kPartitionID,
                                           kSegmentID + 101,
                                           dataset1,
                                           base_cm,
                                           "",
                                           {},
                                           TestRemotePath + "/v1_dual_b_");
    const auto& info0 = load0.field_infos.at(field.get());
    const auto& info1 = load1.field_infos.at(field.get());
    const std::string files[2] = {info0.insert_files.front(),
                                  info1.insert_files.front()};
    ASSERT_NE(files[0], files[1]);
    const int64_t mem_sizes[2] = {info0.memory_sizes.front(),
                                  info1.memory_sizes.front()};

    auto& pool = ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
    const auto previous_threads = pool.numThreads();
    if (previous_threads < 2) {
        pool.setNumThreads(2);
    }
    auto restore =
        folly::makeGuard([&] { pool.setNumThreads(previous_threads); });

    // Exercise both cell orderings so whichever order CacheSlot resolves {0, 1}
    // into cids, one pass puts the cancelling/succeeding file A strictly before
    // the failing file B in ChunkTranslator::load_cells' drain loop.
    for (const int b_idx : {0, 1}) {
        SCOPED_TRACE(b_idx);
        const int a_idx = 1 - b_idx;
        const std::string unique_b_error =
            "v1-cell-b-unique-io-error-" + std::to_string(b_idx);

        std::atomic<int> b_reads{0};
        std::promise<void> a_entered_p, b_entered_p, waiter_joined_p,
            b_failed_p;
        auto a_entered = a_entered_p.get_future().share();
        auto b_entered = b_entered_p.get_future().share();
        auto waiter_joined = waiter_joined_p.get_future().share();
        auto b_failed = b_failed_p.get_future().share();
        folly::CancellationSource owner_cancel;

        auto injected_cm = std::make_shared<FaultInjectingChunkManager>(
            base_cm, [&](const std::string& path) {
                if (path == files[a_idx]) {
                    a_entered_p.set_value();
                    EXPECT_EQ(b_entered.wait_for(5s),
                              std::future_status::ready);
                    EXPECT_EQ(b_failed.wait_for(5s), std::future_status::ready);
                    owner_cancel.requestCancellation();
                    return;
                }
                if (path == files[b_idx]) {
                    ++b_reads;
                    b_entered_p.set_value();
                    EXPECT_EQ(a_entered.wait_for(5s),
                              std::future_status::ready);
                    EXPECT_EQ(waiter_joined.wait_for(5s),
                              std::future_status::ready);
                    b_failed_p.set_value();
                    ThrowInfo(ErrorCode::S3Error, "{}", unique_b_error);
                }
            });

        auto translator = std::make_unique<ChunkTranslator>(
            kSegmentID + 100 + b_idx,
            (*schema)[field],
            FieldDataInfo(field.get(), 32, TestMmapPath),
            std::vector<ChunkTranslator::FileInfo>{
                {files[0], 16, mem_sizes[0]},
                {files[1], 16, mem_sizes[1]}},
            GetParam(),
            true,
            proto::common::LoadPriority::LOW,
            "disable",
            MmapChunkWritebackMode::Disabled,
            injected_cm);

        const cache::ResourceUsage limit{64 << 20, 64 << 20};
        auto dlist = std::make_shared<cache::internal::DList>(
            true, limit, limit, limit, cache::EvictionConfig{});
        auto slot = std::make_shared<cache::CacheSlot<milvus::Chunk>>(
            std::move(translator), dlist.get(), true, true, true, 5s, 0ms);

        OpContext owner(owner_cancel.getToken()), peer;
        auto owner_future = std::async(std::launch::async, [&] {
            return cache::SemiInlineGet(slot->PinCells(&owner, {0, 1}));
        });
        ASSERT_EQ(a_entered.wait_for(5s), std::future_status::ready);
        ASSERT_EQ(b_entered.wait_for(5s), std::future_status::ready);

        folly::ManualExecutor peer_exec;
        auto peer_future = slot->PinCells(&peer, {b_idx}).via(&peer_exec);
        peer_exec.drain();
        EXPECT_FALSE(peer_future.isReady());
        waiter_joined_p.set_value();

        try {
            (void)owner_future.get();
            FAIL() << "expected B's S3Error for owner";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::S3Error);
            EXPECT_NE(std::string(error.what()).find(unique_b_error),
                      std::string::npos)
                << error.what();
        }
        peer_exec.waitFor(peer_future);
        try {
            (void)std::move(peer_future).get();
            FAIL() << "expected B's S3Error for peer waiter";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::S3Error);
            EXPECT_NE(std::string(error.what()).find(unique_b_error),
                      std::string::npos)
                << error.what();
        }
        EXPECT_EQ(b_reads.load(), 1);
        EXPECT_FALSE(slot->IsCached(b_idx));
        ASSERT_TRUE(cache::SemiInlineGet(
            dlist->ReserveLoadingResourceWithTimeout(limit, 0ms)));
        dlist->ReleaseLoadingResource(limit);
    }
}

INSTANTIATE_TEST_SUITE_P(ChunkTranslator,
                         ChunkTranslatorAwaitTest,
                         ::testing::Bool());
