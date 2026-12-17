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

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <vector>

#include <folly/executors/ManualExecutor.h>
#include <gtest/gtest.h>

#include "mmap/ChunkPrefetch.h"

namespace milvus {
namespace {
namespace cache = cachinglayer;
using namespace std::chrono_literals;
using Id = cache::cid_t;
using Ids = std::vector<Id>;
using Usage = cache::ResourceUsage;
using cache::SemiInlineGet;

template <typename Fn>
void
ExpectCacheError(ErrorCode expected, Fn&& fn) {
    try {
        fn();
        FAIL() << "expected cache error " << expected;
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), expected);
    }
}

struct Cell {
    Usage size;
    Usage
    CellByteSize() const {
        return size;
    }
};

struct Gate {
    void
    Pause() {
        entered.set_value();
        if (resume.get_future().wait_for(10s) != std::future_status::ready) {
            throw SegcoreError(ErrorCode::FileReadFailed,
                               "test gate timed out");
        }
    }

    std::promise<void> entered;
    std::promise<void> resume;
};

// Exercise the production slot, promise handoff, DList and publication path.
// Only the translator's I/O and estimate timing are controlled by the test.
class Loader final : public cache::Translator<Cell>,
                     public cache::StreamingTranslator<Cell> {
 public:
    size_t
    num_cells() const override {
        return 2;
    }

    Id
    cell_id_of(cache::uid_t id) const override {
        return id;
    }

    const std::string&
    key() const override {
        return key_;
    }

    cache::Meta*
    meta() override {
        return &meta_;
    }

    Ids
    bonus_cells_to_be_loaded(const Ids& ids) const override {
        return include_neighbor && ids == Ids{1} ? Ids{0} : Ids{};
    }

    int64_t
    cells_storage_bytes(const Ids& ids) const override {
        int64_t sum = 0;
        for (auto id : ids) {
            sum += id == 0 ? first_size : 1;
        }
        return sum;
    }

    cache::LoadingResourceUsage
    estimated_loading_usage(const Ids& ids) const override {
        if (on_estimate) {
            on_estimate(ids);
        }
        auto bytes = cells_storage_bytes(ids);
        return {{bytes, 0}, {bytes, 0}, {}};
    }

    std::vector<std::pair<Id, std::unique_ptr<Cell>>>
    get_cells(OpContext*, const Ids&) override {
        ADD_FAILURE() << "expected streaming publication";
        return {};
    }

    folly::coro::Task<void>
    load_cells(OpContext* ctx,
               const Ids& ids,
               Publish publish,
               bool hint) override {
        ++loads;
        if (on_load) {
            on_load(ctx, ids, publish, hint);
        } else {
            for (auto id : ids) {
                publish(id,
                        std::make_unique<Cell>(
                            Usage{cells_storage_bytes({id}), 0}));
            }
        }
        co_return;
    }

    std::atomic<int> loads{0};
    int64_t first_size{1};
    bool include_neighbor{false};
    std::function<void(const Ids&)> on_estimate;
    std::function<void(OpContext*, const Ids&, const Publish&, bool)> on_load;

 private:
    std::string key_{"cache-prefetch-test"};
    cache::Meta meta_{cache::StorageType::MEMORY,
                      cache::CellIdMappingMode::IDENTICAL,
                      cache::CellDataType::OTHER,
                      CacheWarmupPolicy_Disable,
                      true};
};

struct Domain {
    using Slot = cache::CacheSlot<Cell>;
    const Usage limit{6, 0};
    std::shared_ptr<cache::internal::DList> list =
        std::make_shared<cache::internal::DList>(
            true, limit, limit, limit, cache::EvictionConfig{});
    Loader* loader;
    std::shared_ptr<Slot> slot;

    Domain() {
        auto owned = std::make_unique<Loader>();
        loader = owned.get();
        slot = std::make_shared<Slot>(
            std::move(owned), list.get(), true, true, true, 3s, 0ms);
    }

    bool
    CanReserve(int64_t bytes) {
        Usage size{bytes, 0};
        if (!SemiInlineGet(
                list->ReserveLoadingResourceWithTimeout(size, 0ms))) {
            return false;
        }
        list->ReleaseLoadingResource(size);
        return true;
    }
};

TEST(CachePrefetchTest, SingleCellAndNestedReaderShareStartedReadAfterCancel) {
    for (bool via_reader : {false, true}) {
        Domain d;
        Gate gate;
        folly::CancellationSource early_return;
        OpContext owner(early_return.getToken()), demand;
        d.loader->on_load =
            [&](OpContext* ctx, const Ids&, const auto& publish, bool hint) {
                EXPECT_TRUE(hint);
                EXPECT_TRUE(ctx->speculative);
                EXPECT_EQ(ctx->sequence_id, owner.sequence_id);
                gate.Pause();
                EXPECT_FALSE(ctx->cancellation_token.isCancellationRequested());
                publish(0, std::make_unique<Cell>(Usage{1, 0}));
            };
        auto warm = std::async(std::launch::async, [&] {
            ScopedPrefetchOpContext prefetch(&owner);
            if (via_reader) {
                // Index readers pin normally, forwarding the context.
                d.slot->PinOneCellDirect(prefetch.get(), 0);
            } else {
                PrefetchColdChunks(*d.slot, prefetch.get(), {0});
            }
        });
        ASSERT_EQ(gate.entered.get_future().wait_for(3s),
                  std::future_status::ready);
        folly::ManualExecutor executor;
        auto joined = d.slot->PinCells(&demand, {0}).via(&executor);
        executor.drain();
        EXPECT_FALSE(joined.isReady());
        early_return.requestCancellation();
        gate.resume.set_value();
        warm.get();
        executor.waitFor(joined);
        EXPECT_NE(std::move(joined).get()->get_cell_of(0), nullptr);
        EXPECT_EQ(d.loader->loads, 1);
        EXPECT_EQ(demand.storage_usage.scanned_cold_bytes.load(), 0);
        EXPECT_EQ(demand.storage_usage.scanned_total_bytes.load(), 1);
    }
}

TEST(CachePrefetchTest, HintSkipsBusyCellAndReleasesTheLastEvictableCell) {
    Domain d;
    Gate gate;
    std::atomic<bool> first{true};
    d.loader->first_size = 3;
    d.loader->on_estimate = [&](const Ids& ids) {
        if (ids == Ids{0} && first.exchange(false)) {
            gate.Pause();
        }
    };
    auto foreground = std::async(std::launch::async, [&] {
        return SemiInlineGet(d.slot->PinCells(nullptr, {0}));
    });
    ASSERT_EQ(gate.entered.get_future().wait_for(3s),
              std::future_status::ready);
    auto hint = std::async(std::launch::async, [&] {
        d.slot->PrefetchCells(nullptr, {0, 1});
        d.slot->PrefetchCells(nullptr, {0});
        OpContext ctx;
        ctx.speculative = true;
        EXPECT_THROW(d.slot->PinCellsDirect(&ctx, {0}),
                     cache::PrefetchDeferred);
    });
    EXPECT_EQ(hint.wait_for(2s), std::future_status::ready);
    EXPECT_TRUE(d.slot->IsCached(1));
    gate.resume.set_value();
    hint.get();
    EXPECT_NE(foreground.get()->get_cell_of(0), nullptr);
    EXPECT_FALSE(d.slot->IsCached(1));
    EXPECT_EQ(d.loader->loads, 2);
}

TEST(CachePrefetchTest, WaitersRetryAfterDeferredHintAndCancelledTakeover) {
    Domain d;
    const Usage held{5, 0};
    ASSERT_TRUE(
        SemiInlineGet(d.list->ReserveLoadingResourceWithTimeout(held, 0ms)));
    Gate gate;
    std::atomic<bool> first{true};
    d.loader->on_estimate = [&](const Ids&) {
        if (first.exchange(false)) {
            gate.Pause();
        }
    };
    auto hint = std::async(std::launch::async,
                           [&] { d.slot->PrefetchCells(nullptr, {0}); });
    ASSERT_EQ(gate.entered.get_future().wait_for(3s),
              std::future_status::ready);

    folly::CancellationSource stop;
    OpContext owner(stop.getToken()), left, right;
    folly::ManualExecutor takeover, waiters;
    auto a = d.slot->PinCells(&owner, {0}).via(&takeover);
    auto b = d.slot->PinCells(&left, {0}).via(&waiters);
    auto c = d.slot->PinCells(&right, {0}).via(&waiters);
    takeover.drain();
    waiters.drain();
    EXPECT_FALSE(a.isReady() || b.isReady() || c.isReady());
    gate.resume.set_value();
    // The hint needs two units. Its zero-timeout attempt must not queue.
    EXPECT_EQ(hint.wait_for(2s), std::future_status::ready);
    EXPECT_THROW(hint.get(), cache::PrefetchDeferred);

    // Drive a first so it owns the queued reservation. Both peers join it.
    takeover.drain();
    waiters.drain();
    EXPECT_FALSE(a.isReady() || b.isReady() || c.isReady());
    stop.requestCancellation();
    takeover.waitFor(a);
    ExpectCacheError(ErrorCode::FollyCancel, [&] { std::move(a).get(); });
    waiters.drain();
    EXPECT_FALSE(b.isReady() || c.isReady());
    EXPECT_EQ(d.loader->loads, 0);
    d.list->ReleaseLoadingResource(held);
    waiters.waitFor(b);
    waiters.waitFor(c);
    {
        auto first_pin = std::move(b).get();
        auto second_pin = std::move(c).get();
        ASSERT_NE(first_pin->get_cell_of(0), nullptr);
        EXPECT_EQ(first_pin->get_cell_of(0), second_pin->get_cell_of(0));
    }
    EXPECT_EQ(d.loader->loads, 1);
    EXPECT_TRUE(d.slot->ManualEvict(0));
    EXPECT_TRUE(d.CanReserve(6));
}

TEST(CachePrefetchTest, CancelledOwnerStillPropagatesRealReadError) {
    Domain d;
    Gate gate;
    folly::CancellationSource stop;
    OpContext owner(stop.getToken()), peer;
    d.loader->on_load = [&](OpContext* ctx, const Ids&, const auto&, bool) {
        if (ctx == &owner) {
            gate.Pause();
            EXPECT_TRUE(ctx->cancellation_token.isCancellationRequested());
        }
        throw SegcoreError(ErrorCode::DataFormatBroken, "corrupt data");
    };
    auto load = std::async(std::launch::async, [&] {
        return SemiInlineGet(d.slot->PinCells(&owner, {0}));
    });
    ASSERT_EQ(gate.entered.get_future().wait_for(3s),
              std::future_status::ready);
    folly::ManualExecutor executor;
    auto joined = d.slot->PinCells(&peer, {0}).via(&executor);
    executor.drain();
    EXPECT_FALSE(joined.isReady());
    stop.requestCancellation();
    gate.resume.set_value();
    ExpectCacheError(ErrorCode::DataFormatBroken, [&] { load.get(); });
    executor.drain();
    ASSERT_TRUE(joined.isReady());
    ExpectCacheError(ErrorCode::DataFormatBroken,
                     [&] { std::move(joined).get(); });
    EXPECT_EQ(d.loader->loads, 1);
    EXPECT_FALSE(d.slot->IsCached(0));
    EXPECT_TRUE(d.CanReserve(6));
}

TEST(CachePrefetchTest, BonusPublicationCompletesTheOriginalPromise) {
    Domain d;
    d.loader->include_neighbor = true;
    d.loader->on_load =
        [&](OpContext*, const Ids& ids, const auto& publish, bool hint) {
            if (hint) {
                EXPECT_EQ(ids, (Ids{1, 0}));
                publish(1, std::make_unique<Cell>(Usage{1, 0}));
                publish(0, std::make_unique<Cell>(Usage{1, 0}));
                return;
            }
            // The hint loads cell 0 as a bonus while its owner is in I/O.
            d.slot->PrefetchCells(nullptr, {1});
            throw SegcoreError(ErrorCode::DataFormatBroken, "owner failed");
        };
    folly::CancellationSource rescue;
    OpContext owner(rescue.getToken());
    folly::ManualExecutor executor;
    auto load = d.slot->PinCells(&owner, {0}).via(&executor);
    executor.drain();
    EXPECT_TRUE(d.slot->IsCached(0));
    EXPECT_TRUE(load.isReady());
    if (!load.isReady()) {
        // Let a regressed owner exit instead of hanging the test.
        rescue.requestCancellation();
        executor.drain();
    }
    ASSERT_TRUE(load.isReady());
    ExpectCacheError(ErrorCode::DataFormatBroken,
                     [&] { std::move(load).get(); });
    EXPECT_TRUE(d.slot->ManualEvict(0));
    EXPECT_TRUE(d.CanReserve(6));
}

TEST(CachePrefetchTest, DirectPinReportsFailureAfterPublication) {
    Domain d;
    d.loader->on_load = [](OpContext*, const Ids&, const auto& publish, bool) {
        publish(0, std::make_unique<Cell>(Usage{1, 0}));
        throw SegcoreError(ErrorCode::DataFormatBroken, "finalization");
    };
    ExpectCacheError(ErrorCode::DataFormatBroken,
                     [&] { d.slot->PinOneCellDirect(nullptr, 0); });
    EXPECT_NE(d.slot->PinOneCellDirect(nullptr, 0)->get_cell_of(0), nullptr);
    EXPECT_EQ(d.loader->loads, 1);
    EXPECT_TRUE(d.slot->ManualEvict(0));
    EXPECT_TRUE(d.CanReserve(6));
}

TEST(CachePrefetchTest, SmallerPublishedCellWakesReservationBeforeTailFails) {
    Domain d;
    d.loader->first_size = 2;
    d.loader->on_load = [&](OpContext*, const Ids&, const auto& publish, bool) {
        // All six units are reserved. Publishing one byte instead of
        // two should admit the queued byte while the tail is pending.
        const Usage one{1, 0};
        auto queued = d.list->ReserveLoadingResourceWithTimeout(one, 3s);
        EXPECT_FALSE(queued.isReady());
        publish(0, std::make_unique<Cell>(one));
        const bool admitted = std::move(queued).get(4s);
        EXPECT_TRUE(admitted);
        if (admitted) {
            EXPECT_FALSE(d.CanReserve(1));
            d.list->ReleaseLoadingResource(one);
        }
        throw SegcoreError(ErrorCode::FileReadFailed, "tail failed");
    };
    ExpectCacheError(ErrorCode::FileReadFailed,
                     [&] { SemiInlineGet(d.slot->PinAllCells(nullptr)); });
    EXPECT_TRUE(d.slot->ManualEvict(0));
    EXPECT_FALSE(d.slot->IsCached(1));
    EXPECT_TRUE(d.CanReserve(6));
}

TEST(CachePrefetchTest,
     PartialPublishConvertsReservationAndSurvivesTailFailure) {
    for (bool fail : {false, true}) {
        Domain d;
        Gate gate;
        d.loader->on_load =
            [&](OpContext*, const Ids&, const auto& publish, bool hint) {
                EXPECT_FALSE(hint);
                publish(0, std::make_unique<Cell>(Usage{1, 0}));
                gate.Pause();
                if (fail) {
                    throw SegcoreError(ErrorCode::DataFormatBroken,
                                       "tail failure");
                }
                publish(1, std::make_unique<Cell>(Usage{1, 0}));
            };
        auto batch = std::async(std::launch::async, [&] {
            return SemiInlineGet(d.slot->PinAllCells(nullptr));
        });
        ASSERT_EQ(gate.entered.get_future().wait_for(3s),
                  std::future_status::ready);
        EXPECT_TRUE(d.slot->IsCached(0));
        // Resident 1 + outstanding 1 + private 2, out of 6.
        EXPECT_TRUE(d.CanReserve(2));
        EXPECT_FALSE(d.CanReserve(3));
        gate.resume.set_value();
        if (fail) {
            EXPECT_THROW(batch.get(), SegcoreError);
        } else {
            EXPECT_NE(batch.get()->get_cell_of(1), nullptr);
        }
        EXPECT_NE(d.slot->PinOneCellDirect(nullptr, 0)->get_cell_of(0),
                  nullptr);
        EXPECT_EQ(d.loader->loads, 1);
        d.slot->ManualEvictAll();
        EXPECT_TRUE(d.CanReserve(6));
    }
}

TEST(CachePrefetchTest, FractionalTransferPreservesGroupAndBothDimensions) {
    cache::EvictionConfig config;
    config.loading_resource_factor = 1.5F;
    const Usage limit{15, 15};
    auto list = std::make_shared<cache::internal::DList>(
        true, limit, limit, limit, config);
    auto group = list->CreateLoadingOverheadGroup(
        cache::LoadingOverheadDimension::kMemory,
        cache::LoadingOverheadPolicy::Executor(1));
    cache::LoadingOverheadConfig binding{
        cache::LoadingOverheadGroupBinding{group, 1}, std::nullopt};
    list->BindLoadingOverheadGroups(binding);
    cache::LoadingResourceUsage usage{{2, 2}, {1, 1}, {4, 1}};
    auto reserved = SemiInlineGet(
        list->ReserveLoadingResourceWithTimeout(usage, &binding, 0ms));
    ASSERT_TRUE(reserved.success);
    EXPECT_EQ(list->PublishLoadedResource(usage, &binding, {1, 1}, {2, 0}),
              (Usage{1, 1}));
    EXPECT_EQ(usage.resident, (Usage{1, 1}));
    EXPECT_EQ(list->PublishLoadedResource(usage, &binding, {1, 1}, {0, 1}),
              (Usage{1, 1}));
    EXPECT_EQ(usage.resident, Usage{});
    EXPECT_EQ(list->ReleaseLoadingResource(usage, &binding), (Usage{2, 2}));
    list->RefundLoadedResource({2, 1});
    list->UnbindLoadingOverheadGroups(binding);
    // Any rounding debt would reject this exact-capacity reservation.
    const Usage full{10, 10};
    ASSERT_TRUE(
        SemiInlineGet(list->ReserveLoadingResourceWithTimeout(full, 0ms)));
    list->ReleaseLoadingResource(full);
}

TEST(CachePrefetchTest, RealErrorWinsOverDeferralInEitherOrder) {
    for (bool all : {false, true}) {
        for (Id deferred : {0, 1}) {
            Domain d;
            Gate gate;
            d.loader->on_load =
                [&](OpContext*, const Ids& ids, const auto&, bool hint) {
                    if (hint) {
                        gate.Pause();
                        throw cache::PrefetchDeferred();
                    }
                    EXPECT_EQ(ids, Ids{1 - deferred});
                    throw SegcoreError(ErrorCode::DataFormatBroken,
                                       "foreground read failure");
                };
            auto hint = std::async(std::launch::async, [&] {
                d.slot->PrefetchCells(nullptr, {deferred});
            });
            ASSERT_EQ(gate.entered.get_future().wait_for(3s),
                      std::future_status::ready);
            folly::ManualExecutor executor;
            auto demand = (all ? d.slot->PinAllCells(nullptr)
                               : d.slot->PinCells(nullptr, {0, 1}))
                              .via(&executor);
            executor.drain();
            EXPECT_FALSE(demand.isReady());
            gate.resume.set_value();
            EXPECT_THROW(hint.get(), cache::PrefetchDeferred);
            executor.waitFor(demand);
            ExpectCacheError(ErrorCode::DataFormatBroken,
                             [&] { std::move(demand).get(); });
            EXPECT_EQ(d.loader->loads, 2);
        }
    }
}

TEST(CachePrefetchTest, ConsumptionClaimsOnlyItsOwnPrefetchedMissOnce) {
    Domain d;
    OpContext parent, other;
    PrefetchColdChunks(*d.slot, &parent, {0, 1});
    EXPECT_EQ(parent.storage_usage.scanned_cold_bytes.load(), 0);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes.load(), 0);
    d.slot->PinOneCellDirect(&other, 0);
    EXPECT_EQ(other.storage_usage.scanned_cold_bytes.load(), 0);
    d.slot->PinCellsDirect(&parent, {0});
    EXPECT_EQ(parent.storage_usage.scanned_cold_bytes.load(), 1);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes.load(), 1);
    SemiInlineGet(d.slot->PinAllCells(&parent));
    EXPECT_EQ(parent.storage_usage.scanned_cold_bytes.load(), 2);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes.load(), 3);
    ASSERT_TRUE(d.slot->ManualEvict(1));
    d.slot->PinOneCellDirect(&parent, 1);
    EXPECT_EQ(parent.storage_usage.scanned_cold_bytes.load(), 3);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes.load(), 4);
}

TEST(CachePrefetchTest, RealErrorWinsOverCancellationWhenDrainingFutures) {
    Domain d;
    Gate gate_a, gate_b;
    folly::CancellationSource cancel_joiner;
    OpContext owner_a, owner_b, joiner(cancel_joiner.getToken());
    d.loader->on_load = [&](OpContext*,
                            const Ids& ids,
                            const auto& publish,
                            bool) {
        if (ids == Ids{0}) {
            gate_a.Pause();
            publish(0, std::make_unique<Cell>(Usage{1, 0}));
            return;
        }
        gate_b.Pause();
        throw SegcoreError(ErrorCode::StorageError, "cell 1 real io error");
    };

    auto load_a = std::async(std::launch::async, [&] {
        return SemiInlineGet(d.slot->PinCells(&owner_a, {0}));
    });
    auto load_b = std::async(std::launch::async, [&] {
        return SemiInlineGet(d.slot->PinCells(&owner_b, {1}));
    });
    ASSERT_EQ(gate_a.entered.get_future().wait_for(3s),
              std::future_status::ready);
    ASSERT_EQ(gate_b.entered.get_future().wait_for(3s),
              std::future_status::ready);

    // Join cell 0 (still in-flight) and cell 1 (about to fail with real error).
    folly::ManualExecutor exec;
    auto joined = d.slot->PinCells(&joiner, {0, 1}).via(&exec);
    exec.drain();
    EXPECT_FALSE(joined.isReady());

    // Fail cell 1 with StorageError first so its future is ready, then cancel
    // joiner so WaitForSharedCell on cell 0 (first in traversal order) throws
    // FollyCancel before the loop reaches cell 1.
    gate_b.resume.set_value();
    ExpectCacheError(ErrorCode::StorageError, [&] { load_b.get(); });
    cancel_joiner.requestCancellation();
    exec.waitFor(joined);
    ExpectCacheError(ErrorCode::StorageError, [&] { std::move(joined).get(); });

    gate_a.resume.set_value();
    EXPECT_NE(load_a.get()->get_cell_of(0), nullptr);
    ASSERT_TRUE(d.slot->ManualEvict(0));
    EXPECT_TRUE(d.CanReserve(6));
}

}  // namespace
}  // namespace milvus
