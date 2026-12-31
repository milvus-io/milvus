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

#include "common/PrefetchContext.h"

#include <gtest/gtest.h>

#include <future>
#include <memory>
#include <thread>

#include "common/PrometheusClient.h"
#include "index/IndexLoadContext.h"

namespace milvus {
namespace {

struct PrefetchBytes {
    double total = 0;
    double late = 0;
};

PrefetchBytes
ReadPrefetchBytes() {
    PrefetchBytes bytes;
    for (const auto& family :
         monitor::getPrometheusClient().GetRegistry().Collect()) {
        if (family.name == "internal_core_prefetch_cold_bytes_total") {
            bytes.total = family.metric.at(0).counter.value;
        } else if (family.name ==
                   "internal_core_prefetch_late_cold_bytes_total") {
            bytes.late = family.metric.at(0).counter.value;
        }
    }
    return bytes;
}

TEST(PrefetchContext, SpeculativeEvenWithoutParentOrCancellation) {
    ScopedPrefetchOpContext root(nullptr);
    ASSERT_NE(root.get(), nullptr);
    EXPECT_TRUE(root.get()->speculative);
    EXPECT_FALSE(root.get()->retain_prefetch_pin);
    EXPECT_FALSE(root.get()->cancellation_token.canBeCancelled());

    for (bool cancel_parent : {false, true}) {
        folly::CancellationSource request;
        folly::CancellationSource hint;
        OpContext parent(request.getToken());
        ScopedPrefetchOpContext child(&parent, hint.getToken());
        EXPECT_EQ(child.get()->sequence_id, parent.sequence_id);
        EXPECT_TRUE(child.get()->speculative);
        EXPECT_FALSE(parent.speculative);
        (cancel_parent ? request : hint).requestCancellation();
        EXPECT_TRUE(child.get()->cancellation_token.isCancellationRequested());
        EXPECT_EQ(parent.cancellation_token.isCancellationRequested(),
                  cancel_parent);
    }
}

TEST(PrefetchContext, NestedAndPartialLoadsOnlyPublishPhysicalBytes) {
    const auto before = ReadPrefetchBytes();
    OpContext request;
    {
        ScopedPrefetchOpContext outer(&request);
        {
            ScopedPrefetchOpContext nested(outer.get());
            EXPECT_EQ(nested.get()->sequence_id, request.sequence_id);
            nested.get()->storage_usage.scanned_cold_bytes = 17;
            nested.get()->storage_usage.scanned_total_bytes = 31;
        }
        EXPECT_EQ(ReadPrefetchBytes().total, before.total);
        // A failed tail leaves physical bytes and no retained accessor.
        auto* retained = outer.BeginRetainedPin();
        EXPECT_EQ(retained->storage_usage.scanned_cold_bytes.load(), 17);
        retained->storage_usage.scanned_cold_bytes += 5;
    }
    EXPECT_EQ(request.storage_usage.scanned_cold_bytes.load(), 0);
    EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 0);
    const auto after = ReadPrefetchBytes();
    EXPECT_EQ(after.total, before.total + 22);
    EXPECT_EQ(after.late, before.late);
}

TEST(PrefetchContext, RetainedPinExcludesProbeAndNestedReads) {
    const auto before = ReadPrefetchBytes();
    OpContext request;
    {
        ScopedPrefetchOpContext hint(&request);
        hint.get()->storage_usage.scanned_cold_bytes = 7;
        hint.get()->storage_usage.scanned_total_bytes = 11;
        auto* retained = hint.BeginRetainedPin();
        EXPECT_TRUE(retained->retain_prefetch_pin);
        EXPECT_EQ(retained->storage_usage.scanned_cold_bytes.load(), 7);
        EXPECT_EQ(retained->storage_usage.scanned_total_bytes.load(), 0);
        {
            index::IndexLoadContext load(retained, 0);
            EXPECT_TRUE(load.ctx.speculative);
            EXPECT_FALSE(load.ctx.retain_prefetch_pin);
            load.ctx.storage_usage.scanned_cold_bytes = 43;
            load.ctx.storage_usage.scanned_total_bytes = 53;
            ScopedPrefetchOpContext nested(retained);
            nested.get()->storage_usage.scanned_cold_bytes = 13;
        }
        retained->storage_usage.scanned_cold_bytes += 17;
        retained->retained_cold_bytes = 17;
        retained->storage_usage.scanned_total_bytes += 19;
        hint.AccountRetainedPin();
        hint.AccountRetainedPin();
    }
    EXPECT_EQ(request.storage_usage.scanned_cold_bytes.load(), 17);
    EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 19);
    EXPECT_EQ(ReadPrefetchBytes().total, before.total + 7 + 43 + 13 + 17);
}

TEST(PrefetchContext, RetainedPinAccountsOnlyTheMissClaimedByThisReader) {
    const auto before = ReadPrefetchBytes();
    OpContext request;
    {
        ScopedPrefetchOpContext hint(&request);
        // A previous hint published the cell. Retaining it does no new I/O.
        auto* first = hint.BeginRetainedPin();
        first->retained_cold_bytes = 31;
        first->storage_usage.scanned_total_bytes = 31;
        hint.AccountRetainedPin();
        EXPECT_EQ(request.storage_usage.scanned_cold_bytes.load(), 31);
        EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 31);

        // Another pin won the claim on this load before the reader finished.
        auto* second = hint.BeginRetainedPin();
        EXPECT_EQ(second->retained_cold_bytes.load(), 0);
        EXPECT_EQ(second->storage_usage.scanned_total_bytes.load(), 0);
        second->storage_usage.scanned_cold_bytes = 13;
        second->storage_usage.scanned_total_bytes = 13;
        hint.AccountRetainedPin();
        hint.AccountRetainedPin();
    }
    EXPECT_EQ(request.storage_usage.scanned_cold_bytes.load(), 31);
    EXPECT_EQ(request.storage_usage.scanned_total_bytes.load(), 44);
    EXPECT_EQ(ReadPrefetchBytes().total, before.total + 13);
}

TEST(PrefetchContext, DetachedVectorPublishesLateSubsetAfterRequestExit) {
    const auto before = ReadPrefetchBytes();
    auto metrics = std::make_shared<monitor::VectorPrefetchMetrics>();
    metrics->Publish(11);
    std::promise<void> release;
    std::thread worker([metrics, gate = release.get_future()] {
        gate.wait();
        metrics->Publish(23);
    });
    metrics->MarkResultSampled();
    metrics.reset();
    release.set_value();
    worker.join();
    const auto after = ReadPrefetchBytes();
    EXPECT_EQ(after.total, before.total + 34);
    EXPECT_EQ(after.late, before.late + 23);
}

TEST(PrefetchContext, DetachedContextPublishesWithoutReferencingSource) {
    const auto before = ReadPrefetchBytes();
    folly::CancellationSource stop;
    auto source = std::make_unique<OpContext>(stop.getToken());
    source->speculative = true;
    source->build_id = 99;
    source->runtime_load_priority = milvus::LoadSchedulingPriority::Urgent;
    source->coload_fields = {7, 8};
    auto pinned = std::make_shared<int>(3);
    source->pinned_segment_state = pinned;
    source->pinned_state_owner = pinned.get();
    const auto expected_seq = source->sequence_id;

    auto detached = ScopedPrefetchOpContext::MakeDetached(source.get());
    stop.requestCancellation();
    source.reset();

    ASSERT_NE(detached, nullptr);
    EXPECT_EQ(detached->get()->sequence_id, expected_seq);
    EXPECT_EQ(detached->get()->build_id, 99);
    EXPECT_EQ(detached->get()->runtime_load_priority,
              std::optional<milvus::LoadSchedulingPriority>{
                  milvus::LoadSchedulingPriority::Urgent});
    EXPECT_EQ(detached->get()->coload_fields, (std::vector<int64_t>{7, 8}));
    EXPECT_EQ(detached->get()->pinned_segment_state, pinned);
    EXPECT_EQ(detached->get()->pinned_state_owner, pinned.get());
    EXPECT_TRUE(detached->get()->speculative);
    EXPECT_FALSE(detached->get()->cancellation_token.canBeCancelled());

    detached->get()->storage_usage.scanned_cold_bytes.store(
        512, std::memory_order_relaxed);
    detached.reset();

    EXPECT_EQ(ReadPrefetchBytes().total, before.total + 512);
}

}  // namespace
}  // namespace milvus
