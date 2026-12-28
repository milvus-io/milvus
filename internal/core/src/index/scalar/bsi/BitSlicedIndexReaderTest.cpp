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

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/lrucache/DList.h"
#include "common/OpContext.h"
#include "common/ValidityView.h"
#include "index/IndexCacheConfig.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/bsi/BitSlicedIndex.h"
#include "index/scalar/bsi/BitSlicedIndexReader.h"

namespace milvus::index::test {
namespace {

// A reader over a slot that does not hold the kernel yet and may evict it:
// creating the reader loads nothing, its first query loads the kernel once
// with the reader's own context, later queries share that pin, and the reader
// keeps the slot alive after the index is gone.
TEST(BitSlicedIndexCacheTest, OperationsSharePinUntilReaderDestruction) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    // The load priority of the context each load ran with.
    std::vector<LoadSchedulingPriority> priorities;
    auto load = [&](OpContext* ctx)
        -> folly::coro::Task<std::unique_ptr<BitSlicedIndex<int64_t>>> {
        priorities.push_back(ctx->runtime_load_priority.value());
        // Rows: 5, NULL, -3.
        const std::vector<int64_t> values{5, 0, -3};
        const bool valid[] = {true, false, true};
        const ScalarBuildBatch<int64_t> batch{
            values, ValidityView::FromExpanded(valid)};
        co_return std::make_unique<BitSlicedIndex<int64_t>>(
            ScalarBuildInput<int64_t>{std::span(&batch, 1)});
    };
    const IndexCacheConfig cache{
        "bsi-reader-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        128};
    using Slot = cachinglayer::CacheSlot<BitSlicedIndex<int64_t>>;
    std::weak_ptr<Slot> slot_lifetime;
    auto make_index = [&] {
        auto slot = std::make_shared<Slot>(
            std::make_unique<
                SingleCellIndexStorageTranslator<BitSlicedIndex<int64_t>>>(
                cache, false, load),
            dlist.get(),
            true,
            true,
            true,
            std::chrono::seconds(5),
            std::chrono::seconds(5));
        slot_lifetime = slot;
        return CreateBitSlicedIndex<int64_t>(std::move(slot), 3);
    };
    OpContext first_ctx;
    first_ctx.runtime_load_priority = LoadSchedulingPriority::High;
    OpContext second_ctx;
    second_ctx.runtime_load_priority = LoadSchedulingPriority::Low;

    auto index = make_index();
    auto first = index->CreateReader(&first_ctx);
    EXPECT_EQ(first->Count(), 3);
    EXPECT_TRUE(priorities.empty());

    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<int64_t>*>(first.get());
    const auto* nulls = dynamic_cast<const INullReader*>(first.get());
    ASSERT_NE(predicate, nullptr);
    ASSERT_NE(nulls, nullptr);
    const int64_t key = 5;
    EXPECT_EQ(predicate->In(1, &key).count(), 1U);
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));
    EXPECT_EQ(predicate->NotIn(1, &key).count(), 1U);
    EXPECT_EQ(predicate->Range(int64_t{0}, CompareOp::LessThan).count(), 1U);
    EXPECT_EQ(nulls->IsNull().count(), 1U);
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));

    // The reader holds the slot, and with it the loaded kernel.
    index.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    EXPECT_EQ(nulls->IsNotNull().count(), 2U);
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));
    first.reset();
    EXPECT_TRUE(slot_lifetime.expired());

    // A new slot loads again: in Prefetch, with the context of its reader.
    index = make_index();
    auto second = index->CreateReader(&second_ctx);
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));
    second->Prefetch();
    EXPECT_EQ(priorities,
              (std::vector<LoadSchedulingPriority>{
                  LoadSchedulingPriority::High, LoadSchedulingPriority::Low}));
    const auto* second_nulls = dynamic_cast<const INullReader*>(second.get());
    ASSERT_NE(second_nulls, nullptr);
    EXPECT_EQ(second_nulls->IsNull().count(), 1U);
    EXPECT_EQ(priorities,
              (std::vector<LoadSchedulingPriority>{
                  LoadSchedulingPriority::High, LoadSchedulingPriority::Low}));
    index.reset();
    second.reset();
    EXPECT_TRUE(slot_lifetime.expired());
}

}  // namespace
}  // namespace milvus::index::test
