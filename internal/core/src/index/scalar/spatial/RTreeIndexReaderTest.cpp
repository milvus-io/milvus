// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License
// at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include "index/scalar/spatial/RTreeIndexLoader.h"
#include "index/test_utils/StorageTestUtils.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/Geometry.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ISpatialReader.h"
#include "index/growing/RTreeGrowingSpatialIndex.h"
#include "index/scalar/spatial/RTreeIndexReader.h"
#include "index/test_utils/AssertHelpers.h"
#include "index/test_utils/CaseTestDriver.h"

namespace milvus::index::test {

namespace {

TEST(RTreeIndexCacheTest,
     ValidityViewRetainsPinAndFreshSlotUsesReadersContext) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    std::vector<LoadSchedulingPriority> priorities;
    auto load = [&](OpContext* ctx)
        -> folly::coro::Task<std::unique_ptr<RTreeIndexState>> {
        priorities.push_back(ctx->runtime_load_priority.value());
        co_return RTreeIndexState::Create(
            RTreeQueryEngine::Create({}),
            std::make_shared<const std::vector<size_t>>(
                std::initializer_list<size_t>{0, 1}),
            2);
    };
    IndexCacheConfig cache{
        "rtree-storage-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        4096};
    std::weak_ptr<cachinglayer::CacheSlot<RTreeIndexState>> slot_lifetime;
    auto make_index = [&] {
        auto slot = std::make_shared<cachinglayer::CacheSlot<RTreeIndexState>>(
            std::make_unique<SingleCellIndexStorageTranslator<RTreeIndexState>>(
                cache, false, load),
            dlist.get(),
            true,
            true,
            true,
            std::chrono::seconds(5),
            std::chrono::seconds(5));
        slot_lifetime = slot;
        return std::make_shared<RTreeIndex>(slot, 2);
    };
    auto index = make_index();
    OpContext first_ctx;
    first_ctx.runtime_load_priority = LoadSchedulingPriority::High;
    OpContext second_ctx;
    second_ctx.runtime_load_priority = LoadSchedulingPriority::Low;
    auto first = index->CreateReader(&first_ctx);
    EXPECT_EQ(first->Count(), 2);
    EXPECT_TRUE(priorities.empty());
    const auto* spatial = dynamic_cast<const RTreeIndexReader*>(first.get());
    ASSERT_NE(spatial, nullptr);
    EXPECT_EQ(spatial->Candidates(SpatialOp::Intersects, Geometry{}).count(),
              0);
    const auto scanned = first_ctx.storage_usage.scanned_total_bytes.load();
    ASSERT_GT(scanned, 0);
    EXPECT_EQ(spatial->IsNull().count(), 2);
    auto validity = spatial->Validity();
    EXPECT_EQ(validity->Count(), 2);
    EXPECT_EQ(first_ctx.storage_usage.scanned_total_bytes.load(), scanned);
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));
    index.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    first.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    EXPECT_EQ(validity->Count(), 2);
    validity.reset();
    EXPECT_TRUE(slot_lifetime.expired());
    index = make_index();
    auto second = index->CreateReader(&second_ctx);
    EXPECT_EQ(
        priorities,
        (std::vector<LoadSchedulingPriority>{LoadSchedulingPriority::High}));
    const auto* nulls = dynamic_cast<const INullReader*>(second.get());
    ASSERT_NE(nulls, nullptr);
    EXPECT_EQ(nulls->IsNull().count(), 2);
    EXPECT_EQ(priorities,
              (std::vector<LoadSchedulingPriority>{
                  LoadSchedulingPriority::High, LoadSchedulingPriority::Low}));
    EXPECT_GT(second_ctx.storage_usage.scanned_total_bytes.load(), 0);
    index.reset();
    second.reset();
    EXPECT_TRUE(slot_lifetime.expired());
}

TEST(RTreeIndexOwnershipTest, RetainsAuthoritativeCountForAllNullRows) {
    auto engine = RTreeQueryEngine::Create({});
    auto nulls = std::make_shared<const std::vector<size_t>>(
        std::initializer_list<size_t>{0, 1});
    std::shared_ptr<const RTreeIndexState> state =
        RTreeIndexState::Create(std::move(engine), std::move(nulls), 2);
    std::weak_ptr<const RTreeIndexState> lifetime = state;
    auto index = std::make_shared<RTreeIndex>(std::move(state));
    auto first = index->CreateReader(nullptr);
    auto second = index->CreateReader(nullptr);
    EXPECT_NE(first.get(), second.get());
    EXPECT_EQ(index->Metadata().count, 2);
    index.reset();
    first.reset();
    EXPECT_FALSE(lifetime.expired());
    EXPECT_EQ(second->Count(), 2);
    const auto* validity = dynamic_cast<const INullReader*>(second.get());
    ASSERT_NE(validity, nullptr);
    EXPECT_EQ(validity->IsNull().count(), 2);
    EXPECT_EQ(validity->IsNotNull().count(), 0);
    second.reset();
    EXPECT_TRUE(lifetime.expired());
}

TEST(SharedValidityBitmapTest, FirstNullUses16KiBDefaultCapacity) {
    SharedValidityBitmap writer;
    writer.PrepareAppend(18, true);
    EXPECT_EQ(writer.Freeze().Count(), 0);
    EXPECT_EQ(writer.Freeze().BufferBytes(), 16 * 1024);
    writer.AppendNull(17);
    writer.FinishAppend(18);
    EXPECT_EQ(writer.Freeze().ToBitmap().count(), 17);
}

TEST(SharedValidityBitmapTest, FrozenTailSurvivesAppendAndGrowth) {
    SharedValidityBitmap writer(128);
    writer.PrepareAppend(65, true);
    writer.AppendNull(64);
    writer.FinishAppend(65);
    const auto first = writer.Freeze();
    writer.PrepareAppend(128, true);
    writer.AppendNull(65);
    writer.FinishAppend(128);
    const auto second = writer.Freeze();
    EXPECT_EQ(first.FullWords().data(), second.FullWords().data());
    writer.PrepareAppend(129, true);
    writer.AppendNull(128);
    writer.FinishAppend(129);
    const auto grown = writer.Freeze();
    EXPECT_NE(second.FullWords().data(), grown.FullWords().data());
    EXPECT_EQ(grown.BufferBytes(), 2 * second.BufferBytes());
    const auto frozen = first.ToBitmap();
    EXPECT_EQ(frozen.size(), 65);
    EXPECT_EQ(frozen.count(), 64);
    EXPECT_FALSE(frozen[64]);
    EXPECT_EQ(frozen.data()[1], ~uint64_t{1});
    const auto latest = grown.ToBitmap();
    EXPECT_EQ(latest.count(), 126);
    EXPECT_FALSE(latest[64]);
    EXPECT_FALSE(latest[65]);
    EXPECT_FALSE(latest[128]);
}

TEST(SharedValidityBitmapTest, AddsTheValidRowsOfARange) {
    constexpr size_t kRows = 200;
    SharedValidityBitmap all_valid;
    all_valid.FinishAppend(kRows);
    SharedValidityBitmap with_nulls(kRows);
    with_nulls.PrepareAppend(kRows, true);
    for (const size_t row : {0, 63, 64, 130, 199}) {
        with_nulls.AppendNull(row);
    }
    with_nulls.FinishAppend(kRows);
    for (const auto& rows : {all_valid.Freeze(), with_nulls.Freeze()}) {
        for (size_t start = 0; start <= kRows; ++start) {
            for (size_t size = 0; start + size <= kRows; ++size) {
                // The bits next to the range must not change.
                TargetBitmap out(size + 2);
                rows.AddTo(out.view(1, size), start);
                ASSERT_FALSE(out[0] || out[size + 1]);
                for (size_t i = 0; i < size; ++i) {
                    ASSERT_EQ(bool(out[i + 1]), rows.IsValid(start + i))
                        << "start " << start << " size " << size << " row "
                        << i;
                }
            }
        }
    }
}

TEST(RTreeGrowingSpatialIndexTest, PublicationsShareValidityAndFreezeTail) {
    RTreeGrowingSpatialIndex owner(65);
    const std::vector<std::string_view> values(65);
    const auto valid = std::make_unique<bool[]>(65);
    std::fill_n(valid.get(), 65, true);
    valid[64] = false;
    owner.Append(0, {values.size(), values.data(), valid.get()});
    const auto first = owner.PinSnapshot();
    const std::string_view empty;
    const bool null = false;
    owner.Append(65, {1, &empty, &null});
    owner.Flush();
    const auto second = owner.PinSnapshot();
    const auto& before = dynamic_cast<const RTreeIndexReader&>(first.Reader());
    const auto& after = dynamic_cast<const RTreeIndexReader&>(second.Reader());
    ASSERT_NE(before.Validity()->FullWords().data(), nullptr);
    EXPECT_EQ(before.Validity()->FullWords().data(),
              after.Validity()->FullWords().data());
    const auto old_nulls = before.IsNull();
    const auto new_nulls = after.IsNull();
    ASSERT_EQ(old_nulls.size(), 65);
    ASSERT_EQ(new_nulls.size(), 66);
    EXPECT_EQ(old_nulls.count(), 1);
    EXPECT_TRUE(old_nulls[64]);
    EXPECT_EQ(new_nulls.count(), 2);
    EXPECT_TRUE(new_nulls[64]);
    EXPECT_TRUE(new_nulls[65]);
}

constexpr auto kBackend = "SpatialRTreeHeap";
constexpr auto kDataset = "SpatialWkbNullable";
constexpr std::array<std::string_view, 4> kAllBackends = {
    "SpatialRTreeHeap",
    "SpatialRTreeHeapNonNull",
    "SpatialRTreeMmapRequested",
    "SpatialRTreeMmapRequestedNonNull",
};

struct ConcreteSpatialCase {
    std::string name;
    SpatialOp op;
    std::optional<std::string> query_wkt;
    std::vector<size_t> expected_offsets;
};

const IndexTestCases&
ConcreteRTreeCases() {
    static const auto cases = [] {
        IndexTestCases cases;
        const std::vector<ConcreteSpatialCase> table = {
            // Offsets 8 (GEOMETRYCOLLECTION EMPTY) and 9 (corrupt WKB) are
            // non-null rows with no computable envelope, so they carry the
            // deterministic placeholder MBR at the origin and this
            // origin-covering query pulls them into the candidate set. Exact
            // refinement discards them; dropping them from the index instead
            // would desynchronize the index row count from the segment row
            // count. Regression guard for the placeholder contract (#50951).
            {.name = "PointMbrIntersection",
             .op = SpatialOp::Equals,
             .query_wkt = "POINT(0 0)",
             .expected_offsets = {0, 2, 3, 6, 8, 9}},
            // The same two rows stay out of every candidate set whose box does
            // not cover the origin, which is what keeps the placeholder cheap.
            {.name = "PlaceholderRowsStayOutOfDistantMbr",
             .op = SpatialOp::Intersects,
             .query_wkt = "POLYGON((4 4,4 6,6 6,6 4,4 4))",
             .expected_offsets = {5, 7}},
            {.name = "OperatorIndependentMbrIntersection",
             .op = SpatialOp::Contains,
             .query_wkt = "POINT(1 1)",
             .expected_offsets = {2, 3, 4, 11}},
            {.name = "CallerExpandedDWithinMbr",
             .op = SpatialOp::DWithin,
             .query_wkt = "POLYGON((1.5 1.5,1.5 2.5,2.5 2.5,2.5 1.5,1.5 1.5))",
             .expected_offsets = {1, 2, 3, 4}},
            {.name = "InvalidQueryFallsBackToEveryNonNullRow",
             .op = SpatialOp::Intersects,
             .query_wkt = std::nullopt,
             .expected_offsets = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11}},
        };
        for (const auto& test_case : table) {
            cases.Add(IndexTestCase<std::string_view>{
                .name = test_case.name,
                .dataset = kDataset,
                .input_shape = BackendInputShape::SpatialWkb,
                .domain = Domain::Row,
                .logical_value_type = DataType::GEOMETRY,
                .input_lifetime = InputLifetime::ReleaseBeforeBody,
                .backends = {kBackend},
                .body =
                    Observe<std::string_view>{
                        .capability = &ReaderCaps::spatial,
                        .run =
                            [test_case](
                                const ReaderBackend&,
                                const ScalarTestData<std::string_view>& data,
                                IIndexReaderBasePtr& reader) {
                                const auto* spatial =
                                    dynamic_cast<const ISpatialReader*>(
                                        reader.get());
                                ASSERT_NE(spatial, nullptr);
                                auto actual = [&] {
                                    if (test_case.query_wkt.has_value()) {
                                        const Geometry query(
                                            GetThreadLocalGEOSContext(),
                                            test_case.query_wkt->c_str());
                                        return spatial->Candidates(test_case.op,
                                                                   query);
                                    }
                                    const Geometry query;
                                    return spatial->Candidates(test_case.op,
                                                               query);
                                }();
                                const auto expected =
                                    Hits(data.values.size(),
                                         test_case.expected_offsets);
                                ExpectBitmap(actual, expected);
                            },
                    },
            });
        }
        cases.Add(IndexTestCase<std::string_view>{
            .name = "UsesHeapResourceAccounting",
            .dataset = "SpatialWkbAllValid",
            .input_shape = BackendInputShape::SpatialWkb,
            .domain = Domain::Row,
            .logical_value_type = DataType::GEOMETRY,
            .input_lifetime = InputLifetime::ReleaseBeforeBody,
            .backends = std::vector<std::string>(kAllBackends.begin(),
                                                 kAllBackends.end()),
            .body =
                Observe<std::string_view>{
                    .capability = &ReaderCaps::spatial,
                    .run =
                        [](const ReaderBackend& backend,
                           const ScalarTestData<std::string_view>& data,
                           IIndexReaderBasePtr&) {
                            const ScalarTestInput<std::string_view> input(data);
                            auto artifact = backend.Build(
                                input.View(),
                                {.row_count = data.values.size()});
                            auto storage = OpenV3Storage<RTreeIndexLoader>(
                                backend,
                                SerializeV3(*artifact),
                                {.row_count = data.values.size()});
                            EXPECT_EQ(storage->CellByteSize().file_bytes, 0);
                        },
                },
        });
        return cases;
    }();
    return cases;
}

std::vector<FilterParam>
RTreeEmptyBuildCases() {
    const auto* dataset =
        &ScalarDataSets().Get<std::string_view>("SpatialEmpty");
    std::vector<FilterParam> cases;
    cases.reserve(kAllBackends.size());
    for (const auto name : kAllBackends) {
        const auto backend =
            ScalarReaderBackends().Get<std::string_view>(std::string(name));
        cases.push_back({
            .name = backend.Name() + "_SpatialEmpty_BuildRejectsEmptyInput",
            .run =
                [backend, dataset] {
                    auto data = dataset->make_data();
                    const ScalarTestInput<std::string_view> input(data);
                    try {
                        static_cast<void>(backend.Build(
                            input.View(),
                            {.row_count = 0, .values = data.metadata}));
                        ADD_FAILURE()
                            << "R-Tree empty build unexpectedly succeeded";
                    } catch (const SegcoreError& error) {
                        EXPECT_EQ(error.get_error_code(),
                                  ErrorCode::DataIsEmpty);
                    } catch (const std::exception& error) {
                        ADD_FAILURE()
                            << "R-Tree empty build threw a non-SegcoreError: "
                            << error.what();
                    } catch (...) {
                        ADD_FAILURE()
                            << "R-Tree empty build threw a non-SegcoreError";
                    }
                },
        });
    }
    return cases;
}

class RTreeIndexReaderTest : public ::testing::TestWithParam<FilterParam> {};

TEST_P(RTreeIndexReaderTest, ReturnsCurrentMbrCandidates) {
    GetParam().run();
}

INSTANTIATE_TEST_SUITE_P(RTreeHeap,
                         RTreeIndexReaderTest,
                         ::testing::ValuesIn(ConcreteRTreeCases().All()),
                         FilterParamName);

class RTreeIndexBuildTest : public ::testing::TestWithParam<FilterParam> {};

TEST_P(RTreeIndexBuildTest, RejectsEmptyInput) {
    GetParam().run();
}

INSTANTIATE_TEST_SUITE_P(RTreeProfiles,
                         RTreeIndexBuildTest,
                         ::testing::ValuesIn(RTreeEmptyBuildCases()),
                         FilterParamName);

}  // namespace
}  // namespace milvus::index::test
