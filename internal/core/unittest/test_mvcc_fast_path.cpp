// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "common/Schema.h"
#include "exec/QueryContext.h"
#include "exec/Task.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "expr/ITypeExpr.h"
#include "mmap/VirtualPKChunkedColumn.h"
#include "pb/plan.pb.h"
#include "plan/PlanNode.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentSealed.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/TimestampData.h"
#include "segcore/TimestampIndex.h"
#include "segcore/Types.h"
#include "test_utils/DataGen.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::exec;
using namespace milvus::segcore;

class MvccFastPathTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        vec_fid_ = schema_->AddDebugField(
            "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        int64_fid_ = schema_->AddDebugField("counter", DataType::INT64);
        schema_->set_primary_field_id(int64_fid_);
    }

    // Helper: create sealed segment with no deletes
    SegmentSealedSPtr
    CreateSealedSegment() {
        auto raw_data = DataGen(schema_, N_);
        auto segment = CreateSealedWithFieldDataLoaded(schema_, raw_data);
        return SegmentSealedSPtr(segment.release());
    }

    // Helper: create sealed segment with some rows deleted
    SegmentSealedSPtr
    CreateSealedSegmentWithDeletes(int64_t num_deletes) {
        auto raw_data = DataGen(schema_, N_);
        auto segment = CreateSealedWithFieldDataLoaded(schema_, raw_data);

        std::vector<idx_t> pks;
        for (int64_t i = 0; i < num_deletes; i++) {
            pks.push_back(i);
        }
        auto ids = std::make_unique<IdArray>();
        ids->mutable_int_id()->mutable_data()->Add(pks.begin(), pks.end());
        std::vector<Timestamp> timestamps(num_deletes, 10);

        LoadDeletedRecordInfo info = {
            timestamps.data(), ids.get(), num_deletes};
        segment->LoadDeletedRecord(info);

        return SegmentSealedSPtr(segment.release());
    }

    struct MvccResult {
        int64_t num_rows;
        bool all_rows_visible;
        RowVectorPtr output;
    };

    MvccResult
    RunMvccPlan(const SegmentInternalInterface* segment,
                Timestamp collection_ttl = 0,
                Timestamp query_timestamp = MAX_TIMESTAMP,
                const SegmentReadSnapshotPtr& snapshot = nullptr,
                const expr::TypedExprPtr& filter = nullptr) {
        std::vector<plan::PlanNodePtr> sources;
        if (filter) {
            sources.push_back(
                std::make_shared<plan::FilterBitsNode>("filter", filter));
        }
        auto mvcc_node =
            std::make_shared<plan::MvccNode>("mvcc_1", std::move(sources));
        auto plan = plan::PlanFragment(mvcc_node);

        auto query_context = std::make_shared<QueryContext>(
            "test_mvcc",
            segment,
            N_,
            query_timestamp,
            collection_ttl,
            0,
            query::PlanOptions{false},
            std::make_shared<QueryConfig>(
                std::unordered_map<std::string, std::string>{}));

        query_context->set_read_snapshot(snapshot);
        auto task = Task::Create("task_mvcc", plan, 0, query_context);
        MvccResult result{0, false, nullptr};
        for (;;) {
            auto output = task->Next();
            if (!output) {
                break;
            }
            result.num_rows += output->size();
            result.output = output;
        }
        result.all_rows_visible = query_context->get_all_rows_visible();
        return result;
    }

    SchemaPtr schema_;
    FieldId vec_fid_;
    FieldId int64_fid_;
    int64_t N_ = 1000;
};

TEST_F(MvccFastPathTest, PinnedTimestampsSurviveRuntimeReplacement) {
    auto segment = CreateSealedSegment();
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto original = sealed->CaptureReadSnapshot();
    ASSERT_NE(original, nullptr);

    // DataGen inserts row i at timestamp i. Publish distinguishable test
    // timestamps without a read lease, keeping the same rows and PKs.
    constexpr Timestamp replacement_ts = 2000;
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->timestamps = std::make_shared<TimestampData>();
    runtime->timestamps->InitConstant(N_, replacement_ts);
    std::vector<Timestamp> values(N_, replacement_ts);
    runtime->timestamp_index = std::make_shared<const TimestampIndex>(
        BuildTimestampIndex(values.data(), values.size()));
    sealed->TestPublishRuntimeResourceState(std::move(runtime));
    auto latest = sealed->CaptureReadSnapshot();
    ASSERT_NE(latest, nullptr);

    auto check = [&](const SegmentReadSnapshotPtr& snapshot,
                     Timestamp ttl,
                     Timestamp query,
                     bool all_visible,
                     auto masked,
                     const expr::TypedExprPtr& filter = nullptr) {
        auto result = RunMvccPlan(segment.get(), ttl, query, snapshot, filter);
        ASSERT_EQ(result.num_rows, N_);
        EXPECT_EQ(result.all_rows_visible, all_visible);
        auto column =
            std::static_pointer_cast<ColumnVector>(result.output->child(0));
        TargetBitmapView view(column->GetRawData(), column->size());
        for (int64_t i = 0; i < N_; ++i) {
            ASSERT_EQ(bool(view[i]), masked(i)) << "row " << i;
        }
    };
    const auto none = [](int64_t) { return false; };
    const auto all = [](int64_t) { return true; };
    // Only the original maximum allows the fast path at this query time.
    check(original, 0, N_, true, none);
    check(latest, 0, N_, false, all);
    check(nullptr, 0, N_, false, all);

    // Force a partial timestamp scan and verify both inclusive boundaries.
    check(original, 100, 500, false, [](int64_t i) {
        return i <= 100 || i > 500;
    });
    check(latest, 100, 500, false, all);

    // The scalar filter excludes rows below 400. On the original snapshot
    // MVCC also excludes rows after 500, leaving exactly 101 rows.
    proto::plan::GenericValue lower;
    lower.set_int64_val(400);
    auto filter = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int64_fid_, DataType::INT64),
        proto::plan::OpType::GreaterEqual,
        lower);
    const auto outside_range = [](int64_t i) { return i < 400 || i > 500; };
    check(original, 0, 500, false, outside_range, filter);
    check(latest, 0, 500, false, all, filter);

    // Isolate the commit override from the loaded timestamp column.
    sealed->SetCommitTimestamp(3000);
    check(latest, 100, 2500, false, none);
    check(sealed->CaptureReadSnapshot(), 100, 2500, false, all);
}

TEST_F(MvccFastPathTest, PinnedCommitTimestampGuardsFastPath) {
    constexpr Timestamp last_insert_ts = 2000;
    constexpr Timestamp commit_ts = 3000;
    auto segment = milvus::segcore::CreateSealedSegment(schema_);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);

    // Imports set the commit timestamp before loading the timestamp index.
    sealed->SetCommitTimestamp(commit_ts);
    auto data = DataGen(schema_, N_, /*seed=*/42, last_insert_ts - N_ + 1);
    LoadGeneratedDataIntoSegment(data, sealed);
    auto snapshot = sealed->CaptureReadSnapshot();
    ASSERT_NE(snapshot, nullptr);

    // Rebuild only the current index from the original insert timestamps.
    // Its lower maximum would skip the pinned query's mask before commit.
    auto runtime = sealed->TestCloneMutableRuntimeResourceState();
    runtime->timestamp_index = std::make_shared<const TimestampIndex>(
        BuildTimestampIndex(data.timestamps_.data(), data.timestamps_.size()));
    sealed->TestPublishRuntimeResourceState(std::move(runtime));
    ASSERT_EQ(sealed->get_max_timestamp(), last_insert_ts);
    ASSERT_EQ(sealed->get_max_timestamp(snapshot.get()), commit_ts);

    for (Timestamp query : {Timestamp{2500}, commit_ts}) {
        auto result = RunMvccPlan(sealed, 0, query, snapshot);
        ASSERT_EQ(result.num_rows, N_);
        EXPECT_EQ(result.all_rows_visible, query == commit_ts);
        auto column =
            std::static_pointer_cast<ColumnVector>(result.output->child(0));
        TargetBitmapView view(column->GetRawData(), column->size());
        EXPECT_EQ(view.count(), query == commit_ts ? 0 : N_);
    }
}

TEST_F(MvccFastPathTest, AsyncPrefetchUsesPinnedTimestampColumn) {
    // Only the prefetch call matters here. The mask reads TimestampData.
    class ProbeColumn : public VirtualPKChunkedColumn {
     public:
        using VirtualPKChunkedColumn::VirtualPKChunkedColumn;
        void
        PrefetchChunks(OpContext*, const std::vector<int64_t>&) const override {
            ++calls;
        }
        mutable int calls = 0;
    };

    milvus::test::DriverPrefetchGuard prefetch(true);
    auto segment = CreateSealedSegment();
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    auto publish = [&](const std::shared_ptr<ProbeColumn>& column) {
        auto runtime = sealed->TestCloneMutableRuntimeResourceState();
        runtime->fields[TimestampFieldID] = column;
        sealed->TestPublishRuntimeResourceState(std::move(runtime));
        return sealed->CaptureReadSnapshot();
    };
    auto first = std::make_shared<ProbeColumn>(1, N_);
    auto second = std::make_shared<ProbeColumn>(1, N_);
    auto original = publish(first);
    auto latest = publish(second);
    // GetOutput waits for prefetch completion before returning.
    RunMvccPlan(segment.get(), 0, MAX_TIMESTAMP, original);
    EXPECT_EQ(first->calls, 1);
    EXPECT_EQ(second->calls, 0);
    RunMvccPlan(segment.get(), 0, MAX_TIMESTAMP, latest);
    EXPECT_EQ(first->calls, 1);
    EXPECT_EQ(second->calls, 1);
}

TEST_F(MvccFastPathTest, PinnedInsertsStillObserveLiveDeletes) {
    auto segment = CreateSealedSegment();
    auto snapshot = segment->CaptureReadSnapshot();
    ASSERT_NE(snapshot, nullptr);
    IdArray ids;
    ids.mutable_int_id()->add_data(7);
    Timestamp delete_ts = 2000;
    segment->Delete(1, &ids, &delete_ts);

    auto before = RunMvccPlan(segment.get(), 0, delete_ts - 1, snapshot);
    EXPECT_TRUE(before.all_rows_visible);
    // With TTL enabled, the mask must include expired rows as well as PK 7.
    for (Timestamp ttl : {0, 1}) {
        auto after = RunMvccPlan(segment.get(), ttl, delete_ts, snapshot);
        EXPECT_FALSE(after.all_rows_visible);
        ASSERT_NE(after.output, nullptr);
        auto column =
            std::static_pointer_cast<ColumnVector>(after.output->child(0));
        TargetBitmapView view(column->GetRawData(), column->size());
        EXPECT_EQ(view.count(), ttl == 0 ? 1 : 3);
        EXPECT_TRUE(view[7]);
    }
}

// ---------------------------------------------------------------------------
// Level 1: Sealed + no deletes + no TTL + source node
// Expected: all_rows_visible = true, output is all-zero bitmap
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, Level1_SealedNoDeletes_SkipFilter) {
    auto segment = CreateSealedSegment();
    auto result = RunMvccPlan(segment.get());

    EXPECT_EQ(result.num_rows, N_);
    EXPECT_TRUE(result.all_rows_visible)
        << "Level 1: sealed + no deletes should set all_rows_visible=true";

    // Verify output bitmap is all zeros (no rows filtered out)
    ASSERT_NE(result.output, nullptr);
    auto col = std::static_pointer_cast<ColumnVector>(result.output->child(0));
    ASSERT_NE(col, nullptr);
    TargetBitmapView view(col->GetRawData(), col->size());
    EXPECT_EQ(view.count(), 0)
        << "Level 1: bitmap should be all zeros (no filtering)";
}

// ---------------------------------------------------------------------------
// Level 2: Sealed + has deletes + no TTL + source node
// Expected: all_rows_visible = false, output has delete mask applied
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, Level2_SealedWithDeletes_DeleteMaskOnly) {
    int64_t num_deletes = 5;
    auto segment = CreateSealedSegmentWithDeletes(num_deletes);
    auto result = RunMvccPlan(segment.get());

    EXPECT_EQ(result.num_rows, N_);
    EXPECT_FALSE(result.all_rows_visible)
        << "Level 2: sealed + has deletes should NOT set all_rows_visible";

    // Verify output bitmap has some bits set (deleted rows marked)
    ASSERT_NE(result.output, nullptr);
    auto col = std::static_pointer_cast<ColumnVector>(result.output->child(0));
    ASSERT_NE(col, nullptr);
    TargetBitmapView view(col->GetRawData(), col->size());
    EXPECT_GT(view.count(), 0)
        << "Level 2: bitmap should have deleted rows marked";
}

// ---------------------------------------------------------------------------
// Level 3: Sealed + TTL set -> falls through to default path
// Expected: all_rows_visible = false
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, Level3_SealedWithTTL_DefaultPath) {
    auto segment = CreateSealedSegment();
    // Pass non-zero collection_ttl to force Level 3
    auto result = RunMvccPlan(segment.get(), /*collection_ttl=*/100);

    EXPECT_EQ(result.num_rows, N_);
    EXPECT_FALSE(result.all_rows_visible)
        << "Level 3: TTL set should NOT trigger fast path";
}

// ---------------------------------------------------------------------------
// Level 3: Growing segment -> falls through to default path
// Expected: all_rows_visible = false
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, Level3_GrowingSegment_DefaultPath) {
    auto raw_data = DataGen(schema_, N_);
    auto segment = CreateGrowingSegment(schema_, empty_index_meta);
    segment->PreInsert(N_);
    segment->Insert(0,
                    N_,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    raw_data.raw_);

    // Build plan manually for growing segment
    auto mvcc_node = std::make_shared<plan::MvccNode>("mvcc_1");
    auto plan = plan::PlanFragment(mvcc_node);

    auto query_context = std::make_shared<QueryContext>(
        "test_mvcc_growing",
        segment.get(),
        N_,
        MAX_TIMESTAMP,
        0,
        0,
        query::PlanOptions{false},
        std::make_shared<QueryConfig>(
            std::unordered_map<std::string, std::string>{}));

    auto task = Task::Create("task_mvcc_growing", plan, 0, query_context);
    int64_t num_rows = 0;
    for (;;) {
        auto output = task->Next();
        if (!output) {
            break;
        }
        num_rows += output->size();
    }
    EXPECT_EQ(num_rows, N_);
    EXPECT_FALSE(query_context->get_all_rows_visible())
        << "Growing segment should NOT trigger fast path";
}

// ---------------------------------------------------------------------------
// QueryContext all_rows_visible flag: default is false
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, QueryContext_SkipFilter_DefaultFalse) {
    auto segment = CreateSealedSegment();
    auto query_context = std::make_shared<QueryContext>(
        "test_default", segment.get(), N_, MAX_TIMESTAMP);
    EXPECT_FALSE(query_context->get_all_rows_visible())
        << "all_rows_visible should default to false";
}

// ---------------------------------------------------------------------------
// QueryContext all_rows_visible flag: set/get round-trip
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, QueryContext_SkipFilter_SetGet) {
    auto segment = CreateSealedSegment();
    auto query_context = std::make_shared<QueryContext>(
        "test_setget", segment.get(), N_, MAX_TIMESTAMP);
    query_context->set_all_rows_visible(true);
    EXPECT_TRUE(query_context->get_all_rows_visible());
    query_context->set_all_rows_visible(false);
    EXPECT_FALSE(query_context->get_all_rows_visible());
}

// ---------------------------------------------------------------------------
// Timestamp guard: query_timestamp < max_insert_timestamp -> Level 3 fallback
// Expected: all_rows_visible = false (fast path NOT taken)
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, TimestampGuard_OldQueryTs_FallsBackToLevel3) {
    auto segment = CreateSealedSegment();

    // Use query_timestamp = 1, which is less than any insert timestamp
    // generated by DataGen (timestamps start from 0 and go up to N_-1)
    // With the guard, this should fall through to Level 3 (default path)
    auto result = RunMvccPlan(segment.get(),
                              /*collection_ttl=*/0,
                              /*query_timestamp=*/1);

    EXPECT_EQ(result.num_rows, N_);
    EXPECT_FALSE(result.all_rows_visible)
        << "query_timestamp < max_insert_timestamp should NOT trigger fast "
           "path";
}

// ---------------------------------------------------------------------------
// Timestamp guard: query_timestamp >= max_insert_timestamp -> Level 1
// Expected: all_rows_visible = true (fast path taken)
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, TimestampGuard_CurrentQueryTs_TakesFastPath) {
    auto segment = CreateSealedSegment();

    // Use MAX_TIMESTAMP, which is always >= max_insert_timestamp
    auto result = RunMvccPlan(segment.get(),
                              /*collection_ttl=*/0,
                              /*query_timestamp=*/MAX_TIMESTAMP);

    EXPECT_EQ(result.num_rows, N_);
    EXPECT_TRUE(result.all_rows_visible)
        << "query_timestamp >= max_insert_timestamp should trigger fast path";
}

// ---------------------------------------------------------------------------
// Regression: sequential Level 1 queries must not share mutable bitmap state.
// A downstream operator (e.g. ElementFilterBitsNode) may flip() the bitmap
// in-place.  The second query must still see a clean all-zero bitmap.
// ---------------------------------------------------------------------------
TEST_F(MvccFastPathTest, Level1_NoCachePollution_SequentialQueries) {
    auto segment = CreateSealedSegment();

    // First query – Level 1
    auto result1 = RunMvccPlan(segment.get());
    ASSERT_TRUE(result1.all_rows_visible);
    auto col1 =
        std::static_pointer_cast<ColumnVector>(result1.output->child(0));
    ASSERT_NE(col1, nullptr);
    TargetBitmapView view1(col1->GetRawData(), col1->size());
    EXPECT_EQ(view1.count(), 0);

    // Simulate downstream mutation (ElementFilterBitsNode does doc_bitset.flip)
    view1.flip();
    EXPECT_EQ(view1.count(), N_);

    // Second query on the same thread – must NOT see the flipped bits
    auto result2 = RunMvccPlan(segment.get());
    ASSERT_TRUE(result2.all_rows_visible);
    auto col2 =
        std::static_pointer_cast<ColumnVector>(result2.output->child(0));
    ASSERT_NE(col2, nullptr);
    TargetBitmapView view2(col2->GetRawData(), col2->size());
    EXPECT_EQ(view2.count(), 0)
        << "Second query must return clean bitmap, not polluted cache";
}
