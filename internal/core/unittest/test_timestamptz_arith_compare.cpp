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

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <utility>
#include <vector>

#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "expr/ITypeExpr.h"
#include "knowhere/comp/index_param.h"
#include "query/ExecPlanNodeVisitor.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegcoreConfig.h"
#include "test_utils/CountingScalarReader.h"
#include "test_utils/DataGen.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::exec;
using namespace milvus::segcore;

namespace {

std::shared_ptr<milvus::expr::ITypeExpr>
MakeTstzCompare(FieldId tstz_fid,
                proto::plan::ArithOpType arith_op,
                const proto::plan::Interval& interval,
                proto::plan::OpType compare_op,
                int64_t compare_us,
                bool negated = false) {
    proto::plan::GenericValue compare_value;
    compare_value.set_int64_val(compare_us);
    std::shared_ptr<milvus::expr::ITypeExpr> typed_expr =
        std::make_shared<milvus::expr::TimestamptzArithCompareExpr>(
            expr::ColumnInfo(tstz_fid, DataType::TIMESTAMPTZ),
            arith_op,
            interval,
            compare_op,
            compare_value);
    if (negated) {
        typed_expr = std::make_shared<milvus::expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, typed_expr);
    }
    return typed_expr;
}

std::shared_ptr<milvus::expr::ITypeExpr>
MakeTstzPlusOneMonthCompare(FieldId tstz_fid,
                            int64_t compare_us,
                            bool negated) {
    proto::plan::Interval interval;
    interval.set_months(1);
    return MakeTstzCompare(tstz_fid,
                           proto::plan::ArithOpType::Add,
                           interval,
                           proto::plan::OpType::LessThan,
                           compare_us,
                           negated);
}

constexpr int64_t kFarFutureUs = 4102444800LL * 1000000;  // 2100-01-01
constexpr int64_t kFarPastUs = -2208988800LL * 1000000;   // 1900-01-01

void
SetTimestamptzValues(GeneratedData& dataset,
                     FieldId field_id,
                     const std::vector<int64_t>& values) {
    ASSERT_EQ(dataset.raw_->num_rows(), values.size());
    for (int i = 0; i < dataset.raw_->fields_data_size(); ++i) {
        auto* field_data = dataset.raw_->mutable_fields_data(i);
        if (field_data->field_id() != field_id.get()) {
            continue;
        }
        auto* data = field_data->mutable_scalars()
                         ->mutable_timestamptz_data()
                         ->mutable_data();
        data->Clear();
        data->Add(values.data(), values.data() + values.size());
        return;
    }
    FAIL() << "timestamptz field " << field_id.get() << " not found";
}

// Rows of milvus::test::masked_layout: row r holds 2000-01-01 plus r days. A
// poison row holds INT64_MAX instead, which the interval addition moves out of
// the representable range.
constexpr int64_t kMaskedBaseUs = 946684800LL * 1000000;  // 2000-01-01
constexpr int64_t kDayUs = 86400LL * 1000000;

std::pair<SchemaPtr, FieldId>
MakeMaskedTstzSchema() {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto ts_fid = schema->AddDebugField("ts", DataType::TIMESTAMPTZ, true);
    schema->set_primary_field_id(pk_fid);
    return {schema, ts_fid};
}

// Rows [begin, end) of the layout.
GeneratedData
MakeMaskedTstzRows(const SchemaPtr& schema,
                   FieldId ts_fid,
                   int32_t begin,
                   int32_t end,
                   bool poisoned) {
    using namespace milvus::test::masked_layout;
    auto data = DataGen(schema, end - begin, 42 + begin);
    for (auto& field : *data.raw_->mutable_fields_data()) {
        if (field.field_id() != ts_fid.get()) {
            continue;
        }
        auto* values =
            field.mutable_scalars()->mutable_timestamptz_data()->mutable_data();
        values->Clear();
        field.clear_valid_data();
        for (int32_t row = begin; row < end; ++row) {
            values->Add(poisoned && kPoisonRows.count(row) != 0
                            ? std::numeric_limits<int64_t>::max()
                            : kMaskedBaseUs + row * kDayUs);
            field.add_valid_data(!IsNullRow(row));
        }
    }
    return data;
}

// Growing data spans chunks of 3 rows; sealed data spans chunks [0, 6) and
// [6, 18). Both put chunk boundaries inside batches. Clean and poisoned sealed
// segments are alive together, so they use distinct segment ids.
std::unique_ptr<SegmentInternalInterface>
MakeMaskedTstzSegment(const SchemaPtr& schema,
                      FieldId ts_fid,
                      bool growing,
                      bool poisoned) {
    using milvus::test::masked_layout::kRows;
    if (!growing) {
        return CreateTwoChunkSealed(
            schema,
            MakeMaskedTstzRows(schema, ts_fid, 0, 6, poisoned),
            MakeMaskedTstzRows(schema, ts_fid, 6, kRows, poisoned),
            poisoned ? kSegmentID + 1 : kSegmentID);
    }
    SegcoreConfig config = SegcoreConfig::default_config();
    config.set_chunk_rows(3);
    auto segment = CreateGrowingSegment(schema, empty_index_meta, 1, config);
    auto rows = MakeMaskedTstzRows(schema, ts_fid, 0, kRows, poisoned);
    segment->PreInsert(kRows);
    segment->Insert(0,
                    kRows,
                    rows.row_ids_.data(),
                    rows.timestamps_.data(),
                    rows.SharedRaw());
    return segment;
}

// A sealed segment whose timestamps live only in a sort index.
std::unique_ptr<SegmentSealed>
MakeMaskedTstzIndexSegment(const SchemaPtr& schema,
                           FieldId ts_fid,
                           bool poisoned,
                           std::atomic<int64_t>* lookups) {
    using milvus::test::masked_layout::kRows;
    auto rows = MakeMaskedTstzRows(schema, ts_fid, 0, kRows, poisoned);
    auto segment =
        CreateSealedWithFieldDataLoaded(schema, rows, false, {ts_fid.get()});
    auto values = rows.get_col<int64_t>(ts_fid);
    auto valid = rows.get_col_valid(ts_fid);
    auto scalar_index = milvus::BuildTestScalarIndex<int64_t>(
        "sort",
        kRows,
        values.data(),
        valid.data(),
        {{"field_type", DataType::TIMESTAMPTZ},
         {"value_type", DataType::TIMESTAMPTZ}});
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = ts_fid.get();
    load_index_info.field_type = DataType::TIMESTAMPTZ;
    load_index_info.index_params = GenIndexParams(scalar_index.get(), "sort");
    SetTestIndexMetadata(load_index_info, *scalar_index, "sort");
    load_index_info.index =
        milvus::CreateTestIndex("timestamptz", std::move(scalar_index));
    if (lookups != nullptr) {
        load_index_info.index = std::make_shared<CountingScalarIndex<int64_t>>(
            std::move(load_index_info.index), *lookups);
    }
    segment->LoadIndex(load_index_info);
    EXPECT_FALSE(segment->HasFieldData(ts_fid));
    return segment;
}

// ts + 1 month < 2000-02-09 holds for rows before 8.
std::shared_ptr<milvus::expr::ITypeExpr>
MakeMaskedTstzCompare(FieldId ts_fid) {
    return MakeTstzPlusOneMonthCompare(
        ts_fid, kMaskedBaseUs + 39 * kDayUs, false);
}

}  // namespace

class TimestamptzArithCompareCorrectnessTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        schema_->AddDebugField(
            "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        auto pk_fid = schema_->AddDebugField("pk", DataType::INT64);
        tstz_fid_ = schema_->AddDebugField("ts", DataType::TIMESTAMPTZ, true);
        schema_->set_primary_field_id(pk_fid);

        dataset_ = std::make_unique<GeneratedData>(DataGen(schema_, N, 42));
        tstz_valid_ = dataset_->get_col_valid(tstz_fid_);

        SegcoreConfig config = SegcoreConfig::default_config();
        config.set_chunk_rows(8);
        growing_ = CreateGrowingSegment(schema_, empty_index_meta, 1, config);
        growing_->PreInsert(N);
        growing_->Insert(0,
                         N,
                         dataset_->row_ids_.data(),
                         dataset_->timestamps_.data(),
                         dataset_->SharedRaw());
        sealed_ = CreateSealedWithFieldDataLoaded(schema_, *dataset_);
    }

    void
    AssertNullSemantics(SegmentInternalInterface* segment) {
        size_t nulls = 0;
        for (const auto valid : tstz_valid_) {
            nulls += valid ? 0 : 1;
        }
        ASSERT_GT(nulls, 0u);
        ASSERT_LT(nulls, N);

        struct Case {
            int64_t compare_us;
            bool negated;
            bool valid_row_expected;
        };
        const Case cases[] = {
            {kFarFutureUs, false, true},
            {kFarPastUs, true, true},
            {kFarPastUs, false, false},
            {kFarFutureUs, true, false},
        };

        for (const auto& c : cases) {
            auto typed_expr =
                MakeTstzPlusOneMonthCompare(tstz_fid_, c.compare_us, c.negated);
            auto plan = milvus::test::CreateRetrievePlanByExpr(typed_expr);
            auto final =
                query::ExecuteQueryExpr(plan, segment, N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            for (size_t i = 0; i < N; ++i) {
                const bool expected =
                    tstz_valid_[i] ? c.valid_row_expected : false;
                ASSERT_EQ(final[i], expected)
                    << "row " << i << " (valid=" << tstz_valid_[i]
                    << ") compare_us=" << c.compare_us
                    << " negated=" << c.negated;
            }
        }
    }

    void
    AssertOffsetInputNullSemantics(SegmentInternalInterface* segment) {
        std::vector<int32_t> null_rows, valid_rows;
        for (size_t i = 0; i < N; ++i) {
            (tstz_valid_[i] ? valid_rows : null_rows)
                .push_back(static_cast<int32_t>(i));
        }
        ASSERT_GE(null_rows.size(), 2u);
        ASSERT_GE(valid_rows.size(), 2u);

        OffsetVector offsets;
        offsets.emplace_back(null_rows.back());
        offsets.emplace_back(valid_rows.back());
        offsets.emplace_back(null_rows.front());
        offsets.emplace_back(valid_rows.front());

        auto typed_expr =
            MakeTstzPlusOneMonthCompare(tstz_fid_, kFarFutureUs, false);
        auto filter_node = std::make_shared<milvus::plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, typed_expr);
        auto col_vec = milvus::test::gen_filter_res(
            filter_node.get(), segment, N, MAX_TIMESTAMP, &offsets);
        BitsetTypeView res(col_vec->GetRawData(), col_vec->size());
        ASSERT_EQ(res.size(), offsets.size());

        for (size_t k = 0; k < offsets.size(); ++k) {
            const bool expected = tstz_valid_[offsets[k]];
            ASSERT_EQ(res[k], expected)
                << "candidate k=" << k << " row=" << offsets[k];
        }
    }

    // A production sealed load registers the type AdaptIndexType assigns, the
    // INT64 storage type; the default keeps the logical timestamp type.
    void
    LoadTimestamptzIndex(const int64_t* values,
                         bool drop_field_data,
                         DataType value_type = DataType::TIMESTAMPTZ) {
        auto scalar_index = milvus::BuildTestScalarIndex<int64_t>(
            "sort",
            N,
            values,
            tstz_valid_.data(),
            {{"field_type", DataType::TIMESTAMPTZ},
             {"value_type", value_type}});
        ASSERT_EQ(scalar_index->ValueType(), value_type);
        ASSERT_TRUE(scalar_index->Caps().value_lookup);

        LoadIndexInfo load_index_info{};
        load_index_info.field_id = tstz_fid_.get();
        load_index_info.field_type = DataType::TIMESTAMPTZ;
        load_index_info.index_params =
            GenIndexParams(scalar_index.get(), "sort");
        SetTestIndexMetadata(load_index_info, *scalar_index, "sort");
        load_index_info.index =
            milvus::CreateTestIndex("timestamptz", std::move(scalar_index));
        sealed_->LoadIndex(load_index_info);

        if (drop_field_data) {
            sealed_->DropFieldData(tstz_fid_);
            ASSERT_FALSE(sealed_->HasFieldData(tstz_fid_));
        }
    }

    static constexpr size_t N = 32;

    SchemaPtr schema_;
    FieldId tstz_fid_;
    std::unique_ptr<GeneratedData> dataset_;
    FixedVector<bool> tstz_valid_;
    SegmentGrowingPtr growing_;
    std::unique_ptr<SegmentSealed> sealed_;
};

TEST_F(TimestamptzArithCompareCorrectnessTest, GrowingNullSemantics) {
    AssertNullSemantics(growing_.get());
}

TEST_F(TimestamptzArithCompareCorrectnessTest,
       GrowingOffsetInputNullSemantics) {
    AssertOffsetInputNullSemantics(growing_.get());
}

TEST_F(TimestamptzArithCompareCorrectnessTest, SealedNullSemantics) {
    AssertNullSemantics(sealed_.get());
}

TEST_F(TimestamptzArithCompareCorrectnessTest,
       SealedScalarIndexStillUsesRawDataPath) {
    auto values = dataset_->get_col<int64_t>(tstz_fid_);
    LoadTimestamptzIndex(values.data(), false);

    milvus::test::ExprBatchSizeGuard batch_size_guard(7);
    auto typed_expr =
        MakeTstzPlusOneMonthCompare(tstz_fid_, kFarFutureUs, false);
    EXPECT_FALSE(
        milvus::test::CanExprExecuteAllAtOnce(typed_expr, sealed_.get(), N));
    EXPECT_EQ(milvus::test::EvalExprBatchSizes(typed_expr, sealed_.get(), N),
              (std::vector<int64_t>{7, 7, 7, 7, 4}));
}

TEST_F(TimestamptzArithCompareCorrectnessTest,
       SealedIndexOnlyFullScanPreservesNullableValidity) {
    std::vector<int64_t> values(N);
    std::iota(values.begin(), values.end(), int64_t{0});
    LoadTimestamptzIndex(values.data(), true);

    proto::plan::Interval interval;
    interval.set_months(1);
    constexpr int64_t kFebruaryStartUs = 2678400LL * 1000000;
    auto typed_expr = MakeTstzCompare(tstz_fid_,
                                      proto::plan::ArithOpType::Add,
                                      interval,
                                      proto::plan::OpType::LessThan,
                                      kFebruaryStartUs + 16);

    milvus::test::ExprBatchSizeGuard batch_size_guard(7);
    EXPECT_TRUE(
        milvus::test::CanExprExecuteAllAtOnce(typed_expr, sealed_.get(), N));
    auto evaluation =
        milvus::test::EvalExprInBatches(typed_expr, sealed_.get(), N);
    EXPECT_EQ(evaluation.batch_sizes, (std::vector<int64_t>{7, 7, 7, 7, 4}));

    TargetBitmapView result(evaluation.result->GetRawData(), N);
    TargetBitmapView valid(evaluation.result->GetValidRawData(), N);
    for (size_t i = 0; i < N; ++i) {
        const bool expected = tstz_valid_[i] && i < 16;
        EXPECT_EQ(result[i], expected) << "row " << i;
        EXPECT_EQ(valid[i], tstz_valid_[i]) << "row " << i;
    }

    auto plan = milvus::test::CreateRetrievePlanByExpr(typed_expr);
    auto all_at_once =
        query::ExecuteQueryExpr(plan, sealed_.get(), N, MAX_TIMESTAMP);
    ASSERT_EQ(all_at_once.size(), N);
    for (size_t i = 0; i < N; ++i) {
        EXPECT_EQ(all_at_once[i], tstz_valid_[i] && i < 16) << "row " << i;
    }
}

TEST_F(TimestamptzArithCompareCorrectnessTest,
       SealedIndexOnlyUnknownArithComparesTimestampDirectly) {
    std::vector<int64_t> values(N);
    std::iota(values.begin(), values.end(), int64_t{0});
    LoadTimestamptzIndex(values.data(), true);

    proto::plan::Interval ignored_interval;
    ignored_interval.set_months(1);
    auto typed_expr = MakeTstzCompare(tstz_fid_,
                                      proto::plan::ArithOpType::Unknown,
                                      ignored_interval,
                                      proto::plan::OpType::GreaterEqual,
                                      16);

    EXPECT_TRUE(
        milvus::test::CanExprExecuteAllAtOnce(typed_expr, sealed_.get(), N));
    auto evaluation =
        milvus::test::EvalExprInBatches(typed_expr, sealed_.get(), N);
    TargetBitmapView result(evaluation.result->GetRawData(), N);
    TargetBitmapView valid(evaluation.result->GetValidRawData(), N);
    for (size_t i = 0; i < N; ++i) {
        const bool expected = tstz_valid_[i] && i >= 16;
        EXPECT_EQ(result[i], expected) << "row " << i;
        EXPECT_EQ(valid[i], tstz_valid_[i]) << "row " << i;
    }
}

TEST_F(TimestamptzArithCompareCorrectnessTest,
       SealedIndexOnlyWithStorageTypedIndex) {
    std::vector<int64_t> values(N);
    std::iota(values.begin(), values.end(), int64_t{0});
    LoadTimestamptzIndex(values.data(), true, DataType::INT64);

    proto::plan::Interval ignored_interval;
    ignored_interval.set_months(1);
    auto arith = MakeTstzCompare(tstz_fid_,
                                 proto::plan::ArithOpType::Unknown,
                                 ignored_interval,
                                 proto::plan::OpType::GreaterEqual,
                                 16);
    auto arith_result =
        query::ExecuteQueryExpr(milvus::test::CreateRetrievePlanByExpr(arith),
                                sealed_.get(),
                                N,
                                MAX_TIMESTAMP);
    ASSERT_EQ(arith_result.size(), N);
    for (size_t i = 0; i < N; ++i) {
        EXPECT_EQ(arith_result[i], tstz_valid_[i] && i >= 16) << "row " << i;
    }

    proto::plan::GenericValue bound;
    bound.set_int64_val(9);
    auto range = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(tstz_fid_, DataType::TIMESTAMPTZ),
        proto::plan::OpType::LessThan,
        bound);
    auto range_result =
        query::ExecuteQueryExpr(milvus::test::CreateRetrievePlanByExpr(range),
                                sealed_.get(),
                                N,
                                MAX_TIMESTAMP);
    ASSERT_EQ(range_result.size(), N);
    for (size_t i = 0; i < N; ++i) {
        EXPECT_EQ(range_result[i], tstz_valid_[i] && i < 9) << "row " << i;
    }
}

TEST_F(TimestamptzArithCompareCorrectnessTest, SealedOffsetInputNullSemantics) {
    AssertOffsetInputNullSemantics(sealed_.get());
}

TEST(TimestamptzArithCompareOffsetScanTest,
     DenseSortedAndDuplicateOffsetsGatherSourceRows) {
    constexpr int64_t kRowCount = 32;
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto timestamp_fid =
        schema->AddDebugField("ts", DataType::TIMESTAMPTZ, false);
    schema->set_primary_field_id(pk_fid);

    auto dataset = DataGen(schema, kRowCount, 84);
    std::vector<int64_t> timestamps(kRowCount);
    for (int64_t i = 0; i < kRowCount; ++i) {
        timestamps[i] = i * 1000000;
    }
    SetTimestamptzValues(dataset, timestamp_fid, timestamps);
    auto segment = CreateSealedWithFieldDataLoaded(schema, dataset);

    proto::plan::Interval interval;
    proto::plan::GenericValue compare_value;
    compare_value.set_int64_val(11500000);
    auto typed_expr =
        std::make_shared<milvus::expr::TimestamptzArithCompareExpr>(
            expr::ColumnInfo(timestamp_fid, DataType::TIMESTAMPTZ),
            proto::plan::ArithOpType::Add,
            interval,
            proto::plan::OpType::LessThan,
            compare_value);
    auto filter_node = std::make_shared<milvus::plan::FilterBitsNode>(
        DEFAULT_PLANNODE_ID, typed_expr);

    OffsetVector offsets{10, 12, 12};
    auto col_vec = milvus::test::gen_filter_res(
        filter_node.get(), segment.get(), kRowCount, MAX_TIMESTAMP, &offsets);
    {
        BitsetTypeView res(col_vec->GetRawData(), col_vec->size());
        ASSERT_EQ(res.size(), offsets.size());
        EXPECT_TRUE(res[0]);
        EXPECT_FALSE(res[1]);
        EXPECT_FALSE(res[2]);
    }

    OffsetVector duplicate_offsets{10, 10, 10};
    col_vec = milvus::test::gen_filter_res(filter_node.get(),
                                           segment.get(),
                                           kRowCount,
                                           MAX_TIMESTAMP,
                                           &duplicate_offsets);
    BitsetTypeView duplicate_res(col_vec->GetRawData(), col_vec->size());
    ASSERT_EQ(duplicate_res.size(), duplicate_offsets.size());
    EXPECT_TRUE(duplicate_res[0]);
    EXPECT_TRUE(duplicate_res[1]);
    EXPECT_TRUE(duplicate_res[2]);
}

// Rows excluded by bitmap_input are not evaluated: evaluating a poison row
// throws, and an excluded non-NULL row keeps its initial FALSE result.
TEST(TimestamptzArithCompareBitmapInputTest, RawDataSkipsExcludedRows) {
    using namespace milvus::test::masked_layout;
    auto [schema, ts_fid] = MakeMaskedTstzSchema();
    auto expr = MakeMaskedTstzCompare(ts_fid);
    milvus::test::ExprBatchSizeGuard batch_size_guard(kBatch);
    for (const bool growing : {false, true}) {
        SCOPED_TRACE(growing ? "growing" : "sealed");
        auto clean = MakeMaskedTstzSegment(schema, ts_fid, growing, false);
        auto poisoned = MakeMaskedTstzSegment(schema, ts_fid, growing, true);
        milvus::test::ExpectSequentialBitmapInput(
            expr, clean.get(), poisoned.get(), IsNullRow, true);
        milvus::test::ExpectOffsetBitmapInput(
            expr, clean.get(), poisoned.get(), kRows, nullptr, IsNullRow, true);
    }
}

TEST(TimestamptzArithCompareBitmapInputTest, IndexOffsetsSkipExcludedLookups) {
    using namespace milvus::test::masked_layout;
    auto [schema, ts_fid] = MakeMaskedTstzSchema();
    auto expr = MakeMaskedTstzCompare(ts_fid);
    std::atomic<int64_t> lookups{0};
    auto clean = MakeMaskedTstzIndexSegment(schema, ts_fid, false, nullptr);
    auto poisoned = MakeMaskedTstzIndexSegment(schema, ts_fid, true, &lookups);
    milvus::test::ExpectOffsetBitmapInput(
        expr, clean.get(), poisoned.get(), kRows, &lookups, IsNullRow, true);
}
