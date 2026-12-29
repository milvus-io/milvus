// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "common/ValueSet.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "exec/expression/MembershipFilterExpr.h"
#include "exec/expression/OffsetPredicate.h"
#include "expr/ITypeExpr.h"
#include "index/Meta.h"
#include "pb/plan.pb.h"
#include "plan/PlanNode.h"
#include "query/Plan.h"
#include "query/PlanProto.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "test_utils/DataGen.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace milvus {
namespace {

// More than two evaluation batches, the last of a size no SIMD width divides.
constexpr int64_t kRows = 20005;

template <typename U>
void
Append(std::string& out, U value) {
    out.append(reinterpret_cast<const char*>(&value), sizeof(value));
}

template <typename T>
std::string
Encode(std::vector<T> values) {
    std::sort(values.begin(), values.end());
    values.erase(std::unique(values.begin(), values.end()), values.end());
    std::string body;
    if constexpr (std::is_same_v<T, std::string>) {
        std::string offsets(sizeof(uint32_t), '\0');
        for (const auto& value : values) {
            body += value;
            Append(offsets, static_cast<uint32_t>(body.size()));
        }
        body += offsets;
    } else {
        for (auto value : values) {
            Append(body, static_cast<int64_t>(value));
        }
    }
    std::string blob = "MVS1";
    Append(blob, uint16_t{1});
    Append(blob, uint16_t{std::is_same_v<T, std::string> ? 2 : 1});
    Append(blob, static_cast<uint64_t>(values.size()));
    Append(blob, static_cast<uint64_t>(body.size()));
    Append(blob, uint64_t{0});
    return blob + body;
}

template <typename T>
struct Column {
    DataType type;
    FieldId field;
    std::vector<T> values;
    FixedVector<bool> valid;
};

// Every case is checked against a TermFilterExpr with the same values, which
// is what a value set stands in for.
class ValueSetExprTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        pk_ = {DataType::INT64, schema_->AddDebugField("pk", DataType::INT64)};
        schema_->set_primary_field_id(pk_.field);
        schema_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        i8_ = Declare<int8_t>("i8", DataType::INT8);
        i16_ = Declare<int16_t>("i16", DataType::INT16);
        i32_ = Declare<int32_t>("i32", DataType::INT32);
        i64_ = Declare<int64_t>("i64", DataType::INT64);
        str_ = Declare<std::string>("str", DataType::VARCHAR);
        // Unlike the primary key, this non-nullable field starts cold.
        plain_ = {DataType::INT64,
                  schema_->AddDebugField("plain", DataType::INT64)};
        data_ = std::make_unique<segcore::GeneratedData>(
            segcore::DataGen(schema_, kRows, 42, 0, 3));
        const auto pks = data_->get_col<int64_t>(pk_.field);
        pk_.values.assign(pks.begin(), pks.end());
        Fill(i8_);
        Fill(i16_);
        Fill(i32_);
        Fill(i64_);
        Fill(str_);
    }

    template <typename T>
    Column<T>
    Declare(const std::string& name, DataType type) {
        return {type, schema_->AddDebugField(name, type, true), {}, {}};
    }

    template <typename T>
    void
    Fill(Column<T>& column) {
        auto values = data_->get_col<T>(column.field);
        column.values.assign(values.begin(), values.end());
        auto valid = data_->get_col_valid(column.field);
        column.valid.assign(valid.begin(), valid.end());
        ASSERT_EQ(column.values.size(), kRows);
        ASSERT_EQ(column.valid.size(), kRows);
        // Otherwise NULL handling would go untested.
        const auto nulls =
            std::count(column.valid.begin(), column.valid.end(), false);
        ASSERT_GT(nulls, 0);
        ASSERT_LT(nulls, kRows);
    }

    std::unique_ptr<segcore::SegmentGrowing>
    Growing() const {
        auto segment = segcore::CreateGrowingSegment(schema_, empty_index_meta);
        segment->Insert(segment->PreInsert(kRows),
                        kRows,
                        data_->row_ids_.data(),
                        data_->timestamps_.data(),
                        data_->SharedRaw());
        return segment;
    }

    template <typename T>
    std::unique_ptr<segcore::SegmentSealed>
    Sealed(const Column<T>& column, bool with_raw_data) const {
        std::vector<int64_t> excluded;
        if (!with_raw_data) {
            excluded.push_back(column.field.get());
        }
        return CreateSealedWithFieldDataLoaded(
            schema_, *data_, false, excluded);
    }

    // STL_SORT of engine version 7, here in about 20 blocks.
    static constexpr auto kBlockedSort = "sort in blocks";

    template <typename T>
    static void
    LoadBlockedSortIndex(segcore::SegmentSealed* segment,
                         const Column<T>& column) {
        std::vector<uint8_t> valid((kRows + 7) / 8);
        for (size_t i = 0; i < kRows; ++i) {
            valid[i / 8] |= column.valid[i] << (i % 8);
        }
        auto rows = storage::CreateFieldData(column.type, DataType::NONE, true);
        rows->FillFieldData(column.values.data(), valid.data(), kRows, 0);
        test::expr_index::InstallIndex(
            *segment,
            column.field,
            column.type,
            test::expr_index::BuildIndex(
                column.field,
                column.type,
                index::ASCENDING_SORT,
                {rows},
                {{index::SCALAR_INDEX_ENGINE_VERSION, 7},
                 {"sort_block_rows", 1024}}));
    }

    template <typename T>
    static void
    LoadIndex(segcore::SegmentSealed* segment,
              const Column<T>& column,
              const std::string& family) {
        if (family == kBlockedSort) {
            LoadBlockedSortIndex(segment, column);
            return;
        }
        auto index = BuildTestScalarIndex<T>(
            family, kRows, column.values.data(), column.valid.data());
        segcore::LoadIndexInfo info{};
        info.field_id = column.field.get();
        info.field_type = column.type;
        info.index_params = GenIndexParams(index.get(), family);
        SetTestIndexMetadata(info, *index, family);
        info.index = CreateTestIndex("value-set-" + family, std::move(index));
        segment->LoadIndex(info);
    }

    void
    LoadColdSortIndex(segcore::SegmentSealed* segment,
                      const Column<int64_t>& column) const {
        segcore::LoadIndexInfo info{};
        info.field_id = column.field.get();
        info.field_type = column.type;
        info.index_id = 1;
        info.index_engine_version = 5;
        info.index_params = {{index::INDEX_TYPE, index::ASCENDING_SORT}};
        info.schema = (*schema_)[column.field].ToProto();
        info.lazy_index_factory =
            [](OpContext*) -> segcore::IndexInventory::ResolvedData {
            ThrowInfo(ErrorCode::UnexpectedError, "the index was opened");
        };
        segment->LoadIndex(info);
    }

    // `count` values: half of them present in the column, half absent.
    template <typename T>
    std::vector<T>
    Pick(const Column<T>& column, size_t count) const {
        std::vector<T> picked;
        for (size_t i = 0; i < count; ++i) {
            if (i % 2 == 0) {
                picked.push_back(column.values[i * 7 % kRows]);
            } else if constexpr (std::is_same_v<T, std::string>) {
                picked.push_back(Absent(i));
            } else {
                picked.push_back(static_cast<T>(~i));
            }
        }
        return picked;
    }

    static std::string
    Absent(size_t i) {
        return "absent-" + std::to_string(i);
    }

    static std::vector<std::string>
    DistinctStrings(size_t count) {
        std::vector<std::string> values;
        for (size_t i = 0; i < count; ++i) {
            values.push_back(Absent(i));
        }
        return values;
    }

    template <typename T>
    static expr::TypedExprPtr
    Term(const Column<T>& column, std::vector<T> values) {
        // The Go rewriter sorts IN lists, and TermExpr relies on it.
        std::sort(values.begin(), values.end());
        std::vector<proto::plan::GenericValue> literals;
        for (const auto& value : values) {
            auto& literal = literals.emplace_back();
            if constexpr (std::is_same_v<T, std::string>) {
                literal.set_string_val(value);
            } else {
                literal.set_int64_val(value);
            }
        }
        return std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(column.field, column.type, {}, true),
            std::move(literals));
    }

    template <typename T>
    static expr::TypedExprPtr
    Set(const Column<T>& column, const std::vector<T>& values) {
        return std::make_shared<expr::ValueSetExpr>(
            expr::ColumnInfo(column.field, column.type, {}, true),
            ValueSet::Parse(
                std::make_shared<const std::string>(Encode(values))));
    }

    static expr::TypedExprPtr
    Not(expr::TypedExprPtr child) {
        return std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, std::move(child));
    }

    // `pk < x`, true for the first `rows` rows, combined with `child`. With half of
    // the rows, one of the batches is decided by the first operand alone and `child`
    // has to skip it; in another one it gets a mask of the rows still open.
    expr::TypedExprPtr
    FirstRows(expr::LogicalBinaryExpr::OpType op,
              expr::TypedExprPtr child,
              int64_t rows = kRows / 2) const {
        proto::plan::GenericValue bound;
        bound.set_int64_val(pk_.values[rows]);
        return std::make_shared<expr::LogicalBinaryExpr>(
            op,
            std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(pk_.field, pk_.type),
                proto::plan::OpType::LessThan,
                bound,
                std::vector<proto::plan::GenericValue>{}),
            std::move(child));
    }

    struct Result {
        TargetBitmap hits;
        TargetBitmap valid;
    };

    // Evaluate batch by batch, or in one go where the expression allows it. The
    // filter operator does either.
    static Result
    Eval(const segcore::SegmentInternalInterface* segment,
         const expr::TypedExprPtr& predicate,
         exec::OffsetVector* offsets = nullptr,
         bool allow_one_go = false) {
        exec::QueryContext query(
            DEAFULT_QUERY_ID, segment, kRows, MAX_TIMESTAMP);
        query.set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext context(&query);
        auto compiled =
            exec::CompileExpressions({predicate}, &context, {}, false);
        const bool one_go = allow_one_go && compiled[0]->CanExecuteAllAtOnce();
        if (one_go) {
            compiled[0]->SetExecuteAllAtOnce();
        }
        exec::EvalCtx eval_context(&context, offsets);
        Result all;
        // Evaluating past the last row is not allowed.
        const size_t size = offsets ? offsets->size() : kRows;
        while (all.hits.size() < size) {
            VectorPtr batch;
            compiled[0]->Eval(eval_context, batch);
            auto column = std::static_pointer_cast<ColumnVector>(batch);
            all.hits.append(
                TargetBitmapView(column->GetRawData(), column->size()));
            all.valid.append(
                TargetBitmapView(column->GetValidRawData(), column->size()));
        }
        return all;
    }

    static bool
    UsesIndex(const segcore::SegmentSealed& segment,
              const expr::TypedExprPtr& set) {
        exec::QueryContext query(
            DEAFULT_QUERY_ID, &segment, kRows, MAX_TIMESTAMP);
        query.set_read_snapshot(segment.CaptureReadSnapshot());
        exec::ExecContext context(&query);
        auto compiled = exec::CompileExpressions({set}, &context, {}, false);
        EXPECT_EQ(compiled[0]->name(), "PhyValueSetExpr");
        return compiled[0]->CanExecuteAllAtOnce();
    }

    // With offsets, position i must hold what the full result has at that row.
    static void
    ExpectSame(const Result& actual,
               const Result& expected,
               const exec::OffsetVector* offsets = nullptr) {
        const size_t size = offsets ? offsets->size() : kRows;
        ASSERT_EQ(actual.hits.size(), size);
        ASSERT_EQ(actual.valid.size(), size);
        ASSERT_EQ(expected.hits.size(), kRows);
        size_t different = 0;
        for (size_t i = 0; i < size; ++i) {
            const auto row = offsets ? (*offsets)[i] : i;
            different += actual.hits[i] != expected.hits[row];
            different += actual.valid[i] != expected.valid[row];
        }
        EXPECT_EQ(different, 0);
    }

    template <typename T>
    void
    CheckAgainstTerm(const segcore::SegmentInternalInterface* segment,
                     const Column<T>& column) const {
        // Both sides of the choice between index and row probe.
        for (size_t count : {0, 1, 100, 15000}) {
            SCOPED_TRACE("values=" + std::to_string(count));
            const auto values = Pick(column, count);
            const auto term = Term(column, values);
            const auto set = Set(column, values);
            const auto expected = Eval(segment, term);
            EXPECT_EQ(expected.hits.none(), count == 0);
            ExpectSame(Eval(segment, set), expected);
            ExpectSame(Eval(segment, set, nullptr, true), expected);
            ExpectSame(Eval(segment, Not(set)), Eval(segment, Not(term)));
            for (auto op : {expr::LogicalBinaryExpr::OpType::And,
                            expr::LogicalBinaryExpr::OpType::Or}) {
                ExpectSame(Eval(segment, FirstRows(op, set)),
                           Eval(segment, FirstRows(op, term)));
            }

            exec::OffsetVector offsets;
            for (int32_t row = 3; row < kRows; row += 11) {
                offsets.push_back(row);
            }
            ExpectSame(Eval(segment, set, &offsets), expected, &offsets);
            // Too few rows to build the hash table of a large set for. This
            // takes a new set, because the one above has its table by now.
            offsets.resize(100);
            ExpectSame(Eval(segment, Set(column, values), &offsets),
                       expected,
                       &offsets);
        }
    }

    template <typename T>
    void
    CheckAllSegments(const Column<T>& column,
                     const std::vector<std::string>& index_families) const {
        {
            SCOPED_TRACE("growing");
            CheckAgainstTerm(Growing().get(), column);
        }
        const auto unindexed = Sealed(column, true);
        {
            SCOPED_TRACE("sealed without index");
            CheckAgainstTerm(unindexed.get(), column);
        }
        // A TermExpr asks the same index as a value set. So compare the index
        // with a scan as well.
        const auto many = Set(column, Pick(column, 15000));
        const auto scanned = Eval(unindexed.get(), many);
        for (const auto& family : index_families) {
            for (const std::string raw_column :
                 {"in memory", "not in memory", "absent"}) {
                SCOPED_TRACE(family + ", raw column " + raw_column);
                auto segment = Sealed(column, raw_column != "absent");
                if (raw_column == "in memory") {
                    Eval(segment.get(), many);
                }
                LoadIndex(segment.get(), column, family);
                CheckAgainstTerm(segment.get(), column);
                ExpectSame(Eval(segment.get(), many), scanned);
            }
        }
    }

    SchemaPtr schema_;
    std::unique_ptr<segcore::GeneratedData> data_;
    Column<int64_t> pk_;
    Column<int64_t> plain_;
    Column<int8_t> i8_;
    Column<int16_t> i16_;
    Column<int32_t> i32_;
    Column<int64_t> i64_;
    Column<std::string> str_;
};

TEST_F(ValueSetExprTest, MatchesTermOnIntegers) {
    const std::vector<std::string> families = {
        "sort", kBlockedSort, "bitmap", "inverted"};
    CheckAllSegments(i8_, families);
    CheckAllSegments(i16_, families);
    CheckAllSegments(i32_, families);
    CheckAllSegments(i64_, families);
}

TEST_F(ValueSetExprTest, MatchesTermOnStrings) {
    CheckAllSegments(str_,
                     {"sort", kBlockedSort, "bitmap", "marisa", "inverted"});
}

TEST_F(ValueSetExprTest, EmptySetLeavesColdColumnAlone) {
    auto pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);
    const auto check = [&](const auto& column,
                           const expr::TypedExprPtr& predicate,
                           bool null_rejecting) {
        SCOPED_TRACE(column.field.get());
        auto segment = Sealed(column, true);
        const auto raw = segment->GetDataScanResources(column.field).first;
        const int64_t first = 0;
        ASSERT_FALSE(raw->CellsLoaded(&first, 1));
        exec::QueryContext query(
            DEAFULT_QUERY_ID, segment.get(), kRows, MAX_TIMESTAMP);
        query.set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext context(&query);
        exec::ExprSet filters({predicate}, &context, null_rejecting);
        filters.PrefetchAsync(pool);
        filters.WaitPrefetch();
        EXPECT_FALSE(raw->CellsLoaded(&first, 1));

        // Offset probes must not advance the sequential cursor.
        exec::OffsetVector offsets{0, kRows - 1, 0};
        exec::EvalCtx candidates(&context, &offsets);
        TargetBitmap mask(offsets.size(), true);
        mask[1] = false;
        candidates.set_bitmap_input(std::move(mask));
        VectorPtr batch;
        filters.expr(0)->Eval(candidates, batch);
        ASSERT_NE(batch, nullptr);
        ASSERT_EQ(batch->size(), offsets.size());
        auto result = std::static_pointer_cast<ColumnVector>(batch);
        EXPECT_TRUE(
            TargetBitmapView(result->GetRawData(), result->size()).none());
        offsets.clear();
        filters.expr(0)->Eval(candidates, batch);
        EXPECT_EQ(batch, nullptr);
        EXPECT_FALSE(raw->CellsLoaded(&first, 1));

        exec::EvalCtx sequential(&context);
        const auto hits = exec::EvalExprSetOverAllBatches(
            filters, sequential, kRows, "empty value set");
        EXPECT_EQ(hits.size(), kRows);
        EXPECT_TRUE(hits.none());
        EXPECT_FALSE(raw->CellsLoaded(&first, 1));
    };
    check(plain_, Set(plain_, {}), false);
    check(str_, Set(str_, {}), true);
    // The input is nonempty but neither value fits the column.
    const Column<int64_t> wide{i8_.type, i8_.field, {}, {}};
    check(i8_, Set(wide, {-129, 128}), true);
}

TEST_F(ValueSetExprTest, EmptySetLeavesColdIndexAlone) {
    auto segment = Sealed(i64_, false);
    LoadColdSortIndex(segment.get(), i64_);
    const auto empty = Set(i64_, {});
    exec::QueryContext query(
        DEAFULT_QUERY_ID, segment.get(), kRows, MAX_TIMESTAMP);
    query.set_read_snapshot(segment->CaptureReadSnapshot());
    exec::ExecContext context(&query);
    exec::EvalCtx eval(&context);

    exec::ExprSet filters({empty}, &context, /*null_rejecting=*/true);
    ASSERT_TRUE(filters.CanExecuteAllAtOnce());
    filters.SetExecuteAllAtOnce();
    VectorPtr batch;
    filters.expr(0)->Eval(eval, batch);
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->size(), kRows);
    auto result = std::static_pointer_cast<ColumnVector>(batch);
    EXPECT_TRUE(TargetBitmapView(result->GetRawData(), kRows).none());

    // An AND can skip the first batch before this leaf has run.
    exec::ExprSet skipped({empty}, &context, /*null_rejecting=*/true);
    skipped.expr(0)->MoveCursor();
    const auto remaining = kRows - query.query_config()->get_expr_batch_size();
    EXPECT_TRUE(exec::EvalExprSetOverAllBatches(
                    skipped, eval, remaining, "skipped first batch")
                    .none());

    // Checking whether the vector index can filter candidates also selects
    // the expression's execution path. No scalar index reader is needed.
    exec::OffsetPredicate predicate(empty, &query);
    EXPECT_FALSE(predicate.PrepareForAutoSampling());
    ASSERT_TRUE(predicate.IsAdmissibleForExplicitInFilter());
    EXPECT_EQ(predicate.SampleFilterRatio(32), 1.0);
}

TEST_F(ValueSetExprTest, NegatedEmptySetPreservesNulls) {
    auto segment = Sealed(str_, true);
    exec::QueryContext query(
        DEAFULT_QUERY_ID, segment.get(), kRows, MAX_TIMESTAMP);
    query.set_read_snapshot(segment->CaptureReadSnapshot());
    exec::ExecContext context(&query);
    exec::ExprSet filters(
        {Not(Set(str_, {}))}, &context, /*null_rejecting=*/true);
    exec::EvalCtx eval(&context);
    const auto hits = exec::EvalExprSetOverAllBatches(
        filters, eval, kRows, "negated empty value set");
    ASSERT_EQ(hits.size(), kRows);
    for (size_t i = 0; i < hits.size(); ++i) {
        ASSERT_EQ(hits[i], str_.valid[i]) << i;
    }
}

TEST_F(ValueSetExprTest, NarrowColumnIgnoresValuesOutsideItsRange) {
    const Column<int64_t> column{i8_.type, i8_.field, {}, {}};
    // These truncate to every value that an int8 column can have.
    std::vector<int64_t> outside(kRows);
    std::iota(outside.begin(), outside.end(), 256);
    auto with_member = outside;
    const auto row = std::ranges::find(i8_.valid, true) - i8_.valid.begin();
    with_member.push_back(i8_.values[row]);

    auto segment = Sealed(i8_, true);
    const auto check = [&] {
        for (const auto& values : {outside, with_member}) {
            const auto set = Set(column, values);
            const auto term = Term(column, values);
            const auto result = Eval(segment.get(), set);
            EXPECT_EQ(result.hits.none(), values.size() == outside.size());
            ExpectSame(result, Eval(segment.get(), term));
            ExpectSame(Eval(segment.get(), Not(set)),
                       Eval(segment.get(), Not(term)));
        }
    };
    check();
    LoadIndex(segment.get(), i8_, "sort");
    check();
    // Nor do they count as values to look up, which would rule out the index.
    EXPECT_TRUE(UsesIndex(*segment, Set(column, with_member)));
}

template <typename T>
class ValueSetProbeTest : public ::testing::Test {};
using NarrowTypes = ::testing::Types<int8_t, int16_t, int32_t>;
TYPED_TEST_SUITE(ValueSetProbeTest, NarrowTypes);

TYPED_TEST(ValueSetProbeTest, KeepsTheValuesOfTheColumnType) {
    using T = TypeParam;
    constexpr T kMin = std::numeric_limits<T>::min();
    constexpr T kMax = std::numeric_limits<T>::max();
    const expr::ColumnInfo column(FieldId(100),
                                  sizeof(T) == 1   ? DataType::INT8
                                  : sizeof(T) == 2 ? DataType::INT16
                                                   : DataType::INT32);
    const auto parse = [](const std::vector<int64_t>& values) {
        return ValueSet::Parse(
            std::make_shared<const std::string>(Encode(values)));
    };
    const auto values_of = [&](const std::vector<int64_t>& values) {
        const expr::ValueSetExpr expr(column, parse(values));
        const auto kept = exec::ValueSetProbe(expr).Values<T>();
        // The size decides how the filter runs.
        EXPECT_EQ(expr.values_->size(), kept.size());
        return kept;
    };
    const auto below = int64_t{kMin} - 1;
    const auto above = int64_t{kMax} + 1;
    EXPECT_EQ(values_of({below, kMin, -1, 0, kMax, above}),
              (std::vector<T>{kMin, -1, 0, kMax}));
    EXPECT_EQ(values_of({kMin, kMax}), (std::vector<T>{kMin, kMax}));
    EXPECT_TRUE(values_of({}).empty());
    EXPECT_TRUE(values_of({below}).empty());
    EXPECT_TRUE(values_of({above}).empty());
    EXPECT_TRUE(values_of({below, above}).empty());
    // A set that fits is not copied.
    const auto fits = parse({kMin, kMax});
    EXPECT_EQ(expr::ValueSetExpr(column, fits).values_, fits);
}

TEST_F(ValueSetExprTest, ChoosesBetweenIndexAndRowProbe) {
    const auto set_of = [&](size_t count) {
        return Set(str_, DistinctStrings(count));
    };
    const auto uses_index = [&](const segcore::SegmentSealed& segment,
                                size_t count) {
        return UsesIndex(segment, set_of(count));
    };
    const auto raw_in_memory = [&](const segcore::SegmentSealed& segment) {
        const int64_t rows[] = {0, kRows - 1};
        return segment.GetDataScanResources(str_.field)
            .first->CellsLoaded(rows, 2);
    };

    // With the raw column in memory only a sorted index is worth using, and
    // only for a quarter as many values as there are rows.
    for (const std::string family :
         {"sort", kBlockedSort, "bitmap", "marisa", "inverted"}) {
        SCOPED_TRACE(family);
        auto segment = Sealed(str_, true);
        EXPECT_FALSE(uses_index(*segment, 1));
        Eval(segment.get(), set_of(1));
        ASSERT_TRUE(raw_in_memory(*segment));
        LoadIndex(segment.get(), str_, family);
        EXPECT_EQ(uses_index(*segment, kRows / 4), family.starts_with("sort"));
        EXPECT_FALSE(uses_index(*segment, kRows / 4 + 1));
    }

    // These indexes hold the values, so the loader may leave the raw column out
    // of memory, and no evaluation may read it in.
    for (const std::string family : {"sort", kBlockedSort, "marisa"}) {
        SCOPED_TRACE(family);
        auto segment = Sealed(str_, true);
        LoadIndex(segment.get(), str_, family);
        ASSERT_FALSE(raw_in_memory(*segment));
        EXPECT_TRUE(uses_index(*segment, kRows + 1));
        exec::OffsetVector offsets = {1, kRows - 1};
        Eval(segment.get(), set_of(kRows + 1));
        Eval(segment.get(), set_of(kRows + 1), &offsets);
        EXPECT_FALSE(raw_in_memory(*segment));
    }

    // Looking values up in these is slow. So the raw column stays out of memory
    // for a small set only.
    for (const std::string family : {"bitmap", "inverted"}) {
        SCOPED_TRACE(family);
        auto segment = Sealed(str_, true);
        LoadIndex(segment.get(), str_, family);
        ASSERT_FALSE(raw_in_memory(*segment));
        EXPECT_TRUE(uses_index(*segment, kRows / 32));
        Eval(segment.get(), set_of(kRows / 32));
        EXPECT_FALSE(raw_in_memory(*segment));
        EXPECT_FALSE(uses_index(*segment, kRows / 32 + 1));
        Eval(segment.get(), set_of(kRows / 32 + 1));
        EXPECT_TRUE(raw_in_memory(*segment));
        EXPECT_FALSE(uses_index(*segment, 1));
    }

    // Without a raw column any index has to do.
    for (const std::string family :
         {"sort", kBlockedSort, "bitmap", "marisa", "inverted"}) {
        SCOPED_TRACE(family);
        auto segment = Sealed(str_, false);
        LoadIndex(segment.get(), str_, family);
        EXPECT_TRUE(uses_index(*segment, kRows + 1));
    }
}

// The hash table of a set pays off for one row in 32 values.
TEST_F(ValueSetExprTest, BuildsHashTableForEnoughRows) {
    const auto segment = Growing();
    // Whether evaluating makes a set for so many rows build its table.
    const auto builds = [&](int64_t rows, auto evaluate) {
        std::vector<int64_t> values(rows * 32);
        std::iota(values.begin(), values.end(), i64_.values[kRows / 2]);
        const auto set = Set(i64_, values);
        evaluate(set);
        return std::static_pointer_cast<const expr::ValueSetExpr>(set)
                   ->values_->Int64Hash(0) != nullptr;
    };
    const auto scan = [&](const auto& set) { Eval(segment.get(), set); };
    EXPECT_TRUE(builds(kRows, scan));
    EXPECT_FALSE(builds(kRows + 1, scan));
    // The second scan has a table. It finds what the first one has found without.
    EXPECT_TRUE(builds(kRows * 2, [&](const auto& set) {
        const auto searched = Eval(segment.get(), set);
        EXPECT_FALSE(searched.hits.none());
        EXPECT_LT(searched.hits.count(), searched.valid.count());
        ExpectSame(Eval(segment.get(), set), searched);
    }));

    // The first batch knows how many more there are.
    EXPECT_TRUE(builds(kRows, [&](const auto& set) {
        exec::QueryContext query(
            DEAFULT_QUERY_ID, segment.get(), kRows, MAX_TIMESTAMP);
        query.set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext context(&query);
        exec::EvalCtx eval_context(&context);
        VectorPtr batch;
        exec::CompileExpressions({set}, &context, {}, false)[0]->Eval(
            eval_context, batch);
        EXPECT_LT(batch->size(), kRows / 2);
    }));

    // Given rows and rows that another condition has left are all that count.
    exec::OffsetVector offsets(100);
    std::iota(offsets.begin(), offsets.end(), 0);
    const auto given = [&](const auto& set) {
        Eval(segment.get(), set, &offsets);
    };
    EXPECT_TRUE(builds(100, given));
    EXPECT_FALSE(builds(101, given));
    EXPECT_FALSE(builds(kRows / 2, [&](const auto& set) {
        Eval(segment.get(),
             FirstRows(expr::LogicalBinaryExpr::OpType::And, set, 100));
    }));
}

// The loader keeps a user index on such a primary key cold, because the raw
// column is always there. See SortedInt64PkValueLookupTest.
TEST_F(ValueSetExprTest, LeavesColdPrimaryKeyIndexAlone) {
    auto segment =
        segcore::CreateSealedSegment(schema_,
                                     empty_index_meta,
                                     -1,
                                     segcore::SegcoreConfig::default_config(),
                                     /*is_sorted_by_pk=*/true);
    LoadGeneratedDataIntoSegment(*data_, segment.get());
    LoadColdSortIndex(segment.get(), pk_);

    const auto result =
        Eval(segment.get(), Set(pk_, std::vector{pk_.values[5]}));
    EXPECT_GT(result.hits.count(), 0);
    EXPECT_TRUE(result.hits[5]);
}

// Cached results are found by the text of the expression, which is the same for
// two sets of the same size.
TEST_F(ValueSetExprTest, IsNotCached) {
    const auto segment = Sealed(i64_, true);
    exec::QueryContext query(
        DEAFULT_QUERY_ID, segment.get(), kRows, MAX_TIMESTAMP);
    exec::ExecContext context(&query);
    const auto set = Set(i64_, std::vector<int64_t>{1});
    const auto compiled =
        exec::CompileExpressions({set, Not(set)}, &context, {}, false);
    ASSERT_EQ(compiled.size(), 2);
    EXPECT_FALSE(compiled[0]->IsCacheable());
    EXPECT_FALSE(compiled[1]->IsCacheable());
}

TEST_F(ValueSetExprTest, ParsesFromPlan) {
    const auto flag = schema_->AddDebugField("flag", DataType::BOOL);
    const auto parse = [&](FieldId field, DataType type, std::string blob) {
        proto::plan::Expr expr;
        auto* set = expr.mutable_value_set_expr();
        set->mutable_column_info()->set_field_id(field.get());
        set->mutable_column_info()->set_data_type(
            static_cast<proto::schema::DataType>(type));
        set->set_value_blob(std::move(blob));
        return query::ProtoParser(schema_).ParseExprs(expr);
    };
    const auto ints = Encode<int64_t>({5, 3, 5});
    const auto strs = Encode<std::string>({"secret-b", "secret-a"});
    auto parsed = parse(str_.field, DataType::VARCHAR, strs);
    auto set = std::dynamic_pointer_cast<const expr::ValueSetExpr>(parsed);
    ASSERT_NE(set, nullptr);
    EXPECT_EQ(set->values_->size(), 2);
    EXPECT_NE(set->ToString().find("Values: 2"), std::string::npos);
    EXPECT_EQ(set->ToString().find("secret"), std::string::npos);
    EXPECT_NO_THROW(parse(i8_.field, DataType::INT8, ints));

    // The proxy has checked the types, so a mismatch is a server fault.
    const auto rejects = [&](FieldId field, DataType type, std::string blob) {
        try {
            parse(field, type, std::move(blob));
        } catch (const SegcoreError& error) {
            return error.get_error_code() == ErrorCode::UnexpectedError;
        }
        return false;
    };
    EXPECT_TRUE(rejects(str_.field, DataType::VARCHAR, ints));
    EXPECT_TRUE(rejects(i64_.field, DataType::INT64, strs));
    EXPECT_TRUE(rejects(flag, DataType::BOOL, ints));
}

// A set can be a hundred megabytes, so a plan takes it over without a copy.
TEST_F(ValueSetExprTest, PlanTakesOverTheBlob) {
    auto plan = std::make_unique<proto::plan::PlanNode>();
    auto* set =
        plan->mutable_query()->mutable_predicates()->mutable_value_set_expr();
    set->mutable_column_info()->set_field_id(str_.field.get());
    set->mutable_column_info()->set_data_type(proto::schema::VarChar);
    set->set_value_blob(Encode<std::string>({"value"}));
    const auto* value = set->value_blob().data() + 32;
    auto parsed =
        query::ProtoParser(schema_).CreateRetrievePlan(std::move(plan));

    auto node = parsed->plan_node_->plannodes_;
    std::shared_ptr<const plan::FilterBitsNode> filter;
    while (!(filter =
                 std::dynamic_pointer_cast<const plan::FilterBitsNode>(node))) {
        ASSERT_FALSE(node->sources().empty());
        node = node->sources()[0];
    }
    auto expr =
        std::dynamic_pointer_cast<const expr::ValueSetExpr>(filter->filter());
    ASSERT_NE(expr, nullptr);
    EXPECT_EQ(expr->values_->strings()[0].data(), value);
}

// Whether a filter pins a partition key to one value decides how the vector
// index searches.
TEST_F(ValueSetExprTest, ReportsOneValueOrSeveral) {
    for (const auto& values :
         std::vector<std::vector<int64_t>>{{}, {7}, {7, 8}, {7, 8, 9}}) {
        for (const auto& expr :
             {Set(i64_, values), Set(str_, DistinctStrings(values.size()))}) {
            expr::ExprInfo info;
            expr->GatherInfo(info);
            ASSERT_EQ(info.field_id_to_values.size(), 1);
            EXPECT_EQ(info.field_id_to_values.begin()->second.size(),
                      std::min<size_t>(values.size(), 2));
        }
    }
}

// Plans are logged, and the values are user data.
TEST_F(ValueSetExprTest, PlanDebugStringElidesValues) {
    proto::plan::PlanNode plan;
    auto* set =
        plan.mutable_query()->mutable_predicates()->mutable_value_set_expr();
    set->mutable_column_info()->set_field_id(str_.field.get());
    set->set_value_blob(Encode<std::string>({"secret"}));
    const auto text = query::PlanProtoDebugString(plan);
    EXPECT_EQ(text.find("secret"), std::string::npos) << text;
    EXPECT_NE(text.find("bytes elided"), std::string::npos) << text;
}

}  // namespace
}  // namespace milvus
