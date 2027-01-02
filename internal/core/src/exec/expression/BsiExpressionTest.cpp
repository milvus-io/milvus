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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "exec/QueryContext.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "expr/ITypeExpr.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"

// Filters on a sealed segment whose integer field carries a "BSI" index. The
// index is built, serialized and loaded through the production adapter,
// builder and packed loader (ExprIndexIntegrationTestUtils.h). Every leaf
// filter must select the index, and every filter must return the rows a scan
// of the same data returns.

using namespace milvus;

namespace {

constexpr size_t kRows = 300;

template <typename T>
struct IntColumn {
    std::vector<T> values;
    // Empty for a non-nullable column.
    std::vector<bool> valid;

    bool
    Nullable() const {
        return !valid.empty();
    }

    bool
    IsValid(size_t row) const {
        return valid.empty() || valid[row];
    }
};

// Values spread over the whole type, with the type's minimum and maximum, and
// the values next to them, present on valid rows. Every seventh row of a
// nullable column is NULL.
template <typename T>
IntColumn<T>
MakeColumn(bool nullable) {
    constexpr T lowest = std::numeric_limits<T>::min();
    constexpr T highest = std::numeric_limits<T>::max();
    IntColumn<T> column;
    std::mt19937_64 rng(53833);
    std::uniform_int_distribution<int64_t> any(lowest, highest);
    std::uniform_int_distribution<int64_t> small(-3, 3);
    column.values.reserve(kRows);
    for (size_t row = 0; row < kRows; ++row) {
        column.values.push_back(
            static_cast<T>(row % 2 == 0 ? any(rng) : small(rng)));
    }
    column.values[1] = lowest;
    column.values[2] = highest;
    column.values[64] = static_cast<T>(lowest + 1);
    column.values[65] = static_cast<T>(highest - 1);
    column.values[kRows - 1] = lowest;
    if (nullable) {
        column.valid.assign(kRows, true);
        for (size_t row = 0; row < kRows; row += 7) {
            column.valid[row] = false;
        }
    }
    return column;
}

template <typename T>
FieldDataPtr
MakeChunk(const IntColumn<T>& column, size_t begin, size_t end) {
    const size_t rows = end - begin;
    auto field = std::make_shared<FieldData<T>>(index::CppDataType<T>(),
                                                column.Nullable());
    if (!column.Nullable()) {
        field->FillFieldData(column.values.data() + begin, rows);
        return field;
    }
    std::vector<uint8_t> validity((rows + 7) / 8, 0);
    for (size_t i = 0; i < rows; ++i) {
        if (column.valid[begin + i]) {
            validity[i / 8] |= static_cast<uint8_t>(1U << (i % 8));
        }
    }
    field->FillFieldData(
        column.values.data() + begin, validity.data(), rows, 0);
    return field;
}

struct SealedIntSegment {
    SchemaPtr schema;
    FieldId field_id;
    // Declared before the segment: see RawFieldFiles.
    std::unique_ptr<test::expr_index::RawFieldFiles> raw_files;
    segcore::SegmentSealedUPtr segment;
};

// Loads the column as two chunks of raw data and, if asked, a BSI index over
// both.
template <typename T>
SealedIntSegment
LoadSealed(const IntColumn<T>& column, bool with_index) {
    const DataType type = index::CppDataType<T>();
    SealedIntSegment out;
    out.raw_files = std::make_unique<test::expr_index::RawFieldFiles>();
    out.schema = std::make_shared<Schema>();
    out.field_id = out.schema->AddDebugField("value", type, column.Nullable());
    out.segment = segcore::CreateSealedSegment(out.schema);
    const std::vector<FieldDataPtr> chunks{MakeChunk(column, 0, 170),
                                           MakeChunk(column, 170, kRows)};
    out.segment->LoadFieldData(out.raw_files->Prepare(out.field_id, chunks));
    if (with_index) {
        auto opened = test::expr_index::BuildIndex(
            out.field_id, type, index::BSI_INDEX_TYPE, chunks);
        EXPECT_EQ(opened.family, index::families::kBsi);
        test::expr_index::InstallIndex(
            *out.segment, out.field_id, type, std::move(opened));
    }
    return out;
}

BitsetType
Execute(const expr::TypedExprPtr& filter, const SealedIntSegment& sealed) {
    auto node =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, filter);
    return query::ExecuteQueryExpr(
        node, sealed.segment.get(), kRows, MAX_TIMESTAMP);
}

// Whether the compiled filter evaluates through a scalar index.
bool
UsesScalarIndex(const expr::TypedExprPtr& filter,
                const SealedIntSegment& sealed) {
    auto query_context = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, sealed.segment.get(), kRows, MAX_TIMESTAMP);
    exec::ExecContext exec_context(query_context.get());
    auto compiled =
        exec::CompileExpressions({filter}, &exec_context, {}, false);
    auto* segment_expr = dynamic_cast<exec::SegmentExpr*>(compiled[0].get());
    return segment_expr != nullptr && segment_expr->UseIndexCursor();
}

proto::plan::GenericValue
Literal(int64_t value) {
    proto::plan::GenericValue literal;
    literal.set_int64_val(value);
    return literal;
}

template <typename T>
class BsiExpressionTest : public ::testing::Test {
 protected:
    // Builds a filter over the given column of a segment.
    using MakeFilter =
        std::function<expr::TypedExprPtr(const expr::ColumnInfo&)>;

    // `matches` is the predicate on a non-NULL value; a NULL row is never
    // selected. A leaf filter must run on the index.
    void
    Check(const MakeFilter& make_filter,
          const std::function<bool(int64_t)>& matches,
          const std::string& what,
          bool is_leaf = true) {
        SCOPED_TRACE(what);
        const auto on_index = make_filter(Column(indexed_));
        const auto on_scan = make_filter(Column(scanned_));
        if (is_leaf) {
            EXPECT_TRUE(UsesScalarIndex(on_index, indexed_));
            EXPECT_FALSE(UsesScalarIndex(on_scan, scanned_));
        }
        const auto from_index = Execute(on_index, indexed_);
        const auto from_scan = Execute(on_scan, scanned_);
        ASSERT_EQ(from_index.size(), kRows);
        ASSERT_EQ(from_scan.size(), kRows);
        for (size_t row = 0; row < kRows; ++row) {
            const bool expected =
                column_.IsValid(row) && matches(column_.values[row]);
            EXPECT_EQ(from_scan[row], expected) << "scan, row " << row;
            EXPECT_EQ(from_index[row], expected) << "index, row " << row;
        }
    }

    void
    CheckNullTests() {
        for (const auto* sealed : {&indexed_, &scanned_}) {
            SCOPED_TRACE(sealed == &indexed_ ? "index" : "scan");
            const auto is_null = std::make_shared<expr::NullExpr>(
                Column(*sealed), proto::plan::NullExpr_NullOp_IsNull);
            const auto is_not_null = std::make_shared<expr::NullExpr>(
                Column(*sealed), proto::plan::NullExpr_NullOp_IsNotNull);
            // Non-nullable IS NULL / IS NOT NULL constant-folds without pinning
            // any scalar index; nullable columns still evaluate through BSI.
            const bool expect_index = sealed == &indexed_ && column_.Nullable();
            EXPECT_EQ(UsesScalarIndex(is_null, *sealed), expect_index);
            EXPECT_EQ(UsesScalarIndex(is_not_null, *sealed), expect_index);
            const auto null_rows = Execute(is_null, *sealed);
            const auto valid_rows = Execute(is_not_null, *sealed);
            ASSERT_EQ(null_rows.size(), kRows);
            ASSERT_EQ(valid_rows.size(), kRows);
            for (size_t row = 0; row < kRows; ++row) {
                EXPECT_EQ(null_rows[row], !column_.IsValid(row))
                    << "row " << row;
                EXPECT_EQ(valid_rows[row], column_.IsValid(row))
                    << "row " << row;
            }
        }
    }

    void
    CheckAllFilters() {
        constexpr int64_t lowest = std::numeric_limits<T>::min();
        constexpr int64_t highest = std::numeric_limits<T>::max();
        // Values of the type. The types narrower than INT64 are also compared
        // with literals outside the type, here and in the ranges and key sets
        // below.
        std::vector<int64_t> literals{
            lowest, lowest + 1, -3, -1, 0, 1, 2, highest - 1, highest};
        literals.push_back(column_.values[10]);
        literals.push_back(column_.values[128]);
        if constexpr (sizeof(T) < sizeof(int64_t)) {
            literals.push_back(lowest - 1);
            literals.push_back(highest + 1);
            literals.push_back(std::numeric_limits<int64_t>::min());
            literals.push_back(std::numeric_limits<int64_t>::max());
        }

        using proto::plan::OpType;
        for (const int64_t x : literals) {
            const auto at = " " + std::to_string(x);
            const auto unary = [x](OpType op) -> MakeFilter {
                return [x, op](const expr::ColumnInfo& column) {
                    return std::make_shared<expr::UnaryRangeFilterExpr>(
                        column, op, Literal(x));
                };
            };
            Check(
                unary(OpType::Equal),
                [x](int64_t v) { return v == x; },
                "==" + at);
            Check(
                unary(OpType::NotEqual),
                [x](int64_t v) { return v != x; },
                "!=" + at);
            Check(
                unary(OpType::LessThan),
                [x](int64_t v) { return v < x; },
                "<" + at);
            Check(
                unary(OpType::LessEqual),
                [x](int64_t v) { return v <= x; },
                "<=" + at);
            Check(
                unary(OpType::GreaterThan),
                [x](int64_t v) { return v > x; },
                ">" + at);
            Check(
                unary(OpType::GreaterEqual),
                [x](int64_t v) { return v >= x; },
                ">=" + at);
        }

        std::vector<std::pair<int64_t, int64_t>> ranges{
            {lowest, highest},
            {lowest, 0},
            {0, highest},
            {-3, 3},
            {lowest + 1, highest - 1},
            {1, 1},
        };
        if constexpr (sizeof(T) < sizeof(int64_t)) {
            ranges.emplace_back(lowest - 1, highest + 1);
            ranges.emplace_back(lowest - 1, 0);
            ranges.emplace_back(0, highest + 1);
            ranges.emplace_back(highest + 1, highest + 10);
            ranges.emplace_back(lowest - 10, lowest - 1);
        }
        for (const auto& range : ranges) {
            const int64_t lo = range.first;
            const int64_t hi = range.second;
            for (const bool lo_inc : {false, true}) {
                for (const bool hi_inc : {false, true}) {
                    const MakeFilter binary = [=](const expr::ColumnInfo&
                                                      column) {
                        return std::make_shared<expr::BinaryRangeFilterExpr>(
                            column, Literal(lo), Literal(hi), lo_inc, hi_inc);
                    };
                    Check(
                        binary,
                        [=](int64_t v) {
                            return (lo_inc ? v >= lo : v > lo) &&
                                   (hi_inc ? v <= hi : v < hi);
                        },
                        std::string(lo_inc ? "[" : "(") + std::to_string(lo) +
                            ", " + std::to_string(hi) + (hi_inc ? "]" : ")"));
                }
            }
        }

        std::vector<std::vector<int64_t>> key_sets{
            {0},
            {lowest, highest},
            {-3, -2, -1, 0, 1, 2, 3},
            {lowest, lowest + 1, 0, column_.values[10], highest - 1, highest},
        };
        if constexpr (sizeof(T) < sizeof(int64_t)) {
            key_sets.push_back({lowest - 1, lowest, highest, highest + 1});
            key_sets.push_back({lowest - 1, highest + 1});
        }
        for (const auto& keys : key_sets) {
            std::vector<proto::plan::GenericValue> terms;
            for (const int64_t key : keys) {
                terms.push_back(Literal(key));
            }
            const auto contains = [keys](int64_t v) {
                return std::find(keys.begin(), keys.end(), v) != keys.end();
            };
            const MakeFilter in = [terms](const expr::ColumnInfo& column) {
                return std::make_shared<expr::TermFilterExpr>(column, terms);
            };
            const auto what = "in a set of " + std::to_string(keys.size());
            Check(in, contains, what);
            // `not in` is the logical negation of the `in` leaf checked
            // above, so only its result is compared.
            const MakeFilter not_in = [in](const expr::ColumnInfo& column) {
                return std::make_shared<expr::LogicalUnaryExpr>(
                    expr::LogicalUnaryExpr::OpType::LogicalNot, in(column));
            };
            Check(
                not_in,
                [contains](int64_t v) { return !contains(v); },
                "not " + what,
                false);
        }

        CheckNullTests();
    }

    void
    Load(bool nullable) {
        column_ = MakeColumn<T>(nullable);
        indexed_ = LoadSealed(column_, true);
        scanned_ = LoadSealed(column_, false);
    }

    expr::ColumnInfo
    Column(const SealedIntSegment& sealed) const {
        return expr::ColumnInfo(
            sealed.field_id, index::CppDataType<T>(), {}, column_.Nullable());
    }

    IntColumn<T> column_;
    SealedIntSegment indexed_;
    SealedIntSegment scanned_;
};

using BsiTypes = ::testing::Types<int8_t, int16_t, int32_t, int64_t>;
TYPED_TEST_SUITE(BsiExpressionTest, BsiTypes);

TYPED_TEST(BsiExpressionTest, FiltersMatchAScan) {
    this->Load(false);
    this->CheckAllFilters();
}

TYPED_TEST(BsiExpressionTest, FiltersMatchAScanWithNullRows) {
    this->Load(true);
    this->CheckAllFilters();
}

}  // namespace
