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

#include <boost/format.hpp>
#include <boost/optional/optional.hpp>
#include <folly/FBVector.h>
#include <stddef.h>
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <ostream>
#include <set>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "ExprTestBase.h"
#include "NamedType/named_type_impl.hpp"
#include "bitset/bitset.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/Task.h"
#include "exec/expression/BinaryArithOpEvalRangeExpr.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "expr/ITypeExpr.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/dataset.h"
#include "pb/plan.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "test_utils/CountingScalarReader.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/index_test_utils.h"
#include "test_utils/storage_test_utils.h"

EXPR_TEST_INSTANTIATE();

TEST_P(ExprTest, TestJsonBigIntModulo) {
    // test (bigint mod 10 == 0)
    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(int64_fid);

    auto seg = CreateSealedSegment(schema);
    size_t N = 1000;
    auto insert_data = std::make_unique<InsertRecordProto>();
    {
        // insert pk fid
        auto field_meta = schema->operator[](int64_fid);
        std::vector<int64_t> data(N);
        for (int i = 0; i < N; i++) {
            data[i] = i;
        }
        InsertCol(insert_data.get(), data, field_meta, false);
    }

    BitsetType expect(N, false);
    {
        auto field_meta = schema->operator[](json_fid);
        std::vector<std::string> data(N);

        auto start = 1ULL << 54;
        for (int i = 0; i < N; i++) {
            data[i] = R"({"meta":)" + std::to_string(start + i) + "}";
            if ((start + i) % 10 == 0) {
                expect.set(i);
            }
        }
        InsertCol(insert_data.get(), data, field_meta, false);
    }

    GeneratedData raw_data;
    raw_data.schema_ = schema;
    raw_data.raw_ = insert_data.release();
    raw_data.raw_->set_num_rows(N);
    for (int i = 0; i < N; ++i) {
        raw_data.row_ids_.push_back(i);
        raw_data.timestamps_.push_back(i);
    }

    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);

    query::ExecPlanNodeVisitor visitor(*seg, MAX_TIMESTAMP);

    proto::plan::GenericValue val1;
    val1.set_int64_val(10);
    proto::plan::GenericValue val2;
    val2.set_int64_val(0);
    auto expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"meta"}),
        proto::plan::OpType::Equal,
        proto::plan::ArithOpType::Mod,
        val2,
        val1);

    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    EXPECT_EQ(final.size(), expect.size())
        << "final size: " << final.size() << " expect size: " << expect.size();
    for (auto i = 0; i < final.size(); i++) {
        EXPECT_EQ(final[i], expect[i])
            << "i: " << i << " final: " << final[i] << " expect: " << expect[i];
    }
}

TEST_P(ExprTest, TestMultipleEqualitiesOrOptimization) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->AddDebugField("bool", DataType::BOOL);
    schema->AddDebugField("bool1", DataType::BOOL);
    schema->AddDebugField("int8", DataType::INT8);
    schema->AddDebugField("int81", DataType::INT8);
    schema->AddDebugField("int16", DataType::INT16);
    schema->AddDebugField("int161", DataType::INT16);
    schema->AddDebugField("int32", DataType::INT32);
    schema->AddDebugField("int321", DataType::INT32);
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
    schema->AddDebugField("int641", DataType::INT64);
    schema->AddDebugField("float", DataType::FLOAT);
    schema->AddDebugField("float1", DataType::FLOAT);
    schema->AddDebugField("double", DataType::DOUBLE);
    schema->AddDebugField("double1", DataType::DOUBLE);
    schema->AddDebugField("string1", DataType::VARCHAR);
    schema->AddDebugField("string2", DataType::VARCHAR);
    schema->AddDebugField("json", DataType::JSON, false);
    schema->AddDebugField("str_array", DataType::ARRAY, DataType::VARCHAR);
    schema->set_primary_field_id(pk);

    auto seg = CreateSealedSegment(schema);
    size_t N = 1000;
    auto raw_data = DataGen(schema, N);
    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);

    query::ExecPlanNodeVisitor visitor(*seg, MAX_TIMESTAMP);

    auto build_expr = [&](int index) -> expr::TypedExprPtr {
        switch (index) {
            case 0: {
                proto::plan::GenericValue val1;
                val1.set_int64_val(100);
                auto expr1 = std::make_shared<expr::UnaryRangeFilterExpr>(
                    expr::ColumnInfo(int64_fid, DataType::INT64),
                    proto::plan::OpType::Equal,
                    val1);
                proto::plan::GenericValue val2;
                val2.set_int64_val(200);
                auto expr2 = std::make_shared<expr::UnaryRangeFilterExpr>(
                    expr::ColumnInfo(int64_fid, DataType::INT64),
                    proto::plan::OpType::Equal,
                    val2);
                auto expr3 = std::make_shared<expr::LogicalBinaryExpr>(
                    expr::LogicalBinaryExpr::OpType::Or, expr1, expr2);
                proto::plan::GenericValue val3;
                val3.set_int64_val(300);
                auto expr4 = std::make_shared<expr::UnaryRangeFilterExpr>(
                    expr::ColumnInfo(int64_fid, DataType::INT64),
                    proto::plan::OpType::Equal,
                    val3);
                return std::make_shared<expr::LogicalBinaryExpr>(
                    expr::LogicalBinaryExpr::OpType::Or, expr3, expr4);
            };
            default:
                ThrowInfo(ErrorCode::UnexpectedError, "not implement");
        }
    };

    auto expr = build_expr(0);
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    auto final1 = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    auto prev_optimize_expr_enabled = OPTIMIZE_EXPR_ENABLED.load();
    OPTIMIZE_EXPR_ENABLED.store(false);
    auto final2 = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    EXPECT_EQ(final1.size(), final2.size());
    for (auto i = 0; i < final1.size(); i++) {
        EXPECT_EQ(final1[i], final2[i]);
    }
    OPTIMIZE_EXPR_ENABLED.store(prev_optimize_expr_enabled,
                                std::memory_order_release);
}

TEST(Expr, TestNotPreservesNulls) {
    auto schema = std::make_shared<Schema>();
    auto int8_fid = schema->AddDebugField("int8", DataType::INT8, true);
    schema->AddDebugField("int81", DataType::INT8);
    auto int16_fid = schema->AddDebugField("int16", DataType::INT16, true);
    schema->AddDebugField("int161", DataType::INT16);
    auto int32_fid = schema->AddDebugField("int32", DataType::INT32, true);
    schema->AddDebugField("int321", DataType::INT32);
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64, true);
    schema->AddDebugField("int641", DataType::INT64);
    auto str1_fid = schema->AddDebugField("string1", DataType::VARCHAR);
    auto str2_fid = schema->AddDebugField("string2", DataType::VARCHAR, true);
    auto float_fid = schema->AddDebugField("float", DataType::FLOAT, true);
    auto double_fid = schema->AddDebugField("double", DataType::DOUBLE, true);
    schema->set_primary_field_id(str1_fid);

    std::map<DataType, FieldId> fids = {{DataType::INT8, int8_fid},
                                        {DataType::INT16, int16_fid},
                                        {DataType::INT32, int32_fid},
                                        {DataType::INT64, int64_fid},
                                        {DataType::VARCHAR, str2_fid},
                                        {DataType::FLOAT, float_fid},
                                        {DataType::DOUBLE, double_fid}};

    auto seg = CreateSealedSegment(schema);
    FixedVector<bool> valid_data_i8;
    FixedVector<bool> valid_data_i16;
    FixedVector<bool> valid_data_i32;
    FixedVector<bool> valid_data_i64;
    FixedVector<bool> valid_data_str;
    FixedVector<bool> valid_data_float;
    FixedVector<bool> valid_data_double;
    int N = 1000;
    test::ExprBatchSizeGuard batch_guard(N);
    auto raw_data = DataGen(schema, N);
    valid_data_i8 = raw_data.get_col_valid(int8_fid);
    valid_data_i16 = raw_data.get_col_valid(int16_fid);
    valid_data_i32 = raw_data.get_col_valid(int32_fid);
    valid_data_i64 = raw_data.get_col_valid(int64_fid);
    valid_data_str = raw_data.get_col_valid(str2_fid);
    valid_data_float = raw_data.get_col_valid(float_fid);
    valid_data_double = raw_data.get_col_valid(double_fid);

    // load field data
    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);

    enum ExprType {
        UnaryRangeExpr = 0,
        TermExprImpl = 1,
        CompareExpr = 2,
        LogicalUnaryExpr = 3,
        BinaryRangeExpr = 4,
        LogicalBinaryExpr = 5,
        BinaryArithOpEvalRangeExpr = 6,
    };

    auto build_unary_range_expr = [&](DataType data_type,
                                      int64_t value) -> expr::TypedExprPtr {
        if (IsIntegerDataType(data_type)) {
            proto::plan::GenericValue val;
            val.set_int64_val(value);
            return std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                proto::plan::OpType::LessThan,
                val,
                std::vector<proto::plan::GenericValue>{});
        } else if (IsFloatDataType(data_type)) {
            proto::plan::GenericValue val;
            val.set_float_val(float(value));
            return std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                proto::plan::OpType::LessThan,
                val,
                std::vector<proto::plan::GenericValue>{});
        } else if (IsStringDataType(data_type)) {
            proto::plan::GenericValue val;
            val.set_string_val(std::to_string(value));
            return std::make_shared<expr::UnaryRangeFilterExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                proto::plan::OpType::LessThan,
                val,
                std::vector<proto::plan::GenericValue>{});
        } else {
            throw std::runtime_error("not supported type");
        }
    };

    auto build_binary_range_expr = [&](DataType data_type,
                                       int64_t low,
                                       int64_t high) -> expr::TypedExprPtr {
        if (IsIntegerDataType(data_type)) {
            proto::plan::GenericValue val1;
            val1.set_int64_val(low);
            proto::plan::GenericValue val2;
            val2.set_int64_val(high);
            return std::make_shared<expr::BinaryRangeFilterExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                val1,
                val2,
                true,
                true);
        } else if (IsFloatDataType(data_type)) {
            proto::plan::GenericValue val1;
            val1.set_float_val(float(low));
            proto::plan::GenericValue val2;
            val2.set_float_val(float(high));
            return std::make_shared<expr::BinaryRangeFilterExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                val1,
                val2,
                true,
                true);
        } else if (IsStringDataType(data_type)) {
            proto::plan::GenericValue val1;
            val1.set_string_val(std::to_string(low));
            proto::plan::GenericValue val2;
            val2.set_string_val(std::to_string(low));
            return std::make_shared<expr::BinaryRangeFilterExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                val1,
                val2,
                true,
                true);
        } else {
            throw std::runtime_error("not supported type");
        }
    };

    auto build_compare_expr = [&](DataType data_type) -> expr::TypedExprPtr {
        if (IsIntegerDataType(data_type) || IsFloatDataType(data_type) ||
            IsStringDataType(data_type)) {
            return std::make_shared<expr::CompareExpr>(
                fids[data_type],
                fids[data_type],
                data_type,
                data_type,
                proto::plan::OpType::LessThan);
        } else {
            throw std::runtime_error("not supported type");
        }
    };

    auto build_logical_binary_expr =
        [&](DataType data_type) -> expr::TypedExprPtr {
        auto child1_expr = build_unary_range_expr(data_type, 10);
        auto child2_expr = build_unary_range_expr(data_type, 10);
        return std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, child1_expr, child2_expr);
    };

    auto build_multi_logical_binary_expr =
        [&](DataType data_type) -> expr::TypedExprPtr {
        auto child1_expr = build_unary_range_expr(data_type, 100);
        auto child2_expr = build_unary_range_expr(data_type, 100);
        auto child3_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, child1_expr, child2_expr);
        auto child4_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, child1_expr, child2_expr);
        auto child5_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, child3_expr, child4_expr);
        auto child6_expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, child3_expr, child4_expr);
        return std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, child5_expr, child6_expr);
    };

    auto build_arith_op_expr = [&](DataType data_type,
                                   int64_t right_val,
                                   int64_t val) -> expr::TypedExprPtr {
        if (IsIntegerDataType(data_type)) {
            proto::plan::GenericValue val1;
            val1.set_int64_val(right_val);
            proto::plan::GenericValue val2;
            val2.set_int64_val(val);
            return std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                proto::plan::OpType::Equal,
                proto::plan::ArithOpType::Add,
                val1,
                val2);
        } else if (IsFloatDataType(data_type)) {
            proto::plan::GenericValue val1;
            val1.set_float_val(float(right_val));
            proto::plan::GenericValue val2;
            val2.set_float_val(float(val));
            return std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
                expr::ColumnInfo(fids[data_type], data_type),
                proto::plan::OpType::Equal,
                proto::plan::ArithOpType::Add,
                val1,
                val2);
        } else {
            throw std::runtime_error("not supported type");
        }
    };

    auto build_logical_unary_expr =
        [&](DataType data_type) -> expr::TypedExprPtr {
        auto child_expr = build_unary_range_expr(data_type, 10);
        return std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, child_expr);
    };

    auto test_ans = [=, &seg](expr::TypedExprPtr expr,
                              FixedVector<bool> valid_data) {
        query::ExecPlanNodeVisitor visitor(*seg, MAX_TIMESTAMP);
        BitsetType final;
        auto positive_plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto positive = milvus::test::gen_filter_res(
            positive_plan.get(), seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(positive->size(), N);
        BitsetTypeView positive_bits(positive->GetRawData(), N);
        auto negated = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, expr);
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           negated);
        final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        offsets.reserve(N / 2);
        for (auto i = 0; i < N; ++i) {
            if (i % 2 == 0) {
                offsets.emplace_back(i);
            }
        }
        auto col_vec = milvus::test::gen_filter_res(
            plan.get(), seg.get(), N, MAX_TIMESTAMP, &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        ASSERT_EQ(view.size(), N / 2);
        BitsetTypeView offset_validity(col_vec->GetValidRawData(),
                                       col_vec->size());
        for (int i = 0; i < N; i++) {
            const bool expected = valid_data[i] && !positive_bits[i];
            EXPECT_EQ(final[i], expected) << i;
            if (i % 2 == 0) {
                EXPECT_EQ(view[i / 2], expected) << i;
                EXPECT_EQ(offset_validity[i / 2], valid_data[i]) << i;
            }
        }
    };

    auto expr = build_unary_range_expr(DataType::INT8, 10);
    test_ans(expr, valid_data_i8);
    expr = build_unary_range_expr(DataType::INT16, 10);
    test_ans(expr, valid_data_i16);
    expr = build_unary_range_expr(DataType::INT32, 10);
    test_ans(expr, valid_data_i32);
    expr = build_unary_range_expr(DataType::INT64, 10);
    test_ans(expr, valid_data_i64);
    expr = build_unary_range_expr(DataType::FLOAT, 10);
    test_ans(expr, valid_data_float);
    expr = build_unary_range_expr(DataType::DOUBLE, 10);
    test_ans(expr, valid_data_double);
    expr = build_unary_range_expr(DataType::VARCHAR, 10);
    test_ans(expr, valid_data_str);

    expr = build_binary_range_expr(DataType::INT8, 10, 100);
    test_ans(expr, valid_data_i8);
    expr = build_binary_range_expr(DataType::INT16, 10, 100);
    test_ans(expr, valid_data_i16);
    expr = build_binary_range_expr(DataType::INT32, 10, 100);
    test_ans(expr, valid_data_i32);
    expr = build_binary_range_expr(DataType::INT64, 10, 100);
    test_ans(expr, valid_data_i64);
    expr = build_binary_range_expr(DataType::FLOAT, 10, 100);
    test_ans(expr, valid_data_float);
    expr = build_binary_range_expr(DataType::DOUBLE, 10, 100);
    test_ans(expr, valid_data_double);
    expr = build_binary_range_expr(DataType::VARCHAR, 10, 100);
    test_ans(expr, valid_data_str);

    expr = build_compare_expr(DataType::INT8);
    test_ans(expr, valid_data_i8);
    expr = build_compare_expr(DataType::INT16);
    test_ans(expr, valid_data_i16);
    expr = build_compare_expr(DataType::INT32);
    test_ans(expr, valid_data_i32);
    expr = build_compare_expr(DataType::INT64);
    test_ans(expr, valid_data_i64);
    expr = build_compare_expr(DataType::FLOAT);
    test_ans(expr, valid_data_float);
    expr = build_compare_expr(DataType::DOUBLE);
    test_ans(expr, valid_data_double);
    expr = build_compare_expr(DataType::VARCHAR);
    test_ans(expr, valid_data_str);

    expr = build_arith_op_expr(DataType::INT8, 10, 100);
    test_ans(expr, valid_data_i8);
    expr = build_arith_op_expr(DataType::INT16, 10, 100);
    test_ans(expr, valid_data_i16);
    expr = build_arith_op_expr(DataType::INT32, 10, 100);
    test_ans(expr, valid_data_i32);
    expr = build_arith_op_expr(DataType::INT64, 10, 100);
    test_ans(expr, valid_data_i64);
    expr = build_arith_op_expr(DataType::FLOAT, 10, 100);
    test_ans(expr, valid_data_float);
    expr = build_arith_op_expr(DataType::DOUBLE, 10, 100);
    test_ans(expr, valid_data_double);

    expr = build_logical_unary_expr(DataType::INT8);
    test_ans(expr, valid_data_i8);
    expr = build_logical_unary_expr(DataType::INT16);
    test_ans(expr, valid_data_i16);
    expr = build_logical_unary_expr(DataType::INT32);
    test_ans(expr, valid_data_i32);
    expr = build_logical_unary_expr(DataType::INT64);
    test_ans(expr, valid_data_i64);
    expr = build_logical_unary_expr(DataType::FLOAT);
    test_ans(expr, valid_data_float);
    expr = build_logical_unary_expr(DataType::DOUBLE);
    test_ans(expr, valid_data_double);
    expr = build_logical_unary_expr(DataType::VARCHAR);
    test_ans(expr, valid_data_str);

    expr = build_logical_binary_expr(DataType::INT8);
    test_ans(expr, valid_data_i8);
    expr = build_logical_binary_expr(DataType::INT16);
    test_ans(expr, valid_data_i16);
    expr = build_logical_binary_expr(DataType::INT32);
    test_ans(expr, valid_data_i32);
    expr = build_logical_binary_expr(DataType::INT64);
    test_ans(expr, valid_data_i64);
    expr = build_logical_binary_expr(DataType::FLOAT);
    test_ans(expr, valid_data_float);
    expr = build_logical_binary_expr(DataType::DOUBLE);
    test_ans(expr, valid_data_double);
    expr = build_logical_binary_expr(DataType::VARCHAR);
    test_ans(expr, valid_data_str);

    expr = build_multi_logical_binary_expr(DataType::INT8);
    test_ans(expr, valid_data_i8);
    expr = build_multi_logical_binary_expr(DataType::INT16);
    test_ans(expr, valid_data_i16);
    expr = build_multi_logical_binary_expr(DataType::INT32);
    test_ans(expr, valid_data_i32);
    expr = build_multi_logical_binary_expr(DataType::INT64);
    test_ans(expr, valid_data_i64);
    expr = build_multi_logical_binary_expr(DataType::FLOAT);
    test_ans(expr, valid_data_float);
    expr = build_multi_logical_binary_expr(DataType::DOUBLE);
    test_ans(expr, valid_data_double);
    expr = build_multi_logical_binary_expr(DataType::VARCHAR);
    test_ans(expr, valid_data_str);
}

TEST_P(ExprTest, TestPrimaryKeyTermFilter) {
    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldName("Timestamp"),
                     FieldId(1),
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    schema->AddDebugField("string1", DataType::VARCHAR);
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    auto seg = CreateSealedSegment(schema);
    int N = 1000;
    auto raw_data = DataGen(schema, N);
    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);

    std::vector<proto::plan::GenericValue> retrieve_ints;
    for (int i = 0; i < 10; ++i) {
        proto::plan::GenericValue val;
        val.set_int64_val(i);
        retrieve_ints.push_back(val);
    }
    auto expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(int64_fid, DataType::INT64), retrieve_ints);
    query::ExecPlanNodeVisitor visitor(*seg, MAX_TIMESTAMP);
    BitsetType final;
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    EXPECT_EQ(final.size(), N);
    for (int i = 0; i < 10; ++i) {
        EXPECT_EQ(final[i], true);
    }
    for (int i = 10; i < N; ++i) {
        EXPECT_EQ(final[i], false);
    }
    retrieve_ints.clear();
    for (int i = 0; i < 10; ++i) {
        proto::plan::GenericValue val;
        val.set_int64_val(i + N);
        retrieve_ints.push_back(val);
    }
    expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(int64_fid, DataType::INT64), retrieve_ints);
    plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    EXPECT_EQ(final.size(), N);

    // specify some offsets and do scalar filtering on these offsets
    milvus::exec::OffsetVector offsets;
    offsets.reserve(N / 2);
    for (auto i = 0; i < N; ++i) {
        if (i % 2 == 0) {
            offsets.emplace_back(i);
        }
    }
    auto col_vec = milvus::test::gen_filter_res(
        plan.get(), seg.get(), N, MAX_TIMESTAMP, &offsets);
    BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
    EXPECT_EQ(view.size(), N / 2);

    for (int i = 0; i < N; ++i) {
        EXPECT_EQ(final[i], false);
        if (i % 2 == 0) {
            EXPECT_EQ(view[int(i / 2)], false);
        }
    }
}

TEST_P(ExprTest, TestGrowingSegmentExpressionBatches) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    auto int8_fid = schema->AddDebugField("int8", DataType::INT8);
    auto str1_fid = schema->AddDebugField("string1", DataType::VARCHAR);
    schema->set_primary_field_id(str1_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    auto raw_data = DataGen(schema, N);
    const auto values = raw_data.get_col<int8_t>(int8_fid);
    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                std::make_shared<InsertRecordProto>(*raw_data.raw_));

    proto::plan::GenericValue val;
    val.set_int64_val(10);
    auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int8_fid, DataType::INT8),
        proto::plan::OpType::GreaterThan,
        val,
        std::vector<proto::plan::GenericValue>{});
    auto plan_node =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

    std::vector<int64_t> test_batch_size = {1,
                                            128,
                                            250,
                                            333,
                                            1000,
                                            8192,
                                            10240,
                                            20480,
                                            30720,
                                            40960,
                                            102400,
                                            204800,
                                            307200};

    for (const auto& batch_size : test_batch_size) {
        test::ExprBatchSizeGuard batch_guard(batch_size);
        const auto evaluated = test::EvalExprInBatches(expr, seg.get(), N);
        std::vector<int64_t> expected_batches;
        expected_batches.reserve(upper_div(N, batch_size));
        for (int64_t row = 0; row < N; row += batch_size) {
            expected_batches.push_back(std::min<int64_t>(batch_size, N - row));
        }
        EXPECT_EQ(evaluated.batch_sizes, expected_batches);
        ASSERT_EQ(evaluated.result->size(), N);
        BitsetTypeView bits(evaluated.result->GetRawData(), N);
        BitsetTypeView validity(evaluated.result->GetValidRawData(), N);
        const auto filtered =
            ExecuteQueryExpr(plan_node, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(filtered.size(), N);
        for (int64_t row = 0; row < N; ++row) {
            EXPECT_TRUE(validity[row]) << row;
            EXPECT_EQ(bits[row], values[row] > 10) << row;
            EXPECT_EQ(filtered[row], values[row] > 10) << row;
        }
    }
}

TEST_P(ExprTest, TestConjunction) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    schema->AddDebugField("int8", DataType::INT8);
    schema->AddDebugField("int81", DataType::INT8);
    schema->AddDebugField("int16", DataType::INT16);
    schema->AddDebugField("int161", DataType::INT16);
    schema->AddDebugField("int32", DataType::INT32);
    schema->AddDebugField("int321", DataType::INT32);
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
    schema->AddDebugField("int641", DataType::INT64);
    auto str1_fid = schema->AddDebugField("string1", DataType::VARCHAR);
    schema->AddDebugField("string2", DataType::VARCHAR);
    schema->AddDebugField("float", DataType::FLOAT);
    schema->AddDebugField("double", DataType::DOUBLE);
    schema->set_primary_field_id(str1_fid);

    auto seg = CreateSealedSegment(schema);
    int N = 1000;
    auto raw_data = DataGen(schema, N);
    // load field data
    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);
    query::ExecPlanNodeVisitor visitor(*seg, MAX_TIMESTAMP);

    auto build_expr = [&](int l, int r) -> expr::TypedExprPtr {
        ::milvus::proto::plan::GenericValue value;
        value.set_int64_val(l);
        auto left = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            value,
            std::vector<proto::plan::GenericValue>{});
        value.set_int64_val(r);
        auto right = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::LessThan,
            value,
            std::vector<proto::plan::GenericValue>{});

        return std::make_shared<milvus::expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, left, right);
    };

    std::vector<std::pair<int, int>> test_case = {
        {100, 0}, {0, 100}, {8192, 8194}};
    for (auto& pair : test_case) {
        auto expr = build_expr(pair.first, pair.second);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final;
        final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        offsets.reserve(N / 2);
        for (auto i = 0; i < N; ++i) {
            if (i % 2 == 0) {
                offsets.emplace_back(i);
            }
        }
        auto col_vec = milvus::test::gen_filter_res(
            plan.get(), seg.get(), N, MAX_TIMESTAMP, &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), N / 2);
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(final[i], pair.first < i && i < pair.second) << i;
            if (i % 2 == 0) {
                EXPECT_EQ(view[int(i / 2)], pair.first < i && i < pair.second)
                    << i;
            }
        }
    }
}

TEST_P(ExprTest, TestNullableConjunction) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    schema->AddDebugField("int8", DataType::INT8);
    schema->AddDebugField("int8_nullable", DataType::INT8);
    schema->AddDebugField("int16", DataType::INT16);
    schema->AddDebugField("int16_nullable", DataType::INT16);
    schema->AddDebugField("int32", DataType::INT32);
    schema->AddDebugField("int32_nullable", DataType::INT32);
    schema->AddDebugField("int64", DataType::INT64);
    auto int64_nullable_fid =
        schema->AddDebugField("int64_nullable", DataType::INT64, true);
    auto str1_fid = schema->AddDebugField("string1", DataType::VARCHAR);
    schema->AddDebugField("string2", DataType::VARCHAR);
    schema->AddDebugField("float", DataType::FLOAT);
    schema->AddDebugField("double", DataType::DOUBLE);
    schema->set_primary_field_id(str1_fid);

    auto seg = CreateSealedSegment(schema);
    int N = 1000;
    auto raw_data = DataGen(schema, N);
    const auto values = raw_data.get_col<int64_t>(int64_nullable_fid);
    const auto validity = raw_data.get_col_valid(int64_nullable_fid);
    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);

    query::ExecPlanNodeVisitor visitor(*seg, MAX_TIMESTAMP);

    auto build_expr = [&](int l, int r) -> expr::TypedExprPtr {
        ::milvus::proto::plan::GenericValue value;
        value.set_int64_val(l);
        auto left = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int64_nullable_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            value,
            std::vector<proto::plan::GenericValue>{});
        value.set_int64_val(r);
        auto right = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int64_nullable_fid, DataType::INT64),
            proto::plan::OpType::LessThan,
            value,
            std::vector<proto::plan::GenericValue>{});

        return std::make_shared<milvus::expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, left, right);
    };

    std::vector<std::pair<int, int>> test_case = {
        {100, 0}, {0, 100}, {8192, 8194}};
    for (auto& pair : test_case) {
        auto expr = build_expr(pair.first, pair.second);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final;
        final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        offsets.reserve(N / 2);
        for (auto i = 0; i < N; ++i) {
            if (i % 2 == 0) {
                offsets.emplace_back(i);
            }
        }
        auto col_vec = milvus::test::gen_filter_res(
            plan.get(), seg.get(), N, MAX_TIMESTAMP, &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), N / 2);
        for (int i = 0; i < N; ++i) {
            const bool expected = validity[i] && pair.first < values[i] &&
                                  values[i] < pair.second;
            EXPECT_EQ(final[i], expected) << i;
            if (i % 2 == 0) {
                EXPECT_EQ(view[int(i / 2)], expected) << i;
            }
        }
    }
}

TEST(Expr, TestNullPredicatesAcrossScalarTypes) {
    auto schema = std::make_shared<Schema>();
    auto bool_fid = schema->AddDebugField("bool", DataType::BOOL, true);
    auto bool_1_fid = schema->AddDebugField("bool1", DataType::BOOL);
    auto int8_fid = schema->AddDebugField("int8", DataType::INT8, true);
    auto int8_1_fid = schema->AddDebugField("int81", DataType::INT8);
    auto int16_fid = schema->AddDebugField("int16", DataType::INT16, true);
    auto int16_1_fid = schema->AddDebugField("int161", DataType::INT16);
    auto int32_fid = schema->AddDebugField("int32", DataType::INT32, true);
    auto int32_1_fid = schema->AddDebugField("int321", DataType::INT32);
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64, true);
    auto int64_1_fid = schema->AddDebugField("int641", DataType::INT64);
    auto str1_fid = schema->AddDebugField("string1", DataType::VARCHAR);
    auto str2_fid = schema->AddDebugField("string2", DataType::VARCHAR, true);
    auto float_fid = schema->AddDebugField("float", DataType::FLOAT, true);
    auto float_1_fid = schema->AddDebugField("float1", DataType::FLOAT);
    auto double_fid = schema->AddDebugField("double", DataType::DOUBLE, true);
    auto double_1_fid = schema->AddDebugField("double1", DataType::DOUBLE);
    schema->set_primary_field_id(str1_fid);

    std::map<DataType, FieldId> fids = {{DataType::BOOL, bool_fid},
                                        {DataType::INT8, int8_fid},
                                        {DataType::INT16, int16_fid},
                                        {DataType::INT32, int32_fid},
                                        {DataType::INT64, int64_fid},
                                        {DataType::VARCHAR, str2_fid},
                                        {DataType::FLOAT, float_fid},
                                        {DataType::DOUBLE, double_fid}};

    std::map<DataType, FieldId> fids_not_nullable = {
        {DataType::BOOL, bool_1_fid},
        {DataType::INT8, int8_1_fid},
        {DataType::INT16, int16_1_fid},
        {DataType::INT32, int32_1_fid},
        {DataType::INT64, int64_1_fid},
        {DataType::VARCHAR, str1_fid},
        {DataType::FLOAT, float_1_fid},
        {DataType::DOUBLE, double_1_fid}};

    auto seg = CreateSealedSegment(schema);
    constexpr int64_t N = 1000;
    auto raw_data = DataGen(schema, N);
    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);

    for (const auto& [data_type, nullable_id] : fids) {
        const auto validity = raw_data.get_col_valid(nullable_id);
        for (const auto op : {proto::plan::NullExpr_NullOp_IsNull,
                              proto::plan::NullExpr_NullOp_IsNotNull}) {
            const bool is_null = op == proto::plan::NullExpr_NullOp_IsNull;
            for (const bool nullable : {true, false}) {
                SCOPED_TRACE(::testing::Message()
                             << "type=" << static_cast<int>(data_type)
                             << " nullable=" << nullable
                             << " is_null=" << is_null);
                const auto field_id =
                    nullable ? nullable_id : fids_not_nullable.at(data_type);
                auto logical = std::make_shared<expr::NullExpr>(
                    expr::ColumnInfo(field_id, data_type, {}, nullable), op);
                auto plan = std::make_shared<plan::FilterBitsNode>(
                    DEFAULT_PLANNODE_ID, logical);
                const auto final =
                    ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
                ASSERT_EQ(final.size(), N);
                for (int64_t i = 0; i < N; ++i) {
                    const bool valid = !nullable || validity[i];
                    EXPECT_EQ(final[i], is_null ? !valid : valid) << i;
                }
            }
        }
    }
}

TEST(Expr, ArithmeticIndexGatherPreservesOffsetsAndNulls) {
    struct Reader final : milvus::index::IScalarValueReader<int64_t> {
        mutable size_t batches = 0;

        bool
        HasValueLookup() const override {
            return true;
        }

        std::optional<int64_t>
        Lookup(int64_t) const override {
            ADD_FAILURE() << "arithmetic scan should gather rows in batches";
            return std::nullopt;
        }

        void
        Gather(const int64_t* rows,
               int64_t count,
               const std::function<void(int64_t, const int64_t*, bool)>& out)
            const override {
            ++batches;
            for (int64_t i = count; i-- > 0;) {
                const bool valid = rows[i] != 2;
                out(i, valid ? &rows[i] : nullptr, valid);
            }
        }
    } reader;

    using milvus::exec::ArithOpIndexFunc;
    using milvus::exec::FilterType;
    ArithOpIndexFunc<int64_t,
                     proto::plan::OpType::Equal,
                     proto::plan::ArithOpType::Mod,
                     FilterType::sequential>
        scan;
    constexpr size_t n = 300001;
    const auto result = scan(&reader, n, 0, 2);
    EXPECT_GT(reader.batches, 1);
    EXPECT_LT(reader.batches, 10);
    EXPECT_EQ(result.count(), (n + 1) / 2 - 1);
    EXPECT_FALSE(result[2]);
    EXPECT_TRUE(result[n - 1]);

    ArithOpIndexFunc<int64_t,
                     proto::plan::OpType::Equal,
                     proto::plan::ArithOpType::Mod,
                     FilterType::random>
        gather;
    const int32_t offsets[] = {4, 2, 3, 4, 0};
    const auto hits = gather(&reader, 5, 0, 2, offsets);
    EXPECT_EQ(hits.count(), 3);
    EXPECT_TRUE(hits[0] && hits[3] && hits[4]);
    EXPECT_EQ(gather(&reader, 0, 0, 2).count(), 0);
}

// issue #56291: integer division / modulo by -1. INT64_MIN / -1 overflows (and
// traps with SIGFPE on x86), so it must raise ExprInvalid; every other row
// divides to -x, and x % -1 is always 0.
TEST(Expr, TestArithDivModByMinusOne) {
    constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto min_fid = schema->AddDebugField("with_min", DataType::INT64);
    auto safe_fid = schema->AddDebugField("safe", DataType::INT64);
    auto i8_fid = schema->AddDebugField("i8", DataType::INT8);
    auto null_fid = schema->AddDebugField("nullable", DataType::INT64, true);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(pk_fid);

    const int N = 8;
    const std::vector<int64_t> with_min = {kMin, -5, 0, 7, kMax, 1, -1, 3};
    const std::vector<int64_t> safe = {kMin + 1, -5, 0, 7, kMax, 5, -1, 3};
    const std::vector<int32_t> i8 = {-128, -5, 0, 7, 127, 1, -1, 3};
    const std::vector<int64_t> nullable = {-5, 0, 5, 1, 2, 3, -1, 4};
    const std::vector<bool> nullable_valid = {
        true, false, true, false, true, false, true, false};

    auto raw = DataGen(schema, N);
    for (auto& fd : *raw.raw_->mutable_fields_data()) {
        auto fid = FieldId(fd.field_id());
        if (fid == min_fid || fid == safe_fid || fid == null_fid) {
            const auto& src = fid == min_fid    ? with_min
                              : fid == safe_fid ? safe
                                                : nullable;
            auto* d = fd.mutable_scalars()->mutable_long_data()->mutable_data();
            d->Clear();
            d->Add(src.begin(), src.end());
            if (fid == null_fid) {
                fd.clear_valid_data();
                for (bool v : nullable_valid) {
                    fd.add_valid_data(v);
                }
            }
        } else if (fid == i8_fid) {
            auto* d = fd.mutable_scalars()->mutable_int_data()->mutable_data();
            d->Clear();
            d->Add(i8.begin(), i8.end());
        } else if (fid == json_fid) {
            auto* d = fd.mutable_scalars()->mutable_json_data()->mutable_data();
            d->Clear();
            for (auto v : with_min) {
                d->Add(R"({"a":)" + std::to_string(v) + "}");
            }
        }
    }

    auto make_expr = [](FieldId fid,
                        DataType type,
                        std::vector<std::string> path,
                        proto::plan::OpType op,
                        proto::plan::ArithOpType arith,
                        int64_t value) {
        proto::plan::GenericValue v;
        v.set_int64_val(value);
        proto::plan::GenericValue r;
        r.set_int64_val(-1);
        return std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(fid, type, path), op, arith, v, r);
    };
    auto expect_invalid = [](auto&& fn) {
        try {
            fn();
            ADD_FAILURE() << "expected ExprInvalid";
        } catch (const SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::ExprInvalid) << e.what();
        }
    };

    auto sealed = CreateSealedSegment(schema);
    LoadGeneratedDataIntoSegment(raw, sealed.get());
    auto growing = CreateGrowingSegment(schema, empty_index_meta);
    growing->PreInsert(N);
    growing->Insert(
        0, N, raw.row_ids_.data(), raw.timestamps_.data(), raw.SharedRaw());

    using OpType = proto::plan::OpType;
    using Arith = proto::plan::ArithOpType;
    for (auto* seg : std::vector<segcore::SegmentInternalInterface*>{
             sealed.get(), growing.get()}) {
        auto run = [&](const expr::TypedExprPtr& e) {
            auto node =
                std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, e);
            return ExecuteQueryExpr(node, seg, N, MAX_TIMESTAMP);
        };

        // Div without INT64_MIN: -x compared with value.
        auto r = run(make_expr(
            safe_fid, DataType::INT64, {}, OpType::Equal, Arith::Div, -5));
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(r[i], -safe[i] == -5) << i;
        }
        r = run(make_expr(
            safe_fid, DataType::INT64, {}, OpType::GreaterThan, Arith::Div, 0));
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(r[i], -safe[i] > 0) << i;
        }
        // Narrow ints are promoted to int64: -(-128) == 128, no overflow.
        r = run(make_expr(
            i8_fid, DataType::INT8, {}, OpType::Equal, Arith::Div, 128));
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(r[i], -int64_t(i8[i]) == 128) << i;
        }
        // Div with an INT64_MIN row: error, not a crash.
        expect_invalid([&] {
            run(make_expr(
                min_fid, DataType::INT64, {}, OpType::Equal, Arith::Div, 0));
        });
        expect_invalid([&] {
            run(make_expr(
                json_fid, DataType::JSON, {"a"}, OpType::Equal, Arith::Div, 0));
        });
        // Mod by -1 is 0 for every row, INT64_MIN included.
        r = run(make_expr(
            min_fid, DataType::INT64, {}, OpType::Equal, Arith::Mod, 0));
        for (int i = 0; i < N; ++i) {
            EXPECT_TRUE(r[i]) << i;
        }
        r = run(make_expr(
            min_fid, DataType::INT64, {}, OpType::NotEqual, Arith::Mod, 0));
        for (int i = 0; i < N; ++i) {
            EXPECT_FALSE(r[i]) << i;
        }
        r = run(make_expr(
            json_fid, DataType::JSON, {"a"}, OpType::Equal, Arith::Mod, 0));
        for (int i = 0; i < N; ++i) {
            EXPECT_TRUE(r[i]) << i;
        }
        // Nullable: null rows never match.
        r = run(make_expr(
            null_fid, DataType::INT64, {}, OpType::Equal, Arith::Mod, 0));
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(r[i], nullable_valid[i]) << i;
        }
        r = run(make_expr(
            null_fid, DataType::INT64, {}, OpType::Equal, Arith::Div, -5));
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(r[i], nullable_valid[i] && -nullable[i] == -5) << i;
        }

        // Random (offsets) path.
        FixedVector<int32_t> offsets{1, 3, 5, 7};
        auto div_node = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID,
            make_expr(
                safe_fid, DataType::INT64, {}, OpType::Equal, Arith::Div, -5));
        auto col = test::gen_filter_res(
            div_node.get(), seg, N, MAX_TIMESTAMP, &offsets);
        ASSERT_EQ(col->size(), offsets.size());
        TargetBitmapView bits(col->GetRawData(), col->size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            EXPECT_EQ(bool(bits[i]), -safe[offsets[i]] == -5) << i;
        }
        FixedVector<int32_t> min_offsets{0, 2};
        auto mod_node = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID,
            make_expr(
                min_fid, DataType::INT64, {}, OpType::Equal, Arith::Mod, 0));
        col = test::gen_filter_res(
            mod_node.get(), seg, N, MAX_TIMESTAMP, &min_offsets);
        TargetBitmapView mod_bits(col->GetRawData(), col->size());
        EXPECT_TRUE(mod_bits[0]);
        EXPECT_TRUE(mod_bits[1]);
        auto bad_node = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID,
            make_expr(
                min_fid, DataType::INT64, {}, OpType::Equal, Arith::Div, 0));
        expect_invalid([&] {
            test::gen_filter_res(
                bad_node.get(), seg, N, MAX_TIMESTAMP, &min_offsets);
        });
    }
}

namespace {

struct MaskedArithFields {
    SchemaPtr schema;
    FieldId x;
    FieldId json;
};

MaskedArithFields
MakeMaskedArithSchema() {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto x_fid = schema->AddDebugField("x", DataType::INT64, true);
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    schema->set_primary_field_id(pk_fid);
    return {schema, x_fid, json_fid};
}

// Rows [begin, end) of milvus::test::masked_layout: row r holds x = r and
// {"a": r, "b": r, "arr": [r % 4 zeros]}. A poison row holds x = INT64_MIN,
// whose division by -1 throws, and a JSON object whose "a" is INT64_MIN and
// whose "b" and "arr" have types that evaluate to NULL.
GeneratedData
MakeMaskedArithRows(const MaskedArithFields& fields,
                    int32_t begin,
                    int32_t end,
                    bool poisoned) {
    using namespace milvus::test::masked_layout;
    auto data = DataGen(fields.schema, end - begin, 42 + begin);
    for (auto& field : *data.raw_->mutable_fields_data()) {
        const FieldId fid(field.field_id());
        if (fid != fields.x && fid != fields.json) {
            continue;
        }
        auto* scalars = field.mutable_scalars();
        if (fid == fields.x) {
            scalars->mutable_long_data()->clear_data();
        } else {
            scalars->mutable_json_data()->clear_data();
        }
        field.clear_valid_data();
        for (int32_t row = begin; row < end; ++row) {
            const bool poison = poisoned && kPoisonRows.count(row) != 0;
            if (fid == fields.x) {
                scalars->mutable_long_data()->add_data(
                    poison ? std::numeric_limits<int64_t>::min() : row);
            } else if (poison) {
                scalars->mutable_json_data()->add_data(
                    R"({"a":-9223372036854775808,"b":"x","arr":5})");
            } else {
                std::string arr = "[";
                for (int i = 0; i < row % 4; ++i) {
                    arr += i == 0 ? "0" : ",0";
                }
                arr += "]";
                scalars->mutable_json_data()->add_data(
                    R"({"a":)" + std::to_string(row) + R"(,"b":)" +
                    std::to_string(row) + R"(,"arr":)" + arr + "}");
            }
            field.add_valid_data(!IsNullRow(row));
        }
    }
    return data;
}

// Growing data spans chunks of 3 rows; sealed data spans chunks [0, 6) and
// [6, 18). Both put chunk boundaries inside batches. Clean and poisoned sealed
// segments are alive together, so they use distinct segment ids.
std::unique_ptr<SegmentInternalInterface>
MakeMaskedArithSegment(const MaskedArithFields& fields,
                       bool growing,
                       bool poisoned) {
    using milvus::test::masked_layout::kRows;
    if (!growing) {
        return CreateTwoChunkSealed(
            fields.schema,
            MakeMaskedArithRows(fields, 0, 6, poisoned),
            MakeMaskedArithRows(fields, 6, kRows, poisoned),
            poisoned ? kSegmentID + 1 : kSegmentID);
    }
    SegcoreConfig config = SegcoreConfig::default_config();
    config.set_chunk_rows(3);
    auto segment =
        CreateGrowingSegment(fields.schema, empty_index_meta, 1, config);
    auto rows = MakeMaskedArithRows(fields, 0, kRows, poisoned);
    segment->PreInsert(kRows);
    segment->Insert(0,
                    kRows,
                    rows.row_ids_.data(),
                    rows.timestamps_.data(),
                    rows.SharedRaw());
    return segment;
}

// A sealed segment whose x values live only in a sort index.
std::unique_ptr<SegmentSealed>
MakeMaskedArithIndexSegment(const MaskedArithFields& fields,
                            bool poisoned,
                            std::atomic<int64_t>* lookups) {
    using milvus::test::masked_layout::kRows;
    auto rows = MakeMaskedArithRows(fields, 0, kRows, poisoned);
    auto segment = CreateSealedWithFieldDataLoaded(
        fields.schema, rows, false, {fields.x.get()});
    auto values = rows.get_col<int64_t>(fields.x);
    auto valid = rows.get_col_valid(fields.x);
    auto scalar_index = BuildTestScalarIndex<int64_t>(
        index::families::kSort, kRows, values.data(), valid.data());
    LoadIndexInfo load_index_info{};
    load_index_info.field_id = fields.x.get();
    load_index_info.field_type = DataType::INT64;
    load_index_info.index_params =
        GenIndexParams(scalar_index.get(), index::families::kSort);
    SetTestIndexMetadata(
        load_index_info, *scalar_index, index::families::kSort);
    load_index_info.index =
        CreateTestIndex("masked-arith", std::move(scalar_index));
    if (lookups != nullptr) {
        load_index_info.index = std::make_shared<CountingScalarIndex<int64_t>>(
            std::move(load_index_info.index), *lookups);
    }
    segment->LoadIndex(load_index_info);
    EXPECT_FALSE(segment->HasFieldData(fields.x));
    return segment;
}

proto::plan::GenericValue
MaskedInt64Value(int64_t value) {
    proto::plan::GenericValue generic;
    generic.set_int64_val(value);
    return generic;
}

proto::plan::GenericValue
MaskedFloatValue(double value) {
    proto::plan::GenericValue generic;
    generic.set_float_val(value);
    return generic;
}

expr::TypedExprPtr
MakeMaskedArith(const expr::ColumnInfo& column,
                proto::plan::OpType op,
                proto::plan::ArithOpType arith,
                const proto::plan::GenericValue& value,
                const proto::plan::GenericValue& right_operand) {
    return std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        column, op, arith, value, right_operand);
}

// x / -1 < -7 holds for rows after 7; INT64_MIN / -1 throws.
expr::TypedExprPtr
MakeMaskedDiv(const expr::ColumnInfo& column) {
    return MakeMaskedArith(column,
                           proto::plan::OpType::LessThan,
                           proto::plan::ArithOpType::Div,
                           MaskedInt64Value(-7),
                           MaskedInt64Value(-1));
}

}  // namespace

// Rows excluded by bitmap_input are not evaluated: a poison row either throws
// or evaluates to NULL, and an excluded non-NULL row keeps its initial FALSE
// result. Covers the int64 and double JSON instantiations and all three JSON
// row loops (arithmetic, bitwise, array length).
TEST(BinaryArithBitmapInputTest, JsonRawSkipsExcludedRows) {
    using namespace milvus::test::masked_layout;
    using OpType = proto::plan::OpType;
    using Arith = proto::plan::ArithOpType;
    const auto fields = MakeMaskedArithSchema();
    const auto json_path = [&](const std::string& key) {
        return expr::ColumnInfo(
            fields.json, DataType::JSON, std::vector<std::string>{key}, true);
    };
    struct Case {
        std::string name;
        expr::TypedExprPtr expr;
        bool poison_throws;
    };
    const std::vector<Case> cases{
        {"div", MakeMaskedDiv(json_path("a")), true},
        // Odd rows.
        {"bit_and",
         MakeMaskedArith(json_path("b"),
                         OpType::Equal,
                         Arith::BitAnd,
                         MaskedInt64Value(1),
                         MaskedInt64Value(1)),
         false},
        // Rows r with r % 4 == 3.
        {"array_length",
         MakeMaskedArith(json_path("arr"),
                         OpType::Equal,
                         Arith::ArrayLength,
                         MaskedInt64Value(3),
                         MaskedInt64Value(0)),
         false},
        // Rows from 10.
        {"double_add",
         MakeMaskedArith(json_path("b"),
                         OpType::GreaterThan,
                         Arith::Add,
                         MaskedFloatValue(10.0),
                         MaskedFloatValue(0.5)),
         false},
    };
    milvus::test::ExprBatchSizeGuard batch_size_guard(kBatch);
    for (const bool growing : {false, true}) {
        auto clean = MakeMaskedArithSegment(fields, growing, false);
        auto poisoned = MakeMaskedArithSegment(fields, growing, true);
        for (const auto& c : cases) {
            SCOPED_TRACE(c.name + (growing ? " growing" : " sealed"));
            milvus::test::ExpectSequentialBitmapInput(c.expr,
                                                      clean.get(),
                                                      poisoned.get(),
                                                      IsNullRow,
                                                      c.poison_throws);
            milvus::test::ExpectOffsetBitmapInput(c.expr,
                                                  clean.get(),
                                                  poisoned.get(),
                                                  kRows,
                                                  nullptr,
                                                  IsNullRow,
                                                  c.poison_throws);
        }
    }
}

// Numeric raw offsets use bitmap_input only when at most half of the
// positions are candidates. A denser mask takes the unmasked path, which also
// evaluates the excluded positions.
TEST(BinaryArithBitmapInputTest, NumericRawOffsetsGateMaskByDensity) {
    using namespace milvus::test::masked_layout;
    const auto fields = MakeMaskedArithSchema();
    auto expr = MakeMaskedDiv(expr::ColumnInfo(
        fields.x, DataType::INT64, std::vector<std::string>{}, true));
    std::vector<int32_t> clean_rows;
    for (auto row : kOffsets) {
        if (kPoisonRows.count(row) == 0) {
            clean_rows.push_back(row);
        }
    }
    auto threshold_rows = kOffsets;
    threshold_rows.push_back(9);
    struct Case {
        std::string name;
        std::vector<int32_t> rows;
        std::string mask;
        bool excluded_skipped;
    };
    const std::vector<Case> cases{
        // 5 of 13 candidates; excludes poison rows 6, 15 and 17.
        {"sparse", kOffsets, "1000101100010", true},
        // 7 of 14 candidates, exactly at the threshold; also excludes poison
        // row 9.
        {"threshold", threshold_rows, "10001011001110", true},
        {"none", kOffsets, std::string(kOffsets.size(), '0'), true},
        // 8 of 10 candidates over rows without poison.
        {"dense", clean_rows, "1101110111", false},
        {"all", clean_rows, std::string(clean_rows.size(), '1'), false},
    };
    for (const bool growing : {false, true}) {
        auto clean = MakeMaskedArithSegment(fields, growing, false);
        auto poisoned = MakeMaskedArithSegment(fields, growing, true);
        exec::OffsetVector all_offsets(kOffsets.begin(), kOffsets.end());
        EXPECT_THROW(milvus::test::EvalExprWithBitmapInput(
                         expr, poisoned.get(), kRows, {}, &all_offsets),
                     SegcoreError);
        for (const auto& c : cases) {
            SCOPED_TRACE(c.name + (growing ? " growing" : " sealed"));
            exec::OffsetVector offsets(c.rows.begin(), c.rows.end());
            const auto mask = milvus::test::BitmapFromString(c.mask);
            milvus::test::ExpectSelectedMatchUnmasked(
                milvus::test::EvalExprWithBitmapInput(
                    expr, poisoned.get(), kRows, mask, &offsets),
                milvus::test::EvalExprWithBitmapInput(
                    expr, clean.get(), kRows, {}, &offsets),
                mask,
                c.rows,
                IsNullRow,
                c.excluded_skipped);
        }
    }
}

TEST(BinaryArithBitmapInputTest, NumericIndexOffsetsSkipExcludedLookups) {
    using namespace milvus::test::masked_layout;
    const auto fields = MakeMaskedArithSchema();
    auto expr = MakeMaskedDiv(expr::ColumnInfo(
        fields.x, DataType::INT64, std::vector<std::string>{}, true));
    std::atomic<int64_t> lookups{0};
    auto clean = MakeMaskedArithIndexSegment(fields, false, nullptr);
    auto poisoned = MakeMaskedArithIndexSegment(fields, true, &lookups);
    milvus::test::ExpectOffsetBitmapInput(
        expr, clean.get(), poisoned.get(), kRows, &lookups, IsNullRow, true);
}

namespace {

constexpr int kMaskedArrayLen = 3;
constexpr int kMaskedDocs =
    milvus::test::masked_layout::kRows / kMaskedArrayLen;

struct MaskedElementFields {
    SchemaPtr schema;
    FieldId array;
};

MaskedElementFields
MakeMaskedElementSchema() {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField("structA[array_float_vec]",
                                     DataType::VECTOR_FLOAT,
                                     4,
                                     knowhere::metric::L2);
    auto array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT64, false);
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    return {schema, array_fid};
}

// Element e of milvus::test::masked_layout holds e; a poison element holds
// INT64_MIN, whose division by -1 throws. Only the nested index tests use the
// poisoned values.
std::vector<int64_t>
MaskedElementValues(bool poisoned) {
    using namespace milvus::test::masked_layout;
    std::vector<int64_t> elements(kRows);
    for (int32_t e = 0; e < kRows; ++e) {
        elements[e] = poisoned && kPoisonRows.count(e) != 0
                          ? std::numeric_limits<int64_t>::min()
                          : e;
    }
    return elements;
}

// kMaskedDocs docs of kMaskedArrayLen clean elements each.
GeneratedData
MakeMaskedElementRows(const MaskedElementFields& fields) {
    const auto elements = MaskedElementValues(false);
    auto rows = DataGen(fields.schema, kMaskedDocs, 42, 0, 1, kMaskedArrayLen);
    for (auto& field : *rows.raw_->mutable_fields_data()) {
        if (field.field_id() != fields.array.get()) {
            continue;
        }
        auto* arrays = field.mutable_scalars()->mutable_array_data();
        for (int doc = 0; doc < kMaskedDocs; ++doc) {
            auto* values = arrays->mutable_data(doc)->mutable_long_data();
            values->clear_data();
            for (int k = 0; k < kMaskedArrayLen; ++k) {
                values->add_data(elements[doc * kMaskedArrayLen + k]);
            }
        }
    }
    return rows;
}

std::unique_ptr<SegmentGrowing>
MakeMaskedElementGrowing(const MaskedElementFields& fields) {
    auto rows = MakeMaskedElementRows(fields);
    auto segment = CreateGrowingSegment(fields.schema, empty_index_meta);
    segment->PreInsert(kMaskedDocs);
    segment->Insert(0,
                    kMaskedDocs,
                    rows.row_ids_.data(),
                    rows.timestamps_.data(),
                    rows.SharedRaw());
    return segment;
}

expr::TypedExprPtr
MakeMaskedElementDiv(const MaskedElementFields& fields) {
    expr::ColumnInfo column(fields.array, DataType::ARRAY, DataType::INT64);
    column.element_level_ = true;
    return MakeMaskedDiv(column);
}

}  // namespace

// Element-level raw offsets do not use bitmap_input: the elements are read in
// runs either way, and evaluating a run is cheap. A mask must leave the
// results at candidate positions unchanged. Elements have no NULLs.
TEST(BinaryArithBitmapInputTest, ElementLevelRawOffsetsIgnoreMask) {
    using namespace milvus::test::masked_layout;
    const auto fields = MakeMaskedElementSchema();
    const auto expr = MakeMaskedElementDiv(fields);
    const auto never_null = [](int32_t) { return false; };
    auto growing = MakeMaskedElementGrowing(fields);
    auto sealed = CreateSealedWithFieldDataLoaded(
        fields.schema, MakeMaskedElementRows(fields));
    // Ascending element ids form one run per doc; the mask selects part of a
    // run, a whole run, and none of a run.
    const auto ascending = AllRows();
    const std::vector<std::pair<std::vector<int32_t>, std::string>> cases{
        {kOffsets, kOffsetMask},
        {ascending,
         "101"
         "110"
         "011"
         "000"
         "111"
         "010"}};
    for (const SegmentInternalInterface* segment :
         {static_cast<const SegmentInternalInterface*>(growing.get()),
          static_cast<const SegmentInternalInterface*>(sealed.get())}) {
        SCOPED_TRACE(segment->type() == SegmentType::Growing ? "growing"
                                                             : "sealed");
        for (const auto& [elements, mask_bits] : cases) {
            exec::OffsetVector offsets(elements.begin(), elements.end());
            const auto mask = milvus::test::BitmapFromString(mask_bits);
            milvus::test::ExpectSelectedMatchUnmasked(
                milvus::test::EvalExprWithBitmapInput(
                    expr, segment, kMaskedDocs, mask, &offsets),
                milvus::test::EvalExprWithBitmapInput(
                    expr, segment, kMaskedDocs, {}, &offsets),
                mask,
                elements,
                never_null,
                false);
        }
    }
}

TEST(BinaryArithBitmapInputTest, ElementLevelIndexOffsetsSkipExcludedLookups) {
    using milvus::test::masked_layout::kRows;
    const auto fields = MakeMaskedElementSchema();
    // The expression reads the nested index, so only the poisoned index holds
    // the poison elements; both segments load the same clean rows.
    const auto rows = MakeMaskedElementRows(fields);
    auto make_segment = [&](bool poisoned, std::atomic<int64_t>* lookups) {
        const auto elements = MaskedElementValues(poisoned);
        auto segment = CreateSealedWithFieldDataLoaded(fields.schema, rows);
        auto nested_index =
            BuildTestScalarIndex<int64_t>(index::families::kSort,
                                          kRows,
                                          elements.data(),
                                          nullptr,
                                          {{"nested", true},
                                           {"field_type", DataType::ARRAY},
                                           {"element_type", DataType::INT64}});
        LoadIndexInfo load_index_info{};
        load_index_info.field_id = fields.array.get();
        load_index_info.field_type = DataType::ARRAY;
        load_index_info.element_type = DataType::INT64;
        load_index_info.index_params["index_type"] = index::ASCENDING_SORT;
        SetTestIndexMetadata(
            load_index_info, *nested_index, index::families::kSort);
        load_index_info.index =
            CreateTestIndex("masked-nested", std::move(nested_index));
        if (lookups != nullptr) {
            load_index_info.index =
                std::make_shared<CountingScalarIndex<int64_t>>(
                    std::move(load_index_info.index), *lookups);
        }
        segment->LoadIndex(load_index_info);
        return segment;
    };

    const auto expr = MakeMaskedElementDiv(fields);
    std::atomic<int64_t> lookups{0};
    auto clean = make_segment(false, nullptr);
    auto poisoned = make_segment(true, &lookups);
    milvus::test::ExpectOffsetBitmapInput(
        expr,
        clean.get(),
        poisoned.get(),
        kMaskedDocs,
        &lookups,
        [](int32_t) { return false; },
        true);
}
