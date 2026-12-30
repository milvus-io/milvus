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

#include <folly/FBVector.h>
#include <folly/ScopeGuard.h>
#include <simdjson.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <ratio>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "ExprTestBase.h"
#include "bitset/bitset.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Exception.h"
#include "common/IndexMeta.h"
#include "common/Json.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/TermExpr.h"
#include "expr/ITypeExpr.h"
#include "gtest/gtest.h"
#include "pb/plan.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanNode.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "simdjson/error.h"
#include "simdjson/padded_string.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/storage_test_utils.h"

EXPR_TEST_INSTANTIATE();

TEST(ExprJsonTermTest, MixedValueTypesReturnError) {
    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    auto raw_data = DataGen(schema, 1, 0);
    seg->PreInsert(1);
    seg->Insert(0,
                1,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                std::make_shared<InsertRecordProto>(*raw_data.raw_));

    proto::plan::GenericValue int_value;
    int_value.set_int64_val(1);
    proto::plan::GenericValue string_value;
    string_value.set_string_val("1");
    auto term_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"int"}),
        std::vector<proto::plan::GenericValue>{int_value, string_value},
        false);
    auto plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, term_expr);

    exec::PhyTermFilterExpr physical_expr(
        {}, term_expr, "term", nullptr, seg.get(), 1, MAX_TIMESTAMP, 1, 0);
    for (int attempt = 0; attempt < 2; ++attempt) {
        SCOPED_TRACE(attempt);
        try {
            physical_expr.EnsureExecPathDetermined();
            FAIL() << "mixed TermExpr values must be rejected on every call";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataTypeInvalid);
            EXPECT_NE(std::string_view(error.what())
                          .find("TermExpr values must have the same type"),
                      std::string_view::npos);
        }
    }

    const bool saved_prefetch = ENABLE_DRIVER_PREFETCH.load();
    auto restore_prefetch = folly::makeGuard(
        [saved_prefetch] { ENABLE_DRIVER_PREFETCH = saved_prefetch; });
    for (const bool prefetch : {false, true}) {
        SCOPED_TRACE(prefetch);
        ENABLE_DRIVER_PREFETCH = prefetch;
        try {
            ExecuteQueryExpr(plan, seg.get(), 1, MAX_TIMESTAMP);
            FAIL() << "mixed TermExpr values must be rejected";
        } catch (const ExecOperatorException& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataTypeInvalid);
            EXPECT_NE(std::string_view(error.what())
                          .find("TermExpr values must have the same type"),
                      std::string_view::npos);
        }
    }
}

TEST_P(ExprTest, TestBinaryRangeJSON) {
    struct Testcase {
        bool lower_inclusive;
        bool upper_inclusive;
        int64_t lower;
        int64_t upper;
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{
        {true, false, 10, 20, {"int"}},
        {true, true, 20, 30, {"int"}},
        {false, true, 30, 40, {"int"}},
        {false, false, 40, 50, {"int"}},
        {true, false, 10, 20, {"double"}},
        {true, true, 20, 30, {"double"}},
        {false, true, 30, 40, {"double"}},
        {false, false, 40, 50, {"double"}},
    };

    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    int num_iters = 1;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_json_col = raw_data.get_col<std::string>(json_fid);

        json_col.insert(
            json_col.end(), new_json_col.begin(), new_json_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    for (auto testcase : testcases) {
        auto check = [&](int64_t value) {
            int64_t lower = testcase.lower, upper = testcase.upper;
            if (!testcase.lower_inclusive) {
                lower++;
            }
            if (!testcase.upper_inclusive) {
                upper--;
            }
            return lower <= value && value <= upper;
        };
        auto pointer = milvus::Json::pointer(testcase.nested_path);
        milvus::proto::plan::GenericValue lower_val;
        lower_val.set_int64_val(testcase.lower);
        milvus::proto::plan::GenericValue upper_val;
        upper_val.set_int64_val(testcase.upper);
        auto expr = std::make_shared<milvus::expr::BinaryRangeFilterExpr>(
            milvus::expr::ColumnInfo(
                json_fid, DataType::JSON, testcase.nested_path),
            lower_val,
            upper_val,
            testcase.lower_inclusive,
            testcase.upper_inclusive);
        auto plannode =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final = ExecuteQueryExpr(
            plannode, seg_promote, N * num_iters, MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        offsets.reserve(N * num_iters / 2);
        for (auto i = 0; i < N * num_iters; ++i) {
            if (i % 2 == 0) {
                offsets.emplace_back(i);
            }
        }
        auto col_vec = milvus::test::gen_filter_res(plannode.get(),
                                                    seg_promote,
                                                    N * num_iters,
                                                    MAX_TIMESTAMP,
                                                    &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), N * num_iters / 2);

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];

            if (testcase.nested_path[0] == "int") {
                auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                               .template at<int64_t>(pointer)
                               .value();
                auto ref = check(val);
                ASSERT_EQ(ans, ref)
                    << val << testcase.lower_inclusive << testcase.lower
                    << testcase.upper_inclusive << testcase.upper;
                if (i % 2 == 0) {
                    ASSERT_EQ(view[int(i / 2)], ref)
                        << val << testcase.lower_inclusive << testcase.lower
                        << testcase.upper_inclusive << testcase.upper;
                }
            } else {
                auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                               .template at<double>(pointer)
                               .value();
                auto ref = check(val);
                ASSERT_EQ(ans, ref)
                    << val << testcase.lower_inclusive << testcase.lower
                    << testcase.upper_inclusive << testcase.upper;
                if (i % 2 == 0) {
                    ASSERT_EQ(view[int(i / 2)], ref)
                        << val << testcase.lower_inclusive << testcase.lower
                        << testcase.upper_inclusive << testcase.upper;
                }
            }
        }
    }
}

TEST_P(ExprTest, TestBinaryRangeJSONNullable) {
    struct Testcase {
        bool lower_inclusive;
        bool upper_inclusive;
        int64_t lower;
        int64_t upper;
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{
        {true, false, 10, 20, {"int"}},
        {true, true, 20, 30, {"int"}},
        {false, true, 30, 40, {"int"}},
        {false, false, 40, 50, {"int"}},
        {true, false, 10, 20, {"double"}},
        {true, true, 20, 30, {"double"}},
        {false, true, 30, 40, {"double"}},
        {false, false, 40, 50, {"double"}},
    };

    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    FixedVector<bool> valid_data_col;
    int num_iters = 1;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_json_col = raw_data.get_col<std::string>(json_fid);

        json_col.insert(
            json_col.end(), new_json_col.begin(), new_json_col.end());
        valid_data_col = raw_data.get_col_valid(json_fid);
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    for (auto testcase : testcases) {
        auto check = [&](int64_t value, bool valid) {
            if (!valid) {
                return false;
            }
            int64_t lower = testcase.lower, upper = testcase.upper;
            if (!testcase.lower_inclusive) {
                lower++;
            }
            if (!testcase.upper_inclusive) {
                upper--;
            }
            return lower <= value && value <= upper;
        };
        auto pointer = milvus::Json::pointer(testcase.nested_path);
        RetrievePlanNode plan;
        milvus::proto::plan::GenericValue lower_val;
        lower_val.set_int64_val(testcase.lower);
        milvus::proto::plan::GenericValue upper_val;
        upper_val.set_int64_val(testcase.upper);
        auto expr = std::make_shared<milvus::expr::BinaryRangeFilterExpr>(
            milvus::expr::ColumnInfo(
                json_fid, DataType::JSON, testcase.nested_path),
            lower_val,
            upper_val,
            testcase.lower_inclusive,
            testcase.upper_inclusive);
        BitsetType final;
        auto plannode =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        final = ExecuteQueryExpr(
            plannode, seg_promote, N * num_iters, MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        offsets.reserve(N * num_iters / 2);
        for (auto i = 0; i < N * num_iters; ++i) {
            if (i % 2 == 0) {
                offsets.emplace_back(i);
            }
        }
        auto col_vec = milvus::test::gen_filter_res(plannode.get(),
                                                    seg_promote,
                                                    N * num_iters,
                                                    MAX_TIMESTAMP,
                                                    &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), N * num_iters / 2);

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];

            if (testcase.nested_path[0] == "int") {
                auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                               .template at<int64_t>(pointer)
                               .value();
                auto ref = check(val, valid_data_col[i]);
                ASSERT_EQ(ans, ref)
                    << val << testcase.lower_inclusive << testcase.lower
                    << testcase.upper_inclusive << testcase.upper;
                if (i % 2 == 0) {
                    ASSERT_EQ(view[int(i / 2)], ref)
                        << val << testcase.lower_inclusive << testcase.lower
                        << testcase.upper_inclusive << testcase.upper;
                }
            } else {
                auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                               .template at<double>(pointer)
                               .value();
                auto ref = check(val, valid_data_col[i]);
                ASSERT_EQ(ans, ref)
                    << val << testcase.lower_inclusive << testcase.lower
                    << testcase.upper_inclusive << testcase.upper;
                if (i % 2 == 0) {
                    ASSERT_EQ(view[int(i / 2)], ref)
                        << val << testcase.lower_inclusive << testcase.lower
                        << testcase.upper_inclusive << testcase.upper;
                }
            }
        }
    }
}

TEST_P(ExprTest, TestExistsJson) {
    struct Testcase {
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{
        {{"A"}},
        {{"int"}},
        {{"double"}},
        {{"B"}},
    };

    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    int num_iters = 1;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_json_col = raw_data.get_col<std::string>(json_fid);

        json_col.insert(
            json_col.end(), new_json_col.begin(), new_json_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    query::ExecPlanNodeVisitor visitor(*seg_promote, MAX_TIMESTAMP);
    for (auto testcase : testcases) {
        auto check = [&](bool value) { return value; };
        RetrievePlanNode plan;
        auto pointer = milvus::Json::pointer(testcase.nested_path);
        auto expr =
            std::make_shared<milvus::expr::ExistsExpr>(milvus::expr::ColumnInfo(
                json_fid, DataType::JSON, testcase.nested_path));
        auto plannode =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final = ExecuteQueryExpr(
            plannode, seg_promote, N * num_iters, MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        for (auto i = 0; i < std::min(N * num_iters, 10); ++i) {
            offsets.emplace_back(i);
        }
        auto col_vec = milvus::test::gen_filter_res(plannode.get(),
                                                    seg_promote,
                                                    N * num_iters,
                                                    MAX_TIMESTAMP,
                                                    &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), std::min(N * num_iters, 10));

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];
            auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                           .exist(pointer);
            auto ref = check(val);
            ASSERT_EQ(ans, ref);
            if (i < std::min(N * num_iters, 10)) {
                ASSERT_EQ(view[i], ref);
            }
        }
    }
}

TEST_P(ExprTest, TestExistsJsonNullable) {
    struct Testcase {
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{
        {{"A"}},
        {{"int"}},
        {{"double"}},
        {{"B"}},
    };

    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    FixedVector<bool> valid_data_col;
    int num_iters = 1;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_json_col = raw_data.get_col<std::string>(json_fid);

        json_col.insert(
            json_col.end(), new_json_col.begin(), new_json_col.end());
        valid_data_col = raw_data.get_col_valid(json_fid);
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    query::ExecPlanNodeVisitor visitor(*seg_promote, MAX_TIMESTAMP);
    for (auto testcase : testcases) {
        auto check = [&](bool value, bool valid) {
            if (!valid) {
                return false;
            }
            return value;
        };
        RetrievePlanNode plan;
        auto pointer = milvus::Json::pointer(testcase.nested_path);
        auto expr =
            std::make_shared<milvus::expr::ExistsExpr>(milvus::expr::ColumnInfo(
                json_fid, DataType::JSON, testcase.nested_path));
        auto plannode =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        BitsetType final = ExecuteQueryExpr(
            plannode, seg_promote, N * num_iters, MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        for (auto i = 0; i < std::min(N * num_iters, 10); ++i) {
            offsets.emplace_back(i);
        }
        auto col_vec = milvus::test::gen_filter_res(plannode.get(),
                                                    seg_promote,
                                                    N * num_iters,
                                                    MAX_TIMESTAMP,
                                                    &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), std::min(N * num_iters, 10));

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];
            auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                           .exist(pointer);
            auto ref = check(val, valid_data_col[i]);
            ASSERT_EQ(ans, ref);
            if (i < std::min(N * num_iters, 10)) {
                ASSERT_EQ(view[i], ref);
            }
        }
    }
}

template <typename T>
T
GetValueFromProto(const milvus::proto::plan::GenericValue& value_proto) {
    if constexpr (std::is_same_v<T, bool>) {
        Assert(value_proto.val_case() ==
               milvus::proto::plan::GenericValue::kBoolVal);
        return static_cast<T>(value_proto.bool_val());
    } else if constexpr (std::is_integral_v<T>) {
        Assert(value_proto.val_case() ==
               milvus::proto::plan::GenericValue::kInt64Val);
        return static_cast<T>(value_proto.int64_val());
    } else if constexpr (std::is_floating_point_v<T>) {
        Assert(value_proto.val_case() ==
               milvus::proto::plan::GenericValue::kFloatVal);
        return static_cast<T>(value_proto.float_val());
    } else if constexpr (std::is_same_v<T, std::string>) {
        Assert(value_proto.val_case() ==
               milvus::proto::plan::GenericValue::kStringVal);
        return static_cast<T>(value_proto.string_val());
    } else if constexpr (std::is_same_v<T, milvus::proto::plan::Array>) {
        Assert(value_proto.val_case() ==
               milvus::proto::plan::GenericValue::kArrayVal);
        return static_cast<T>(value_proto.array_val());
    } else if constexpr (std::is_same_v<T, milvus::proto::plan::GenericValue>) {
        return static_cast<T>(value_proto);
    } else {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "unsupported generic value type");
    }
};

TEST_P(ExprTest, TestUnaryRangeJson) {
    struct Testcase {
        int64_t val;
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{{10, {"int"}},
                                    {20, {"int"}},
                                    {30, {"int"}},
                                    {40, {"int"}},
                                    {1, {"array", "0"}},
                                    {2, {"array", "1"}},
                                    {3, {"array", "2"}}};

    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    int num_iters = 1;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_json_col = raw_data.get_col<std::string>(json_fid);

        json_col.insert(
            json_col.end(), new_json_col.begin(), new_json_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());

    std::vector<OpType> ops{
        OpType::Equal,
        OpType::NotEqual,
        OpType::GreaterThan,
        OpType::GreaterEqual,
        OpType::LessThan,
        OpType::LessEqual,
    };
    for (const auto& testcase : testcases) {
        auto check = [&](int64_t value) { return value == testcase.val; };
        std::function<bool(int64_t)> f = check;
        for (auto& op : ops) {
            switch (op) {
                case OpType::Equal: {
                    f = [&](int64_t value) { return value == testcase.val; };
                    break;
                }
                case OpType::NotEqual: {
                    f = [&](int64_t value) { return value != testcase.val; };
                    break;
                }
                case OpType::GreaterEqual: {
                    f = [&](int64_t value) { return value >= testcase.val; };
                    break;
                }
                case OpType::GreaterThan: {
                    f = [&](int64_t value) { return value > testcase.val; };
                    break;
                }
                case OpType::LessEqual: {
                    f = [&](int64_t value) { return value <= testcase.val; };
                    break;
                }
                case OpType::LessThan: {
                    f = [&](int64_t value) { return value < testcase.val; };
                    break;
                }
                default: {
                    ThrowInfo(Unsupported, "unsupported range node");
                }
            }

            auto pointer = milvus::Json::pointer(testcase.nested_path);
            proto::plan::GenericValue value;
            value.set_int64_val(testcase.val);
            auto expr = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
                milvus::expr::ColumnInfo(
                    json_fid, DataType::JSON, testcase.nested_path),
                op,
                value,
                std::vector<proto::plan::GenericValue>{});
            auto plan = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, expr);
            auto final = ExecuteQueryExpr(
                plan, seg_promote, N * num_iters, MAX_TIMESTAMP);
            EXPECT_EQ(final.size(), N * num_iters);

            // specify some offsets and do scalar filtering on these offsets
            milvus::exec::OffsetVector offsets;
            offsets.reserve(N * num_iters / 2);
            for (auto i = 0; i < N * num_iters; ++i) {
                if (i % 2 == 0) {
                    offsets.emplace_back(i);
                }
            }
            auto col_vec = milvus::test::gen_filter_res(plan.get(),
                                                        seg_promote,
                                                        N * num_iters,
                                                        MAX_TIMESTAMP,
                                                        &offsets);
            BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
            EXPECT_EQ(view.size(), N * num_iters / 2);

            for (int i = 0; i < N * num_iters; ++i) {
                auto ans = final[i];
                if (testcase.nested_path[0] == "int" ||
                    testcase.nested_path[0] == "array") {
                    auto val =
                        milvus::Json(simdjson::padded_string(json_col[i]))
                            .template at<int64_t>(pointer)
                            .value();

                    auto ref = f(val);
                    ASSERT_EQ(ans, ref) << "@" << i << "op" << op;

                    if (i % 2 == 0) {
                        ASSERT_EQ(view[int(i / 2)], ref);
                    }
                } else {
                    auto val =
                        milvus::Json(simdjson::padded_string(json_col[i]))
                            .template at<double>(pointer)
                            .value();
                    auto ref = f(val);
                    ASSERT_EQ(ans, ref);
                    if (i % 2 == 0) {
                        ASSERT_EQ(view[int(i / 2)], ref);
                    }
                }
            }
        }
    }

    {
        struct Testcase {
            double val;
            std::vector<std::string> nested_path;
        };
        std::vector<Testcase> testcases{{1.1, {"double"}},
                                        {2.2, {"double"}},
                                        {3.3, {"double"}},
                                        {4.4, {"double"}},
                                        {1e40, {"double"}}};

        auto schema = std::make_shared<Schema>();
        auto i64_fid = schema->AddDebugField("id", DataType::INT64);
        auto json_fid = schema->AddDebugField("json", DataType::JSON);
        schema->set_primary_field_id(i64_fid);

        auto seg = CreateGrowingSegment(schema, empty_index_meta);
        int N = 1000;
        std::vector<std::string> json_col;
        int num_iters = 1;
        for (int iter = 0; iter < num_iters; ++iter) {
            auto raw_data = DataGen(schema, N, iter);
            auto new_json_col = raw_data.get_col<std::string>(json_fid);

            json_col.insert(
                json_col.end(), new_json_col.begin(), new_json_col.end());
            seg->PreInsert(N);
            seg->Insert(iter * N,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        std::make_shared<InsertRecordProto>(*raw_data.raw_));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
        auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());

        std::vector<OpType> ops{
            OpType::Equal,
            OpType::NotEqual,
            OpType::GreaterThan,
            OpType::GreaterEqual,
            OpType::LessThan,
            OpType::LessEqual,
        };
        for (const auto& testcase : testcases) {
            auto check = [&](double value) { return value == testcase.val; };
            std::function<bool(double)> f = check;
            for (auto& op : ops) {
                switch (op) {
                    case OpType::Equal: {
                        f = [&](double value) { return value == testcase.val; };
                        break;
                    }
                    case OpType::NotEqual: {
                        f = [&](double value) { return value != testcase.val; };
                        break;
                    }
                    case OpType::GreaterEqual: {
                        f = [&](double value) { return value >= testcase.val; };
                        break;
                    }
                    case OpType::GreaterThan: {
                        f = [&](double value) { return value > testcase.val; };
                        break;
                    }
                    case OpType::LessEqual: {
                        f = [&](double value) { return value <= testcase.val; };
                        break;
                    }
                    case OpType::LessThan: {
                        f = [&](double value) { return value < testcase.val; };
                        break;
                    }
                    default: {
                        ThrowInfo(Unsupported, "unsupported range node");
                    }
                }

                auto pointer = milvus::Json::pointer(testcase.nested_path);
                proto::plan::GenericValue value;
                value.set_float_val(testcase.val);
                auto expr =
                    std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
                        milvus::expr::ColumnInfo(
                            json_fid, DataType::JSON, testcase.nested_path),
                        op,
                        value,
                        std::vector<proto::plan::GenericValue>{});
                auto plan = std::make_shared<plan::FilterBitsNode>(
                    DEFAULT_PLANNODE_ID, expr);
                auto final = ExecuteQueryExpr(
                    plan, seg_promote, N * num_iters, MAX_TIMESTAMP);
                EXPECT_EQ(final.size(), N * num_iters);

                // specify some offsets and do scalar filtering on these offsets
                milvus::exec::OffsetVector offsets;
                offsets.reserve(N * num_iters / 2);
                for (auto i = 0; i < N * num_iters; ++i) {
                    if (i % 2 == 0) {
                        offsets.emplace_back(i);
                    }
                }
                auto col_vec = milvus::test::gen_filter_res(plan.get(),
                                                            seg_promote,
                                                            N * num_iters,
                                                            MAX_TIMESTAMP,
                                                            &offsets);
                BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
                EXPECT_EQ(view.size(), N * num_iters / 2);

                for (int i = 0; i < N * num_iters; ++i) {
                    auto ans = final[i];

                    auto val =
                        milvus::Json(simdjson::padded_string(json_col[i]))
                            .template at<double>(pointer)
                            .value();
                    auto ref = f(val);
                    ASSERT_EQ(ans, ref);
                    if (i % 2 == 0) {
                        ASSERT_EQ(view[int(i / 2)], ref);
                    }
                }
            }
        }
    }

    {
        struct Testcase {
            std::string val;
            std::vector<std::string> nested_path;
        };
        std::vector<Testcase> testcases{
            {"abc", {"string"}},
            {"This is a line break\\nThis is a new line!", {"string"}}};

        auto schema = std::make_shared<Schema>();
        auto i64_fid = schema->AddDebugField("id", DataType::INT64);
        auto json_fid = schema->AddDebugField("json", DataType::JSON);
        schema->set_primary_field_id(i64_fid);

        auto seg = CreateGrowingSegment(schema, empty_index_meta);
        int N = 1000;
        std::vector<std::string> json_col;
        int num_iters = 1;
        for (int iter = 0; iter < num_iters; ++iter) {
            auto raw_data = DataGen(schema, N, iter);
            auto new_json_col = raw_data.get_col<std::string>(json_fid);

            json_col.insert(
                json_col.end(), new_json_col.begin(), new_json_col.end());
            seg->PreInsert(N);
            seg->Insert(iter * N,
                        N,
                        raw_data.row_ids_.data(),
                        raw_data.timestamps_.data(),
                        std::make_shared<InsertRecordProto>(*raw_data.raw_));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
        auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());

        std::vector<OpType> ops{
            OpType::Equal,
            OpType::NotEqual,
            OpType::GreaterThan,
            OpType::GreaterEqual,
            OpType::LessThan,
            OpType::LessEqual,
        };
        for (const auto& testcase : testcases) {
            auto check = [&](std::string_view value) {
                return value == testcase.val;
            };
            std::function<bool(std::string_view)> f = check;
            for (auto& op : ops) {
                switch (op) {
                    case OpType::Equal: {
                        f = [&](std::string_view value) {
                            return value == testcase.val;
                        };
                        break;
                    }
                    case OpType::NotEqual: {
                        f = [&](std::string_view value) {
                            return value != testcase.val;
                        };
                        break;
                    }
                    case OpType::GreaterEqual: {
                        f = [&](std::string_view value) {
                            return value >= testcase.val;
                        };
                        break;
                    }
                    case OpType::GreaterThan: {
                        f = [&](std::string_view value) {
                            return value > testcase.val;
                        };
                        break;
                    }
                    case OpType::LessEqual: {
                        f = [&](std::string_view value) {
                            return value <= testcase.val;
                        };
                        break;
                    }
                    case OpType::LessThan: {
                        f = [&](std::string_view value) {
                            return value < testcase.val;
                        };
                        break;
                    }
                    default: {
                        ThrowInfo(Unsupported, "unsupported range node");
                    }
                }

                auto pointer = milvus::Json::pointer(testcase.nested_path);
                proto::plan::GenericValue value;
                value.set_string_val(testcase.val);
                auto expr =
                    std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
                        milvus::expr::ColumnInfo(
                            json_fid, DataType::JSON, testcase.nested_path),
                        op,
                        value,
                        std::vector<proto::plan::GenericValue>{});
                auto plan = std::make_shared<plan::FilterBitsNode>(
                    DEFAULT_PLANNODE_ID, expr);
                auto final = ExecuteQueryExpr(
                    plan, seg_promote, N * num_iters, MAX_TIMESTAMP);
                EXPECT_EQ(final.size(), N * num_iters);

                // specify some offsets and do scalar filtering on these offsets
                milvus::exec::OffsetVector offsets;
                offsets.reserve(N * num_iters / 2);
                for (auto i = 0; i < N * num_iters; ++i) {
                    if (i % 2 == 0) {
                        offsets.emplace_back(i);
                    }
                }
                auto col_vec = milvus::test::gen_filter_res(plan.get(),
                                                            seg_promote,
                                                            N * num_iters,
                                                            MAX_TIMESTAMP,
                                                            &offsets);
                BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
                EXPECT_EQ(view.size(), N * num_iters / 2);

                for (int i = 0; i < N * num_iters; ++i) {
                    auto ans = final[i];

                    auto val =
                        milvus::Json(simdjson::padded_string(json_col[i]))
                            .template at<std::string_view>(pointer)
                            .value();
                    auto ref = f(val);
                    ASSERT_EQ(ans, ref);
                    if (i % 2 == 0) {
                        ASSERT_EQ(view[int(i / 2)], ref);
                    }
                }
            }
        }
    }

    struct TestArrayCase {
        proto::plan::GenericValue val;
        std::vector<std::string> nested_path;
    };

    proto::plan::GenericValue value;
    auto* arr = value.mutable_array_val();
    arr->set_same_type(true);
    proto::plan::GenericValue int_val1;
    int_val1.set_int64_val(int64_t(1));
    arr->add_array()->CopyFrom(int_val1);

    proto::plan::GenericValue int_val2;
    int_val2.set_int64_val(int64_t(2));
    arr->add_array()->CopyFrom(int_val2);

    proto::plan::GenericValue int_val3;
    int_val3.set_int64_val(int64_t(3));
    arr->add_array()->CopyFrom(int_val3);

    std::vector<TestArrayCase> array_cases = {{value, {"array"}}};
    for (const auto& testcase : array_cases) {
        auto check = [&](OpType op) {
            if (testcase.nested_path[0] == "array" && op == OpType::Equal) {
                return true;
            }
            return false;
        };
        for (auto& op : ops) {
            auto pointer = milvus::Json::pointer(testcase.nested_path);
            auto expr = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
                milvus::expr::ColumnInfo(
                    json_fid, DataType::JSON, testcase.nested_path),
                op,
                testcase.val,
                std::vector<proto::plan::GenericValue>{});
            BitsetType final;
            auto plan = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, expr);
            final = ExecuteQueryExpr(
                plan, seg_promote, N * num_iters, MAX_TIMESTAMP);
            EXPECT_EQ(final.size(), N * num_iters);

            // specify some offsets and do scalar filtering on these offsets
            milvus::exec::OffsetVector offsets;
            offsets.reserve(N * num_iters / 2);
            for (auto i = 0; i < N * num_iters; ++i) {
                if (i % 2 == 0) {
                    offsets.emplace_back(i);
                }
            }
            auto col_vec = milvus::test::gen_filter_res(plan.get(),
                                                        seg_promote,
                                                        N * num_iters,
                                                        MAX_TIMESTAMP,
                                                        &offsets);
            BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
            EXPECT_EQ(view.size(), N * num_iters / 2);

            for (int i = 0; i < N * num_iters; ++i) {
                auto ans = final[i];
                auto ref = check(op);
                ASSERT_EQ(ans, ref) << "@" << i << "op" << op;
                if (i % 2 == 0) {
                    ASSERT_EQ(view[int(i / 2)], ref) << "@" << i << "op" << op;
                }
            }
        }
    }
}

TEST_P(ExprTest, TestUnaryRangeJsonNullable) {
    struct Testcase {
        int64_t val;
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{{10, {"int"}},
                                    {20, {"int"}},
                                    {30, {"int"}},
                                    {40, {"int"}},
                                    {1, {"array", "0"}},
                                    {2, {"array", "1"}},
                                    {3, {"array", "2"}}};

    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    FixedVector<bool> valid_data_col;
    int num_iters = 1;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_json_col = raw_data.get_col<std::string>(json_fid);
        valid_data_col = raw_data.get_col_valid(json_fid);

        json_col.insert(
            json_col.end(), new_json_col.begin(), new_json_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    query::ExecPlanNodeVisitor visitor(*seg_promote, MAX_TIMESTAMP);
    std::vector<OpType> ops{
        OpType::Equal,
        OpType::NotEqual,
        OpType::GreaterThan,
        OpType::GreaterEqual,
        OpType::LessThan,
        OpType::LessEqual,
    };
    for (const auto& testcase : testcases) {
        auto check = [&](int64_t value, bool valid) {
            return value == testcase.val;
        };
        std::function<bool(int64_t, bool)> f = check;
        for (auto& op : ops) {
            switch (op) {
                case OpType::Equal: {
                    f = [&](int64_t value, bool valid) {
                        if (!valid) {
                            return false;
                        }
                        return value == testcase.val;
                    };
                    break;
                }
                case OpType::NotEqual: {
                    f = [&](int64_t value, bool valid) {
                        if (!valid) {
                            return false;
                        }
                        return value != testcase.val;
                    };
                    break;
                }
                case OpType::GreaterEqual: {
                    f = [&](int64_t value, bool valid) {
                        if (!valid) {
                            return false;
                        }
                        return value >= testcase.val;
                    };
                    break;
                }
                case OpType::GreaterThan: {
                    f = [&](int64_t value, bool valid) {
                        if (!valid) {
                            return false;
                        }
                        return value > testcase.val;
                    };
                    break;
                }
                case OpType::LessEqual: {
                    f = [&](int64_t value, bool valid) {
                        if (!valid) {
                            return false;
                        }
                        return value <= testcase.val;
                    };
                    break;
                }
                case OpType::LessThan: {
                    f = [&](int64_t value, bool valid) {
                        if (!valid) {
                            return false;
                        }
                        return value < testcase.val;
                    };
                    break;
                }
                default: {
                    ThrowInfo(Unsupported, "unsupported range node");
                }
            }

            auto pointer = milvus::Json::pointer(testcase.nested_path);
            proto::plan::GenericValue value;
            value.set_int64_val(testcase.val);
            auto expr = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
                milvus::expr::ColumnInfo(
                    json_fid, DataType::JSON, testcase.nested_path),
                op,
                value,
                std::vector<proto::plan::GenericValue>{});
            BitsetType final;
            auto plan = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, expr);
            final = ExecuteQueryExpr(
                plan, seg_promote, N * num_iters, MAX_TIMESTAMP);
            EXPECT_EQ(final.size(), N * num_iters);

            // specify some offsets and do scalar filtering on these offsets
            milvus::exec::OffsetVector offsets;
            offsets.reserve(N * num_iters / 2);
            for (auto i = 0; i < N * num_iters; ++i) {
                if (i % 2 == 0) {
                    offsets.emplace_back(i);
                }
            }
            auto col_vec = milvus::test::gen_filter_res(plan.get(),
                                                        seg_promote,
                                                        N * num_iters,
                                                        MAX_TIMESTAMP,
                                                        &offsets);
            BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
            EXPECT_EQ(view.size(), N * num_iters / 2);

            for (int i = 0; i < N * num_iters; ++i) {
                auto ans = final[i];
                if (testcase.nested_path[0] == "int") {
                    auto val =
                        milvus::Json(simdjson::padded_string(json_col[i]))
                            .template at<int64_t>(pointer)
                            .value();
                    auto ref = f(val, valid_data_col[i]);
                    ASSERT_EQ(ans, ref);
                    if (i % 2 == 0) {
                        ASSERT_EQ(view[int(i / 2)], ref);
                    }
                } else {
                    auto val =
                        milvus::Json(simdjson::padded_string(json_col[i]))
                            .template at<double>(pointer)
                            .value();
                    auto ref = f(val, valid_data_col[i]);
                    ASSERT_EQ(ans, ref);
                    if (i % 2 == 0) {
                        ASSERT_EQ(view[int(i / 2)], ref);
                    }
                }
            }
        }
    }

    struct TestArrayCase {
        proto::plan::GenericValue val;
        std::vector<std::string> nested_path;
    };

    proto::plan::GenericValue value;
    auto* arr = value.mutable_array_val();
    arr->set_same_type(true);
    proto::plan::GenericValue int_val1;
    int_val1.set_int64_val(int64_t(1));
    arr->add_array()->CopyFrom(int_val1);

    proto::plan::GenericValue int_val2;
    int_val2.set_int64_val(int64_t(2));
    arr->add_array()->CopyFrom(int_val2);

    proto::plan::GenericValue int_val3;
    int_val3.set_int64_val(int64_t(3));
    arr->add_array()->CopyFrom(int_val3);

    std::vector<TestArrayCase> array_cases = {{value, {"array"}}};
    for (const auto& testcase : array_cases) {
        auto check = [&](OpType op, bool valid) {
            if (!valid) {
                return false;
            }
            if (testcase.nested_path[0] == "array" && op == OpType::Equal) {
                return true;
            }
            return false;
        };
        for (auto& op : ops) {
            auto pointer = milvus::Json::pointer(testcase.nested_path);
            auto expr = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
                milvus::expr::ColumnInfo(
                    json_fid, DataType::JSON, testcase.nested_path),
                op,
                testcase.val,
                std::vector<proto::plan::GenericValue>{});
            BitsetType final;
            auto plan = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, expr);
            final = ExecuteQueryExpr(
                plan, seg_promote, N * num_iters, MAX_TIMESTAMP);
            EXPECT_EQ(final.size(), N * num_iters);

            for (int i = 0; i < N * num_iters; ++i) {
                auto ans = final[i];
                auto ref = check(op, valid_data_col[i]);
                ASSERT_EQ(ans, ref) << "@" << i << "op" << op;
            }
        }
    }
}

TEST(ExprJsonTermTest, PreciseFloatBoundAndExactTermNumericConversion) {
    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(i64_fid);

    const std::vector<std::string> json_rows = {
        R"({"a": 9007199254740991})",  // 0: 2^53 - 1
        R"({"a": 9007199254740992})",  // 1: 2^53
        R"({"a": 9007199254740993})",  // 2: 2^53 + 1
        R"({"a": 1})",                 // 3: int64 1
        R"({"a": 1.5})",               // 4: double 1.5
        R"({"a": 1e300})",             // 5: double > INT64_MAX
        R"({"a": -1e300})",            // 6: double < INT64_MIN
        R"({"a": "str"})",             // 7: string (non-numeric)
        R"({"a": null})",              // 8: json null
        R"({})",                       // 9: missing key
        R"({"a": 100000000000000000000})",  // 10: unquoted integer > UINT64_MAX (1e20)
        R"({"a": -100000000000000000000})",  // 11: unquoted integer < INT64_MIN (-1e20)
    };
    const int N = static_cast<int>(json_rows.size());

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    auto raw_data = DataGen(schema, N, 0);
    bool replaced = false;
    for (int i = 0; i < raw_data.raw_->fields_data_size(); ++i) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != json_fid.get()) {
            continue;
        }
        auto* json_data = field_data->mutable_scalars()->mutable_json_data();
        json_data->clear_data();
        for (const auto& row : json_rows) {
            json_data->add_data(row);
        }
        replaced = true;
        break;
    }
    ASSERT_TRUE(replaced);

    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                std::make_shared<InsertRecordProto>(*raw_data.raw_));

    auto col = expr::ColumnInfo(json_fid, DataType::JSON, {"a"});
    auto eval_expr = [&](const expr::TypedExprPtr& expr) {
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        return ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    };
    auto make_double = [](double v) {
        proto::plan::GenericValue val;
        val.set_float_val(v);
        return val;
    };
    auto make_int64 = [](int64_t v) {
        proto::plan::GenericValue val;
        val.set_int64_val(v);
        return val;
    };

    constexpr double kTwoPow53 = 9007199254740992.0;

    // UnaryRangeExpr with kFloatVal(2^53) must distinguish 2^53 from 2^53 + 1.
    auto unary_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        col,
        proto::plan::OpType::Equal,
        make_double(kTwoPow53),
        std::vector<proto::plan::GenericValue>{});
    auto bin_eq = std::make_shared<expr::BinaryRangeFilterExpr>(
        col, make_double(kTwoPow53), make_double(kTwoPow53), true, true);
    auto unary_eq_res = eval_expr(unary_eq);
    auto bin_eq_res = eval_expr(bin_eq);
    for (int i = 0; i < N; ++i) {
        EXPECT_EQ(unary_eq_res[i], bin_eq_res[i]) << "row " << i;
    }
    EXPECT_FALSE(unary_eq_res[0]);
    EXPECT_TRUE(unary_eq_res[1]);
    EXPECT_FALSE(unary_eq_res[2]);

    auto unary_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
        col,
        proto::plan::OpType::GreaterThan,
        make_double(kTwoPow53),
        std::vector<proto::plan::GenericValue>{});
    auto unary_gt_res = eval_expr(unary_gt);
    EXPECT_FALSE(unary_gt_res[0]);
    EXPECT_FALSE(unary_gt_res[1]);
    EXPECT_TRUE(unary_gt_res[2]);  // 2^53 + 1 > 2^53.0
    EXPECT_TRUE(unary_gt_res[5]);  // 1e300 > 2^53.0
    EXPECT_FALSE(unary_gt_res[7]);
    EXPECT_FALSE(unary_gt_res[8]);
    EXPECT_FALSE(unary_gt_res[9]);

    auto unary_ne = std::make_shared<expr::UnaryRangeFilterExpr>(
        col,
        proto::plan::OpType::NotEqual,
        make_double(kTwoPow53),
        std::vector<proto::plan::GenericValue>{});
    auto unary_ne_res = eval_expr(unary_ne);
    EXPECT_TRUE(unary_ne_res[0]);
    EXPECT_FALSE(unary_ne_res[1]);
    EXPECT_TRUE(unary_ne_res[2]);  // 2^53 + 1 != 2^53.0
    EXPECT_FALSE(unary_ne_res[7]);
    EXPECT_FALSE(unary_ne_res[8]);
    EXPECT_FALSE(unary_ne_res[9]);

    // TermExpr with double IN list [1.5, 2^53.0] must not match int64 2^53 + 1.
    auto double_term = std::make_shared<expr::TermFilterExpr>(
        col,
        std::vector<proto::plan::GenericValue>{make_double(1.5),
                                               make_double(kTwoPow53)},
        false);
    auto double_term_res = eval_expr(double_term);
    EXPECT_FALSE(double_term_res[0]);
    EXPECT_TRUE(double_term_res[1]);
    EXPECT_FALSE(double_term_res[2]);
    EXPECT_FALSE(double_term_res[3]);
    EXPECT_TRUE(double_term_res[4]);
    EXPECT_FALSE(double_term_res[7]);
    EXPECT_FALSE(double_term_res[8]);
    EXPECT_FALSE(double_term_res[9]);

    auto not_double_term = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, double_term);
    auto not_double_term_res = eval_expr(not_double_term);
    EXPECT_TRUE(not_double_term_res[0]);
    EXPECT_FALSE(not_double_term_res[1]);
    EXPECT_TRUE(not_double_term_res[2]);
    EXPECT_TRUE(not_double_term_res[3]);
    EXPECT_FALSE(not_double_term_res[4]);
    EXPECT_FALSE(not_double_term_res[7]);  // string -> UNKNOWN
    EXPECT_FALSE(not_double_term_res[8]);  // null -> UNKNOWN
    EXPECT_FALSE(not_double_term_res[9]);  // missing -> UNKNOWN

    // TermExpr with int64 IN list [1, 2] must handle out-of-range doubles safely.
    auto int_term = std::make_shared<expr::TermFilterExpr>(
        col,
        std::vector<proto::plan::GenericValue>{make_int64(1), make_int64(2)},
        false);
    auto int_term_res = eval_expr(int_term);
    EXPECT_FALSE(int_term_res[0]);
    EXPECT_TRUE(int_term_res[3]);
    EXPECT_FALSE(int_term_res[4]);
    EXPECT_FALSE(int_term_res[5]);
    EXPECT_FALSE(int_term_res[6]);
    EXPECT_FALSE(int_term_res[7]);
    EXPECT_FALSE(int_term_res[8]);
    EXPECT_FALSE(int_term_res[9]);

    auto not_int_term = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, int_term);
    auto not_int_term_res = eval_expr(not_int_term);
    EXPECT_FALSE(not_int_term_res[3]);
    EXPECT_TRUE(not_int_term_res[4]);   // 1.5 is numeric and not in [1, 2]
    EXPECT_TRUE(not_int_term_res[5]);   // 1e300 is numeric and not in [1, 2]
    EXPECT_TRUE(not_int_term_res[6]);   // -1e300 is numeric and not in [1, 2]
    EXPECT_FALSE(not_int_term_res[7]);  // string -> UNKNOWN
    EXPECT_FALSE(not_int_term_res[8]);  // null -> UNKNOWN
    EXPECT_FALSE(not_int_term_res[9]);  // missing -> UNKNOWN
    EXPECT_TRUE(not_int_term_res[10]);  // 100000000000000000000 is numeric
    EXPECT_TRUE(not_int_term_res[11]);  // -100000000000000000000 is numeric

    // Unquoted integers exceeding uint64_t / int64_t trigger BIGINT_ERROR in
    // simdjson::at_numeric() and must fall back to double rather than UNKNOWN.
    auto bigint_double_term = std::make_shared<expr::TermFilterExpr>(
        col,
        std::vector<proto::plan::GenericValue>{make_double(1e20),
                                               make_double(2.5)},
        false);
    auto bigint_double_term_res = eval_expr(bigint_double_term);
    EXPECT_TRUE(bigint_double_term_res[10]);
    EXPECT_FALSE(bigint_double_term_res[11]);

    auto other_double_term = std::make_shared<expr::TermFilterExpr>(
        col,
        std::vector<proto::plan::GenericValue>{make_double(2.5),
                                               make_double(3.5)},
        false);
    auto not_other_double_term = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, other_double_term);
    auto not_other_double_term_res = eval_expr(not_other_double_term);
    EXPECT_TRUE(not_other_double_term_res[10]);
    EXPECT_TRUE(not_other_double_term_res[11]);
    EXPECT_FALSE(not_other_double_term_res[7]);
    EXPECT_FALSE(not_other_double_term_res[8]);
    EXPECT_FALSE(not_other_double_term_res[9]);

    auto unary_eq_1e20 = std::make_shared<expr::UnaryRangeFilterExpr>(
        col,
        proto::plan::OpType::Equal,
        make_double(1e20),
        std::vector<proto::plan::GenericValue>{});
    auto unary_eq_1e20_res = eval_expr(unary_eq_1e20);
    EXPECT_TRUE(unary_eq_1e20_res[10]);
    EXPECT_FALSE(unary_eq_1e20_res[11]);

    EXPECT_TRUE(unary_gt_res[10]);
    EXPECT_FALSE(unary_gt_res[11]);

    auto unary_lt_neg_two_pow53 = std::make_shared<expr::UnaryRangeFilterExpr>(
        col,
        proto::plan::OpType::LessThan,
        make_double(-kTwoPow53),
        std::vector<proto::plan::GenericValue>{});
    auto unary_lt_neg_two_pow53_res = eval_expr(unary_lt_neg_two_pow53);
    EXPECT_FALSE(unary_lt_neg_two_pow53_res[10]);
    EXPECT_TRUE(unary_lt_neg_two_pow53_res[11]);

    auto unary_gt_1 = std::make_shared<expr::UnaryRangeFilterExpr>(
        col,
        proto::plan::OpType::GreaterThan,
        make_int64(1),
        std::vector<proto::plan::GenericValue>{});
    auto unary_gt_1_res = eval_expr(unary_gt_1);
    EXPECT_TRUE(unary_gt_1_res[10]);
    EXPECT_FALSE(unary_gt_1_res[11]);

    auto unary_lt_1 = std::make_shared<expr::UnaryRangeFilterExpr>(
        col,
        proto::plan::OpType::LessThan,
        make_int64(1),
        std::vector<proto::plan::GenericValue>{});
    auto unary_lt_1_res = eval_expr(unary_lt_1);
    EXPECT_FALSE(unary_lt_1_res[10]);
    EXPECT_TRUE(unary_lt_1_res[11]);

    auto bin_0_to_1e20 = std::make_shared<expr::BinaryRangeFilterExpr>(
        col, make_int64(0), make_double(1e20), false, true);
    auto bin_0_to_1e20_res = eval_expr(bin_0_to_1e20);
    EXPECT_TRUE(bin_0_to_1e20_res[10]);
    EXPECT_FALSE(bin_0_to_1e20_res[11]);

    auto bin_0_to_10 = std::make_shared<expr::BinaryRangeFilterExpr>(
        col, make_int64(0), make_int64(10), false, false);
    auto not_bin_0_to_10 = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, bin_0_to_10);
    auto not_bin_0_to_10_res = eval_expr(not_bin_0_to_10);
    EXPECT_TRUE(not_bin_0_to_10_res[10]);
    EXPECT_TRUE(not_bin_0_to_10_res[11]);
    EXPECT_FALSE(not_bin_0_to_10_res[7]);
    EXPECT_FALSE(not_bin_0_to_10_res[8]);
    EXPECT_FALSE(not_bin_0_to_10_res[9]);
}

TEST(ExprJsonTermTest,
     BitwiseOutOfInt64RangeReturnsUnknownWithoutFloatCastOverflow) {
    auto schema = std::make_shared<Schema>();
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(i64_fid);

    const std::vector<std::string> json_rows = {
        R"({"a": 4})",                     // 0: int64 even
        R"({"a": 5})",                     // 1: int64 odd
        R"({"a": 6.0})",                   // 2: double in int64 range
        R"({"a": -9223372036854775808})",  // 3: INT64_MIN (exact)
        R"({"a": 9223372036854775807})",   // 4: INT64_MAX (exact)
        R"({"a": 9223372036854775808})",  // 5: 2^63 (uint64 -> double overflow)
        R"({"a": 100000000000000000001})",  // 6: > UINT64_MAX (BIGINT_ERROR -> 1e20)
        R"({"a": -100000000000000000001})",  // 7: < INT64_MIN (BIGINT_ERROR -> -1e20)
        R"({"a": 1e20})",                    // 8: double > INT64_MAX
    };
    const int N = static_cast<int>(json_rows.size());

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    auto raw_data = DataGen(schema, N, 0);
    bool replaced = false;
    for (int i = 0; i < raw_data.raw_->fields_data_size(); ++i) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != json_fid.get()) {
            continue;
        }
        auto* json_data = field_data->mutable_scalars()->mutable_json_data();
        json_data->clear_data();
        for (const auto& row : json_rows) {
            json_data->add_data(row);
        }
        replaced = true;
        break;
    }
    ASSERT_TRUE(replaced);

    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                std::make_shared<InsertRecordProto>(*raw_data.raw_));

    auto col = expr::ColumnInfo(json_fid, DataType::JSON, {"a"});
    auto eval_expr = [&](const expr::TypedExprPtr& expr) {
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        return ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    };
    auto make_int64 = [](int64_t v) {
        proto::plan::GenericValue val;
        val.set_int64_val(v);
        return val;
    };
    auto make_double = [](double v) {
        proto::plan::GenericValue val;
        val.set_float_val(v);
        return val;
    };

    // (json["a"] & 1) == 0 and NOT((json["a"] & 1) == 0):
    // rows 5..8 are out of int64_t range and must stay 3VL UNKNOWN (false under both).
    auto bitand_eq_0 = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        col,
        proto::plan::OpType::Equal,
        proto::plan::ArithOpType::BitAnd,
        make_int64(0),
        make_int64(1));
    auto res = eval_expr(bitand_eq_0);
    EXPECT_TRUE(res[0]);   // 4 & 1 == 0
    EXPECT_FALSE(res[1]);  // 5 & 1 == 1
    EXPECT_TRUE(res[2]);   // 6.0 & 1 == 0
    EXPECT_TRUE(res[3]);   // INT64_MIN & 1 == 0
    EXPECT_FALSE(res[4]);  // INT64_MAX & 1 == 1
    EXPECT_FALSE(res[5]);
    EXPECT_FALSE(res[6]);
    EXPECT_FALSE(res[7]);
    EXPECT_FALSE(res[8]);

    auto not_bitand_eq_0 = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, bitand_eq_0);
    auto not_res = eval_expr(not_bitand_eq_0);
    EXPECT_FALSE(not_res[0]);
    EXPECT_TRUE(not_res[1]);
    EXPECT_FALSE(not_res[2]);
    EXPECT_FALSE(not_res[3]);
    EXPECT_TRUE(not_res[4]);
    EXPECT_FALSE(not_res[5]);  // UNKNOWN
    EXPECT_FALSE(not_res[6]);  // UNKNOWN
    EXPECT_FALSE(not_res[7]);  // UNKNOWN
    EXPECT_FALSE(not_res[8]);  // UNKNOWN

    // Also cover BitOr, BitXor, Shl, Shr and float comparison target value.
    for (auto op : {proto::plan::ArithOpType::BitOr,
                    proto::plan::ArithOpType::BitXor,
                    proto::plan::ArithOpType::Shl,
                    proto::plan::ArithOpType::Shr}) {
        auto arith_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            col,
            proto::plan::OpType::NotEqual,
            op,
            make_int64(-12345),
            make_int64(1));
        auto arith_res = eval_expr(arith_expr);
        EXPECT_TRUE(arith_res[0]);
        EXPECT_TRUE(arith_res[1]);
        EXPECT_TRUE(arith_res[2]);
        EXPECT_FALSE(arith_res[5]);
        EXPECT_FALSE(arith_res[6]);
        EXPECT_FALSE(arith_res[7]);
        EXPECT_FALSE(arith_res[8]);
    }

    auto bitand_float_val = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        col,
        proto::plan::OpType::Equal,
        proto::plan::ArithOpType::BitAnd,
        make_double(0.0),
        make_int64(1));
    auto float_res = eval_expr(bitand_float_val);
    EXPECT_TRUE(float_res[0]);
    EXPECT_FALSE(float_res[1]);
    EXPECT_TRUE(float_res[2]);
    EXPECT_TRUE(float_res[3]);
    EXPECT_FALSE(float_res[4]);
    EXPECT_FALSE(float_res[5]);
    EXPECT_FALSE(float_res[6]);
    EXPECT_FALSE(float_res[7]);
    EXPECT_FALSE(float_res[8]);
}
