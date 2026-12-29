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
#include <simdjson.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <ratio>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_set>
#include <vector>

#include "ExprTestBase.h"
#include "bitset/bitset.h"
#include "common/IndexMeta.h"
#include "common/Json.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/Vector.h"
#include "common/protobuf_utils.h"
#include "exec/expression/EvalCtx.h"
#include "gtest/gtest.h"
#include "knowhere/comp/index_param.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "simdjson/error.h"
#include "simdjson/padded_string.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/storage_test_utils.h"

EXPR_TEST_INSTANTIATE();

TEST_P(ExprTest, TestTermJson) {
    struct Testcase {
        std::string expr;
        std::vector<int64_t> term;
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{
        {R"(json["int"] in [1, 2, 3, 4])", {1, 2, 3, 4}, {"int"}},
        {R"(json["int"] in [10, 100, 1000, 10000])",
         {10, 100, 1000, 10000},
         {"int"}},
        {R"(json["int"] in [100, 10000, 9999, 444])",
         {100, 10000, 9999, 444},
         {"int"}},
        {R"(json["int"] in [23, 42, 66, 17, 25])",
         {23, 42, 66, 17, 25},
         {"int"}},
    };

    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    int num_iters = 100;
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
    SetSchema(schema);
    for (auto testcase : testcases) {
        auto check = [&](int64_t value) {
            std::unordered_set<int64_t> term_set(testcase.term.begin(),
                                                 testcase.term.end());
            return term_set.find(value) != term_set.end();
        };
        auto pointer = milvus::Json::pointer(testcase.nested_path);
        auto plan_str = create_search_plan_from_expr(testcase.expr);
        auto plan =
            CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
        BitsetType final;
        final = ExecuteQueryExpr(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0],
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        offsets.reserve(N * num_iters / 2);
        for (auto i = 0; i < N * num_iters; ++i) {
            if (i % 2 == 0) {
                offsets.emplace_back(i);
            }
        }
        auto col_vec = milvus::test::gen_filter_res(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0].get(),
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP,
            &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), N * num_iters / 2);

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];
            auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                           .template at<int64_t>(pointer)
                           .value();
            auto ref = check(val);
            ASSERT_EQ(ans, ref);
            if (i % 2 == 0) {
                ASSERT_EQ(view[int(i / 2)], ref);
            }
        }
    }
}

TEST_P(ExprTest, TestTermJsonNullable) {
    struct Testcase {
        std::string expr;
        std::vector<int64_t> term;
        std::vector<std::string> nested_path;
    };
    std::vector<Testcase> testcases{
        {R"(json["int"] in [1, 2, 3, 4])", {1, 2, 3, 4}, {"int"}},
        {R"(json["int"] in [10, 100, 1000, 10000])",
         {10, 100, 1000, 10000},
         {"int"}},
        {R"(json["int"] in [100, 10000, 9999, 444])",
         {100, 10000, 9999, 444},
         {"int"}},
        {R"(json["int"] in [23, 42, 66, 17, 25])",
         {23, 42, 66, 17, 25},
         {"int"}},
    };

    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<std::string> json_col;
    FixedVector<bool> valid_data_col;
    int num_iters = 100;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_json_col = raw_data.get_col<std::string>(json_fid);
        auto new_valid_data_col = raw_data.get_col_valid(json_fid);

        json_col.insert(
            json_col.end(), new_json_col.begin(), new_json_col.end());
        valid_data_col.insert(valid_data_col.end(),
                              new_valid_data_col.begin(),
                              new_valid_data_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    SetSchema(schema);
    for (auto testcase : testcases) {
        auto check = [&](int64_t value, bool valid) {
            if (!valid) {
                return false;
            }
            std::unordered_set<int64_t> term_set(testcase.term.begin(),
                                                 testcase.term.end());
            return term_set.find(value) != term_set.end();
        };
        auto pointer = milvus::Json::pointer(testcase.nested_path);
        auto plan_str = create_search_plan_from_expr(testcase.expr);
        auto plan =
            CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
        BitsetType final;
        final = ExecuteQueryExpr(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0],
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        offsets.reserve(N * num_iters / 2);
        for (auto i = 0; i < N * num_iters; ++i) {
            if (i % 2 == 0) {
                offsets.emplace_back(i);
            }
        }
        auto col_vec = milvus::test::gen_filter_res(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0].get(),
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP,
            &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), N * num_iters / 2);

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];
            auto val = milvus::Json(simdjson::padded_string(json_col[i]))
                           .template at<int64_t>(pointer)
                           .value();
            auto ref = check(val, valid_data_col[i]);
            ASSERT_EQ(ans, ref);
            if (i % 2 == 0) {
                ASSERT_EQ(view[int(i / 2)], ref);
            }
        }
    }
}

TEST_P(ExprTest, TestTerm) {
    // Build a term expression for values 2000..2999
    auto vec_2k_3k_expr = [] {
        std::string buf = "age in [";
        for (int i = 2000; i < 3000; ++i) {
            if (i > 2000)
                buf += ", ";
            buf += std::to_string(i);
        }
        buf += "]";
        return buf;
    }();

    std::vector<std::tuple<std::string, std::function<bool(int)>>> testcases = {
        {"age in [2000, 3000]", [](int v) { return v == 2000 || v == 3000; }},
        {"age in [2000]", [](int v) { return v == 2000; }},
        {"age in [3000]", [](int v) { return v == 3000; }},
        {"age in []", [](int v) { return false; }},
        {vec_2k_3k_expr, [](int v) { return 2000 <= v && v < 3000; }},
    };

    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    auto i64_fid = schema->AddDebugField("age", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<int> age_col;
    int num_iters = 100;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_age_col = raw_data.get_col<int>(i64_fid);
        age_col.insert(age_col.end(), new_age_col.begin(), new_age_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }

    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    SetSchema(schema);
    for (auto [expr_str, ref_func] : testcases) {
        auto plan_str = create_search_plan_from_expr(expr_str);
        auto plan =
            CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
        BitsetType final;
        final = ExecuteQueryExpr(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0],
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        for (auto i = 0; i < std::min(N * num_iters, 10); ++i) {
            offsets.emplace_back(i);
        }
        auto col_vec = milvus::test::gen_filter_res(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0].get(),
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP,
            &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), std::min(N * num_iters, 10));

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];

            auto val = age_col[i];
            auto ref = ref_func(val);
            ASSERT_EQ(ans, ref) << expr_str << "@" << i << "!!" << val;
            if (i < std::min(N * num_iters, 10)) {
                ASSERT_EQ(view[i], ref) << expr_str << "@" << i << "!!" << val;
            }
        }
    }
}

TEST_P(ExprTest, TestTermNullable) {
    // Build a term expression for values 2000..2999
    auto vec_2k_3k_expr = [] {
        std::string buf = "nullable in [";
        for (int i = 2000; i < 3000; ++i) {
            if (i > 2000)
                buf += ", ";
            buf += std::to_string(i);
        }
        buf += "]";
        return buf;
    }();

    std::vector<std::tuple<std::string, std::function<bool(int, bool)>>>
        testcases = {
            {"nullable in [2000, 3000]",
             [](int v, bool valid) {
                 if (!valid) {
                     return false;
                 }
                 return v == 2000 || v == 3000;
             }},
            {"nullable in [2000]",
             [](int v, bool valid) {
                 if (!valid) {
                     return false;
                 }
                 return v == 2000;
             }},
            {"nullable in [3000]",
             [](int v, bool valid) {
                 if (!valid) {
                     return false;
                 }
                 return v == 3000;
             }},
            {"nullable in []",
             [](int v, bool valid) {
                 if (!valid) {
                     return false;
                 }
                 return false;
             }},
            {vec_2k_3k_expr,
             [](int v, bool valid) {
                 if (!valid) {
                     return false;
                 }
                 return 2000 <= v && v < 3000;
             }},
        };

    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    auto i64_fid = schema->AddDebugField("age", DataType::INT64);
    auto nullable_fid =
        schema->AddDebugField("nullable", DataType::INT64, true);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<int> nullable_col;
    FixedVector<bool> valid_data_col;
    int num_iters = 100;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_nullable_col = raw_data.get_col<int>(nullable_fid);
        auto new_valid_data_col = raw_data.get_col_valid(nullable_fid);
        valid_data_col.insert(valid_data_col.end(),
                              new_valid_data_col.begin(),
                              new_valid_data_col.end());
        nullable_col.insert(nullable_col.end(),
                            new_nullable_col.begin(),
                            new_nullable_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }

    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    SetSchema(schema);
    for (auto [expr_str, ref_func] : testcases) {
        auto plan_str = create_search_plan_from_expr(expr_str);
        auto plan =
            CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
        BitsetType final;
        final = ExecuteQueryExpr(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0],
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // specify some offsets and do scalar filtering on these offsets
        milvus::exec::OffsetVector offsets;
        for (auto i = 0; i < std::min(N * num_iters, 10); ++i) {
            offsets.emplace_back(i);
        }
        auto col_vec = milvus::test::gen_filter_res(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0].get(),
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP,
            &offsets);
        BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
        EXPECT_EQ(view.size(), std::min(N * num_iters, 10));

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];

            auto val = nullable_col[i];
            auto ref = ref_func(val, valid_data_col[i]);
            ASSERT_EQ(ans, ref) << expr_str << "@" << i << "!!" << val;
            if (i < std::min(N * num_iters, 10)) {
                ASSERT_EQ(view[i], ref) << expr_str << "@" << i << "!!" << val;
            }
        }
    }
}

// Verify that TermExpr supports TIMESTAMPTZ data type (stored as int64).
// Before the fix, TermExpr.cpp had no case for DataType::TIMESTAMPTZ,
// which caused "unsupported data type: TIMESTAMPTZ" when any term/IN
// expression was executed on a Timestamptz field.
TEST_P(ExprTest, TestTermTimestamptz) {
    std::vector<std::tuple<std::string, std::function<bool(int64_t)>>>
        testcases = {
            {"ts in [100, 200]",
             [](int64_t v) { return v == 100 || v == 200; }},
            {"ts in [100]", [](int64_t v) { return v == 100; }},
            {"ts in []", [](int64_t v) { return false; }},
            {"ts in [0, 1, 2, 3, 4, 5]",
             [](int64_t v) { return v >= 0 && v <= 5; }},
        };

    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("fakevec", data_type, 16, metric_type);
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    auto ts_fid = schema->AddDebugField("ts", DataType::TIMESTAMPTZ);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    std::vector<int64_t> ts_col;
    int num_iters = 1;
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        auto new_ts_col = raw_data.get_col<int64_t>(ts_fid);
        ts_col.insert(ts_col.end(), new_ts_col.begin(), new_ts_col.end());
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }

    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());
    SetSchema(schema);
    for (auto [expr_str, ref_func] : testcases) {
        auto plan_str = create_search_plan_from_expr(expr_str);
        auto plan =
            CreateSearchPlanByExpr(schema, plan_str.data(), plan_str.size());
        BitsetType final;
        final = ExecuteQueryExpr(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0],
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];
            auto val = ts_col[i];
            auto ref = ref_func(val);
            ASSERT_EQ(ans, ref) << expr_str << "@" << i << "!!" << val;
        }
    }
}

TEST(ExprTermNaNTest, EndToEndTermExprWithNaNOnScalarArrayAndJson) {
    auto schema = std::make_shared<Schema>();
    auto id_fid = schema->AddDebugField("id", DataType::INT64);
    auto f32_fid = schema->AddDebugField("f32", DataType::FLOAT, true);
    auto f64_fid = schema->AddDebugField("f64", DataType::DOUBLE, true);
    auto farr_fid =
        schema->AddDebugField("farr", DataType::ARRAY, DataType::FLOAT, true);
    auto json_fid = schema->AddDebugField("json", DataType::JSON, true);
    schema->set_primary_field_id(id_fid);

    // 6 rows covering finite match, finite non-match, legacy stored NaN,
    // out-of-bounds/non-numeric, JSON null, and SQL NULL.
    constexpr int N = 6;
    const float f32_nan = std::numeric_limits<float>::quiet_NaN();
    const double f64_nan = std::numeric_limits<double>::quiet_NaN();

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    auto raw_data = DataGen(schema, N, 7, 0, 1, 3);
    for (int i = 0; i < raw_data.raw_->fields_data_size(); ++i) {
        auto* fd = raw_data.raw_->mutable_fields_data(i);
        if (fd->field_id() == f32_fid.get()) {
            fd->clear_valid_data();
            auto* data =
                fd->mutable_scalars()->mutable_float_data()->mutable_data();
            data->Clear();
            // rows: 0=1.0f, 1=2.0f, 2=NaN, 3=3.0f, 4=4.0f, 5=NULL
            data->Add(1.0f);
            data->Add(2.0f);
            data->Add(f32_nan);
            data->Add(3.0f);
            data->Add(4.0f);
            data->Add(0.0f);
            for (int r = 0; r < N; ++r) {
                fd->add_valid_data(r != 5);
            }
        } else if (fd->field_id() == f64_fid.get()) {
            fd->clear_valid_data();
            auto* data =
                fd->mutable_scalars()->mutable_double_data()->mutable_data();
            data->Clear();
            data->Add(1.0);
            data->Add(2.0);
            data->Add(f64_nan);
            data->Add(3.0);
            data->Add(4.0);
            data->Add(0.0);
            for (int r = 0; r < N; ++r) {
                fd->add_valid_data(r != 5);
            }
        } else if (fd->field_id() == farr_fid.get()) {
            fd->clear_valid_data();
            auto* arrays =
                fd->mutable_scalars()->mutable_array_data()->mutable_data();
            arrays->Clear();
            arrays->Add()->mutable_float_data()->add_data(1.0f);     // 0
            arrays->Add()->mutable_float_data()->add_data(2.0f);     // 1
            arrays->Add()->mutable_float_data()->add_data(f32_nan);  // 2
            arrays->Add();                                           // 3: []
            arrays->Add()->mutable_float_data()->add_data(4.0f);     // 4
            arrays->Add();                                           // 5: NULL
            for (int r = 0; r < N; ++r) {
                fd->add_valid_data(r != 5);
            }
        } else if (fd->field_id() == json_fid.get()) {
            fd->clear_valid_data();
            auto* jdata = fd->mutable_scalars()->mutable_json_data();
            jdata->clear_data();
            jdata->add_data(R"({"a": 1.0})");    // 0
            jdata->add_data(R"({"a": 2.0})");    // 1
            jdata->add_data(R"({"a": "str"})");  // 2: non-numeric -> UNKNOWN
            jdata->add_data(R"({})");            // 3: missing key -> UNKNOWN
            jdata->add_data(R"({"a": null})");   // 4: json null -> UNKNOWN
            jdata->add_data(R"({"a": 1.0})");    // 5: SQL NULL
            for (int r = 0; r < N; ++r) {
                fd->add_valid_data(r != 5);
            }
        }
    }

    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                std::make_shared<InsertRecordProto>(*raw_data.raw_));

    auto make_double = [](double v) {
        proto::plan::GenericValue val;
        val.set_float_val(v);
        return val;
    };
    auto eval_expr = [&](const expr::TypedExprPtr& expr) {
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        return ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    };

    const std::vector<proto::plan::GenericValue> mixed_vals{
        make_double(1.0), make_double(f64_nan)};
    const std::vector<proto::plan::GenericValue> all_nan_vals{
        make_double(f64_nan), make_double(f64_nan)};

    // Scalar FLOAT and DOUBLE: [1.0, NaN] matches row 0 only; [NaN, NaN]
    // matches nothing; under NOT, SQL NULL (row 5) stays false while legacy
    // stored NaN (row 2) is non-NULL and satisfies NOT (NaN IN ...).
    for (const auto& col :
         {expr::ColumnInfo(f32_fid, DataType::FLOAT, {}, true),
          expr::ColumnInfo(f64_fid, DataType::DOUBLE, {}, true)}) {
        auto mixed =
            std::make_shared<expr::TermFilterExpr>(col, mixed_vals, false);
        auto mixed_res = eval_expr(mixed);
        EXPECT_TRUE(mixed_res[0]);
        EXPECT_FALSE(mixed_res[1]);
        EXPECT_FALSE(mixed_res[2]);
        EXPECT_FALSE(mixed_res[3]);
        EXPECT_FALSE(mixed_res[4]);
        EXPECT_FALSE(mixed_res[5]);

        auto not_mixed = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, mixed);
        auto not_mixed_res = eval_expr(not_mixed);
        EXPECT_FALSE(not_mixed_res[0]);
        EXPECT_TRUE(not_mixed_res[1]);
        EXPECT_TRUE(not_mixed_res[2]);
        EXPECT_TRUE(not_mixed_res[3]);
        EXPECT_TRUE(not_mixed_res[4]);
        EXPECT_FALSE(not_mixed_res[5]);  // SQL NULL

        auto all_nan =
            std::make_shared<expr::TermFilterExpr>(col, all_nan_vals, false);
        auto all_nan_res = eval_expr(all_nan);
        for (int r = 0; r < N; ++r) {
            EXPECT_FALSE(all_nan_res[r]) << "row " << r;
        }

        auto not_all_nan = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, all_nan);
        auto not_all_nan_res = eval_expr(not_all_nan);
        for (int r = 0; r < 5; ++r) {
            EXPECT_TRUE(not_all_nan_res[r]) << "row " << r;
        }
        EXPECT_FALSE(not_all_nan_res[5]);  // SQL NULL
    }

    // ARRAY<FLOAT>: out-of-bounds row 3 ([]) and SQL NULL row 5 stay false
    // under NOT; legacy stored [NaN] (row 2) matches neither IN list.
    {
        auto col = expr::ColumnInfo(
            farr_fid, DataType::ARRAY, DataType::FLOAT, {"0"}, true);
        auto mixed =
            std::make_shared<expr::TermFilterExpr>(col, mixed_vals, false);
        auto mixed_res = eval_expr(mixed);
        EXPECT_TRUE(mixed_res[0]);
        for (int r = 1; r < N; ++r) {
            EXPECT_FALSE(mixed_res[r]) << "row " << r;
        }

        auto not_mixed = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, mixed);
        auto not_mixed_res = eval_expr(not_mixed);
        EXPECT_FALSE(not_mixed_res[0]);
        EXPECT_TRUE(not_mixed_res[1]);
        EXPECT_TRUE(not_mixed_res[2]);
        EXPECT_FALSE(not_mixed_res[3]);  // out-of-bounds -> UNKNOWN
        EXPECT_TRUE(not_mixed_res[4]);
        EXPECT_FALSE(not_mixed_res[5]);  // SQL NULL

        auto all_nan =
            std::make_shared<expr::TermFilterExpr>(col, all_nan_vals, false);
        auto not_all_nan = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, all_nan);
        auto all_nan_res = eval_expr(all_nan);
        auto not_all_nan_res = eval_expr(not_all_nan);
        for (int r = 0; r < N; ++r) {
            EXPECT_FALSE(all_nan_res[r]) << "row " << r;
        }
        EXPECT_TRUE(not_all_nan_res[0]);
        EXPECT_TRUE(not_all_nan_res[1]);
        EXPECT_TRUE(not_all_nan_res[2]);
        EXPECT_FALSE(not_all_nan_res[3]);  // out-of-bounds -> UNKNOWN
        EXPECT_TRUE(not_all_nan_res[4]);
        EXPECT_FALSE(not_all_nan_res[5]);  // SQL NULL
    }

    // JSON raw path: string (row 2), missing (row 3), json null (row 4), and
    // SQL NULL (row 5) stay UNKNOWN (false under NOT).
    {
        auto col = expr::ColumnInfo(json_fid, DataType::JSON, {"a"}, true);
        auto mixed =
            std::make_shared<expr::TermFilterExpr>(col, mixed_vals, false);
        auto mixed_res = eval_expr(mixed);
        EXPECT_TRUE(mixed_res[0]);
        for (int r = 1; r < N; ++r) {
            EXPECT_FALSE(mixed_res[r]) << "row " << r;
        }

        auto not_mixed = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, mixed);
        auto not_mixed_res = eval_expr(not_mixed);
        EXPECT_FALSE(not_mixed_res[0]);
        EXPECT_TRUE(not_mixed_res[1]);
        EXPECT_FALSE(not_mixed_res[2]);
        EXPECT_FALSE(not_mixed_res[3]);
        EXPECT_FALSE(not_mixed_res[4]);
        EXPECT_FALSE(not_mixed_res[5]);

        auto all_nan =
            std::make_shared<expr::TermFilterExpr>(col, all_nan_vals, false);
        auto not_all_nan = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, all_nan);
        auto all_nan_res = eval_expr(all_nan);
        auto not_all_nan_res = eval_expr(not_all_nan);
        for (int r = 0; r < N; ++r) {
            EXPECT_FALSE(all_nan_res[r]) << "row " << r;
        }
        EXPECT_TRUE(not_all_nan_res[0]);
        EXPECT_TRUE(not_all_nan_res[1]);
        EXPECT_FALSE(not_all_nan_res[2]);
        EXPECT_FALSE(not_all_nan_res[3]);
        EXPECT_FALSE(not_all_nan_res[4]);
        EXPECT_FALSE(not_all_nan_res[5]);
    }
}

TEST(ExprTermTest, NumericMembershipScanTailAndOffsets) {
    // The parser prepares IN [3, 1, 3] as [1, 3]. Exercise the non-PK
    // executor with that contract, not an invalid binary-search input.
    std::vector<proto::plan::GenericValue> values(2);
    values[0].set_int64_val(1);
    values[1].set_int64_val(3);
    for (auto type : {DataType::INT64, DataType::TIMESTAMPTZ}) {
        SCOPED_TRACE(static_cast<int>(type));
        auto schema = std::make_shared<Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        auto field = schema->AddDebugField("x", type);
        schema->set_primary_field_id(pk);

        // A full SIMD bulk followed by a final 3 in the scalar tail.
        constexpr int N = 65;
        auto rows = DataGen(schema, N);
        for (auto& fd : *rows.raw_->mutable_fields_data()) {
            if (fd.field_id() != field.get()) {
                continue;
            }
            auto* scalars = fd.mutable_scalars();
            auto* data =
                type == DataType::INT64
                    ? scalars->mutable_long_data()->mutable_data()
                    : scalars->mutable_timestamptz_data()->mutable_data();
            ASSERT_EQ(data->size(), N);
            for (int i = 0; i < N; ++i) {
                data->Set(i, i == N - 1 ? 3 : i % 4);
            }
        }
        auto seg = CreateGrowingSegment(schema, empty_index_meta);
        seg->PreInsert(N);
        seg->Insert(0,
                    N,
                    rows.row_ids_.data(),
                    rows.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*rows.raw_));

        auto term = std::make_shared<expr::TermFilterExpr>(
            expr::ColumnInfo(field, type, {}, false), values);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, term);
        auto scan = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(scan.size(), N);
        for (int i = 0; i < N; ++i) {
            EXPECT_EQ(bool(scan[i]), i == N - 1 || i % 2 == 1) << i;
        }

        milvus::exec::OffsetVector offsets;
        for (int i : {N - 1, 2, 1, 0, 3}) {
            offsets.emplace_back(i);
        }
        auto filtered = milvus::test::gen_filter_res(
            plan.get(), seg.get(), N, MAX_TIMESTAMP, &offsets);
        ASSERT_EQ(filtered->size(), offsets.size());
        BitsetTypeView hits(filtered->GetRawData(), filtered->size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            EXPECT_EQ(bool(hits[i]), i % 2 == 0) << offsets[i];
        }
    }
}
