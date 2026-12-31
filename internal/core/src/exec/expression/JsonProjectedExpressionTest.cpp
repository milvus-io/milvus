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

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <folly/ScopeGuard.h>

#include "common/Consts.h"
#include "common/Schema.h"
#include "common/TypesPlanPb.h"
#include "exec/expression/ExprBatchTestUtils.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "expr/ITypeExpr.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "test_utils/GenExprProto.h"

using namespace milvus;

TEST(JsonProjectedExpressionTest, NullPredicatesMatchRawAndPackedIndexes) {
    milvus::test::ExprBatchSizeGuard batch_size_guard(3);
    const std::vector<std::string> rows = {
        R"({"a":"sql-null payload"})",
        "null",
        "{}",
        R"({"a":null})",
        R"({"a":{}})",
        R"({"a":[]})",
        R"({"a":[null]})",
        R"({"a":1})",
        R"({"a":"value"})",
        R"({"a":""})",
    };
    const std::vector<uint8_t> validity{0xfe, 0x03};
    const auto data = test::expr_index::JsonField(rows, true, validity.data());
    auto schema = std::make_shared<Schema>();
    const auto field = schema->AddDebugField("json", DataType::JSON, true);
    const expr::ColumnInfo column(field, DataType::JSON, {}, true);
    const expr::ColumnInfo path(field, DataType::JSON, {"a"}, true);
    const auto exists = std::make_shared<expr::ExistsExpr>(path);
    const auto negate = [](const expr::TypedExprPtr& operand) {
        return std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, operand);
    };
    const auto path_json_null = std::make_shared<expr::NullExpr>(
        path, proto::plan::NullExpr_NullOp_IsJsonNull);
    const auto root_json_null = std::make_shared<expr::NullExpr>(
        column, proto::plan::NullExpr_NullOp_IsJsonNull);
    const auto field_sql_null = std::make_shared<expr::NullExpr>(
        column, proto::plan::NullExpr_NullOp_IsNull);
    test::expr_index::RawFieldFiles raw_files;

    const auto check = [&](segcore::SegmentSealed& segment,
                           const expr::TypedExprPtr& predicate,
                           std::initializer_list<int> hits) {
        TargetBitmap expected(rows.size(), false);
        for (const auto row : hits) {
            expected.set(row);
        }
        const auto plan = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, predicate);
        const auto dense =
            query::ExecuteQueryExpr(plan, &segment, rows.size(), MAX_TIMESTAMP);
        ASSERT_EQ(dense.size(), expected.size());
        for (size_t i = 0; i < dense.size(); ++i) {
            EXPECT_EQ(dense[i], bool(expected[i])) << predicate->ToString();
        }

        exec::OffsetVector offsets{9, 0, 3, 1, 5, 3, 2, 4, 7};
        const auto selected = test::gen_filter_res(
            plan.get(), &segment, rows.size(), MAX_TIMESTAMP, &offsets);
        ASSERT_EQ(selected->size(), offsets.size());
        TargetBitmapView values(selected->GetRawData(), selected->size());
        TargetBitmapView valid(selected->GetValidRawData(), selected->size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            EXPECT_TRUE(valid[i]);
            EXPECT_EQ(bool(values[i]), bool(expected[offsets[i]]))
                << predicate->ToString();
        }
    };

    for (const std::string index_type : {"",
                                         index::BITMAP_INDEX_TYPE,
                                         index::INVERTED_INDEX_TYPE,
                                         index::ASCENDING_SORT,
                                         index::HYBRID_INDEX_TYPE,
                                         index::NGRAM_INDEX_TYPE}) {
        SCOPED_TRACE(index_type);
        auto segment = segcore::CreateSealedSegment(schema);
        segment->LoadFieldData(raw_files.Prepare(field, {data}));
        if (!index_type.empty()) {
            Config params{{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}};
            if (index_type == index::HYBRID_INDEX_TYPE) {
                params[index::BITMAP_INDEX_CARDINALITY_LIMIT] = 64;
            } else if (index_type == index::NGRAM_INDEX_TYPE) {
                params[index::MIN_GRAM] = 2;
                params[index::MAX_GRAM] = 4;
            }
            auto opened = test::expr_index::BuildIndex(
                field, DataType::JSON, index_type, {data}, std::move(params));
            const auto* reader = dynamic_cast<const index::IJsonIndexReader*>(
                opened.reader.get());
            ASSERT_NE(reader, nullptr);
            ASSERT_TRUE(reader->SupportsPathPredicates("/a"));
            test::expr_index::InstallIndex(
                *segment, field, DataType::JSON, std::move(opened));
            EXPECT_TRUE(test::CanExprExecuteAllAtOnce(
                exists, segment.get(), rows.size()));
            EXPECT_TRUE(test::CanExprExecuteAllAtOnce(
                path_json_null, segment.get(), rows.size()));
        }
        check(*segment, exists, {3, 4, 5, 6, 7, 8, 9});
        check(*segment, negate(exists), {0, 1, 2});
        check(*segment, path_json_null, {3});
        check(*segment, root_json_null, {1});
        check(*segment, field_sql_null, {0});
        if (!index_type.empty()) {
            // Neither dense evaluation nor a sparse candidate batch needs a
            // reverse lookup of the original document for an exact path.
            segment->DropFieldData(field);
            ASSERT_FALSE(segment->HasFieldData(field));
            check(*segment, exists, {3, 4, 5, 6, 7, 8, 9});
            check(*segment, path_json_null, {3});
        }
    }
}

TEST(JsonProjectedExpressionTest,
     ExistsAndIsJsonNullExecuteAllAtOnceRetainCacheLease) {
    auto& manager = exec::ExprResCacheManager::Instance();
    const auto directory =
        std::filesystem::temp_directory_path() /
        ("json-index-exists-lease-" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()));
    auto cleanup = folly::makeGuard([&] {
        manager.Clear();
        exec::ExprResCacheManager::SetEnabled(false);
        std::filesystem::remove_all(directory);
    });

    const std::vector<std::string> rows = {
        R"({"a":"sql-null payload"})",
        "{}",
        R"({"a":null})",
        R"({"a":[]})",
        R"({"a":"value"})",
        R"({"a":1})",
    };
    const std::vector<uint8_t> validity{0x3e};
    const auto data = test::expr_index::JsonField(rows, true, validity.data());
    auto schema = std::make_shared<Schema>();
    const auto field = schema->AddDebugField("json", DataType::JSON, true);
    const expr::ColumnInfo path(field, DataType::JSON, {"a"}, true);
    const auto exists = std::make_shared<expr::ExistsExpr>(path);
    const auto path_json_null = std::make_shared<expr::NullExpr>(
        path, proto::plan::NullExpr_NullOp_IsJsonNull);

    test::expr_index::RawFieldFiles raw_files;
    auto segment =
        segcore::CreateSealedSegment(schema, empty_index_meta, 56864);
    segment->LoadFieldData(raw_files.Prepare(field, {data}));
    Config params{{JSON_PATH, "/a"},
                  {JSON_CAST_TYPE, "VARCHAR"},
                  {index::BITMAP_INDEX_CARDINALITY_LIMIT, 64}};
    auto opened = test::expr_index::BuildIndex(
        field, DataType::JSON, index::HYBRID_INDEX_TYPE, {data}, params);
    test::expr_index::InstallIndex(
        *segment, field, DataType::JSON, std::move(opened));
    const auto count = static_cast<int64_t>(rows.size());

    for (auto mode : {exec::CacheMode::Memory, exec::CacheMode::Disk}) {
        SCOPED_TRACE(static_cast<int>(mode));
        for (const auto& [predicate, expected_hits] :
             std::vector<std::pair<expr::TypedExprPtr, std::vector<int>>>{
                 {exists, {2, 3, 4, 5}}, {path_json_null, {2}}}) {
            SCOPED_TRACE(predicate->ToString());
            exec::ExprResCacheManager::SetEnabled(false);
            manager.Clear();
            exec::CacheConfig cache;
            cache.mode = mode;
            cache.disk_base_path = directory.string();
            cache.mem_min_eval_duration_us = cache.disk_min_eval_duration_us =
                0;
            cache.admission_threshold = 1;
            ASSERT_TRUE(manager.SetConfig(cache));
            exec::ExprResCacheManager::SetEnabled(true);

            // Warm the cache first.
            auto warm =
                test::EvalExprInBatches(predicate, segment.get(), count).result;
            ASSERT_EQ(warm->size(), count);
            ASSERT_EQ(manager.GetEntryCount(), 1);
            ASSERT_EQ(manager.GetMaterializationBytes(), 0u);

            // Evaluate all-at-once on a cache hit and verify the lease stays
            // live until the returned ColumnVector is destroyed.
            exec::QueryContext query(
                "json-index-lease", segment.get(), count, MAX_TIMESTAMP);
            query.set_read_snapshot(segment->CaptureReadSnapshot());
            exec::ExecContext context(&query);
            auto compiled =
                exec::CompileExpressions({predicate}, &context, {}, false);
            ASSERT_TRUE(compiled[0]->CanExecuteAllAtOnce());
            compiled[0]->SetExecuteAllAtOnce();
            exec::EvalCtx evaluation(&context);
            VectorPtr output;
            compiled[0]->Eval(evaluation, output);
            auto column = std::dynamic_pointer_cast<ColumnVector>(output);
            ASSERT_NE(column, nullptr);
            ASSERT_EQ(column->size(), count);
            TargetBitmapView actual(column->GetRawData(), count);
            TargetBitmapView valid(column->GetValidRawData(), count);
            TargetBitmap expected(count, false);
            for (int hit : expected_hits) {
                expected.set(hit);
            }
            for (int64_t i = 0; i < count; ++i) {
                EXPECT_TRUE(valid[i]) << i;
                EXPECT_EQ(bool(actual[i]), bool(expected[i])) << i;
            }
            VectorPtr tail;
            compiled[0]->Eval(evaluation, tail);
            EXPECT_EQ(tail, nullptr);

            const auto retained = manager.GetMaterializationBytes();
            EXPECT_GT(retained, 0u);
            compiled.clear();
            manager.Clear();
            EXPECT_EQ(manager.GetMaterializationBytes(), retained);
            output.reset();
            column.reset();
            EXPECT_EQ(manager.GetMaterializationBytes(), 0u);
        }
    }
}

static void
CheckContainsUsesIndexAndExactRawFallback(const std::string& index_type,
                                          Config params = Config::object()) {
    milvus::test::ExprBatchSizeGuard batch_size_guard(8);
    std::vector<std::string> json_raw_data = {
        R"(1)",
        R"("a simple string")",
        R"(null)",
        R"(true)",
        R"([])",
        R"({})",
        R"([1, 2, 3])",
        R"([1.0, 2.0, 3.0])",
        R"([true, false, null])",
        R"(["hello", "world"])",
        R"([{"nested": true}, {"nested": false}])",
        R"({"a": true})",
        R"({"a": 1.0})",
        R"({"a": 1})",
        R"({"a": null})",
        R"({"a": "hello"})",
        R"({"a": {"nested": true}})",
        R"({"a": [1, 2, 3]})",
        R"({"a": [1.0, 2, 3]})",
        R"({"a": [true, false]})",
        R"({"a": ["x", "y"]})",
        R"({"a": [{"nested": true}, {"nested": false}]})",
        R"({"a": []})",
        R"({"a": [0, 2, 3]})",
        R"({"a": [{"b": 1}, 2.0, 3.0, "4", true, [1, 3.0], null]})",
        R"({"a": [9007199254740992]})",
        R"({"a": [9007199254740993]})",
        R"({"a": [9007199254740994]})",
    };

    auto json_path = "/a";
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);

    test::expr_index::RawFieldFiles raw_files;
    auto json_field = test::expr_index::JsonField(json_raw_data);
    auto segment = segcore::CreateSealedSegment(schema);
    auto raw_info = raw_files.Prepare(json_fid, {json_field});
    segment->LoadFieldData(raw_info);
    params[JSON_PATH] = json_path;
    params[JSON_CAST_TYPE] = "ARRAY_DOUBLE";
    auto opened = test::expr_index::BuildIndex(
        json_fid, DataType::JSON, index_type, {json_field}, params);
    if (index_type == index::HYBRID_INDEX_TYPE) {
        ASSERT_EQ(opened.family, index::families::kSort);
    }
    test::expr_index::InstallIndex(
        *segment, json_fid, DataType::JSON, std::move(opened));

    std::vector<std::tuple<proto::plan::GenericValue, std::vector<int64_t>>>
        test_cases;

    proto::plan::GenericValue value;
    value.set_int64_val(1);
    test_cases.push_back(std::make_tuple(value, std::vector<int64_t>{17, 18}));

    proto::plan::GenericValue value2;
    value2.set_int64_val(2);
    test_cases.push_back(
        std::make_tuple(value2, std::vector<int64_t>{17, 18, 23, 24}));

    for (auto& test_case : test_cases) {
        auto query_value = std::get<0>(test_case);
        auto expr = std::make_shared<expr::JsonContainsExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"a"}, true),
            proto::plan::JSONContainsExpr_JSONOp::
                JSONContainsExpr_JSONOp_Contains,
            true,
            std::vector<proto::plan::GenericValue>{query_value});
        EXPECT_TRUE(test::CanExprExecuteAllAtOnce(
            expr, segment.get(), json_raw_data.size()));

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

        auto result = query::ExecuteQueryExpr(
            plan, segment.get(), json_raw_data.size(), MAX_TIMESTAMP);

        auto expect_result = std::get<1>(test_case);
        EXPECT_EQ(result.count(), expect_result.size());
        for (auto& id : expect_result) {
            EXPECT_TRUE(result[id]);
        }
    }

    proto::plan::GenericValue int_value;
    int_value.set_int64_val(1);
    proto::plan::GenericValue string_value;
    string_value.set_string_val("4");
    auto mixed_expr = std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}, true),
        proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
        false,
        std::vector<proto::plan::GenericValue>{int_value, string_value});
    EXPECT_FALSE(test::CanExprExecuteAllAtOnce(
        mixed_expr, segment.get(), json_raw_data.size()));
    auto mixed_plan =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, mixed_expr);
    auto mixed_result = query::ExecuteQueryExpr(
        mixed_plan, segment.get(), json_raw_data.size(), MAX_TIMESTAMP);
    EXPECT_EQ(mixed_result.count(), 3);
    EXPECT_TRUE(mixed_result[17]);
    EXPECT_TRUE(mixed_result[18]);
    EXPECT_TRUE(mixed_result[24]);

    proto::plan::GenericValue large_int_value;
    large_int_value.set_int64_val(9007199254740993LL);
    auto large_int_expr = std::make_shared<expr::JsonContainsExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}, true),
        proto::plan::JSONContainsExpr_JSONOp_Contains,
        true,
        std::vector<proto::plan::GenericValue>{large_int_value});
    EXPECT_FALSE(milvus::test::CanExprExecuteAllAtOnce(
        large_int_expr, segment.get(), json_raw_data.size()));
    EXPECT_EQ(milvus::test::EvalExprBatchSizes(
                  large_int_expr, segment.get(), json_raw_data.size()),
              (std::vector<int64_t>{8, 8, 8, 4}));
    auto large_int_plan = std::make_shared<plan::FilterBitsNode>(
        DEFAULT_PLANNODE_ID, large_int_expr);
    auto large_int_result = query::ExecuteQueryExpr(
        large_int_plan, segment.get(), json_raw_data.size(), MAX_TIMESTAMP);
    EXPECT_EQ(large_int_result.count(), 1);
    EXPECT_TRUE(large_int_result[26]);
}

TEST(JsonProjectedExpressionTest, ContainsUsesIndexAndExactRawFallback) {
    CheckContainsUsesIndexAndExactRawFallback(index::INVERTED_INDEX_TYPE);
}

TEST(JsonProjectedExpressionTest, HybridArrayContainsPreservesExactFallback) {
    CheckContainsUsesIndexAndExactRawFallback(
        index::HYBRID_INDEX_TYPE,
        {{index::SCALAR_INDEX_ENGINE_VERSION, kArrayHybridStlSortMinVersion},
         {index::ENABLE_ARRAY_SORT_INDEX, true},
         {index::BITMAP_INDEX_CARDINALITY_LIMIT, 1}});
}

TEST(JsonProjectedExpressionTest, TypedArraysMatchRawContainsAnyAndAll) {
    milvus::test::ExprBatchSizeGuard batch_size_guard(2);
    for (const auto& cast : {std::string("ARRAY_BOOL"),
                             std::string("ARRAY_DOUBLE"),
                             std::string("ARRAY_VARCHAR")}) {
        proto::plan::GenericValue first;
        proto::plan::GenericValue second;
        std::vector<std::string> rows;
        if (cast == "ARRAY_BOOL") {
            first.set_bool_val(false);
            second.set_bool_val(true);
            rows = {R"({"a":[false,true,true]})",
                    R"({"a":[true]})",
                    R"({"a":[]})",
                    R"({})",
                    R"({"a":null})",
                    R"({"a":3})",
                    R"({"a":[false,3,"ignored",null,{}]})",
                    R"({"a":[false]})",
                    R"({"a":[false,true]})"};
        } else if (cast == "ARRAY_DOUBLE") {
            first.set_float_val(1.0);
            second.set_float_val(100.0);
            rows = {R"({"a":[1,100,100]})",
                    R"({"a":[100.0]})",
                    R"({"a":[]})",
                    R"({})",
                    R"({"a":null})",
                    R"({"a":true})",
                    R"({"a":[1.0,false,"ignored",null,{}]})",
                    R"({"a":[1]})",
                    R"({"a":[1,100]})"};
        } else {
            first.set_string_val("a");
            second.set_string_val("z");
            rows = {R"({"a":["a","z","z"]})",
                    R"({"a":["z"]})",
                    R"({"a":[]})",
                    R"({})",
                    R"({"a":null})",
                    R"({"a":true})",
                    R"({"a":["a",false,3,null,{}]})",
                    R"({"a":["a"]})",
                    R"({"a":["a","z"]})"};
        }
        auto schema = std::make_shared<Schema>();
        const auto field = schema->AddDebugField("json", DataType::JSON, true);
        rows.push_back(R"({"a":[null,{},[]]})");
        // Raw lookup skips the escaped key even when it precedes a literal key.
        rows.push_back(R"({"\u0061":[false,1,"a"]})");
        rows.push_back(R"({"\u0061":[false,1,"a"],"a":[]})");
        const std::vector<uint8_t> validity{0x7f, 0x0f};
        auto data = test::expr_index::JsonField(rows, true, validity.data());
        test::expr_index::RawFieldFiles raw_files;
        auto raw = segcore::CreateSealedSegment(schema);
        raw->LoadFieldData(raw_files.Prepare(field, {data}));
        for (const auto& [index_type, threshold] :
             {std::pair{index::INVERTED_INDEX_TYPE, 1},
              std::pair{index::HYBRID_INDEX_TYPE, 1},
              std::pair{index::HYBRID_INDEX_TYPE, 16},
              std::pair{index::ASCENDING_SORT, 1}}) {
            const bool hybrid =
                std::string_view(index_type) == index::HYBRID_INDEX_TYPE;
            for (const int engine_version :
                 hybrid ? std::vector<int>{3, 4, 5} : std::vector<int>{5}) {
                for (const bool mmap : {false, true}) {
                    SCOPED_TRACE(cast + "/index=" + index_type +
                                 "/version=" + std::to_string(engine_version) +
                                 "/threshold=" + std::to_string(threshold) +
                                 "/mmap=" + std::to_string(mmap));
                    auto indexed = segcore::CreateSealedSegment(schema);
                    indexed->LoadFieldData(raw_files.Prepare(field, {data}));
                    Config index_params{
                        {JSON_PATH, "/a"},
                        {JSON_CAST_TYPE, cast},
                        {index::SCALAR_INDEX_ENGINE_VERSION, engine_version},
                        {index::ENABLE_ARRAY_SORT_INDEX, true}};
                    if (std::string_view(index_type) ==
                        index::HYBRID_INDEX_TYPE) {
                        index_params[index::BITMAP_INDEX_CARDINALITY_LIMIT] =
                            threshold;
                    }
                    auto opened = test::expr_index::BuildIndex(field,
                                                               DataType::JSON,
                                                               index_type,
                                                               {data},
                                                               index_params,
                                                               DataType::NONE,
                                                               false,
                                                               mmap);
                    const bool inverted =
                        std::string_view(index_type) ==
                            index::INVERTED_INDEX_TYPE ||
                        (hybrid &&
                         engine_version < kArrayHybridStlSortMinVersion);
                    ASSERT_EQ(opened.family,
                              threshold != 1 ? index::families::kBitmap
                              : inverted     ? index::families::kInverted
                                             : index::families::kSort);
                    test::expr_index::InstallIndex(
                        *indexed, field, DataType::JSON, std::move(opened));
                    const auto expect_equal = [&](const auto& expected,
                                                  const auto& actual,
                                                  const auto&
                                                      expected_validity) {
                        const BitsetTypeView expected_bits(
                            expected.result->GetRawData(), rows.size());
                        const BitsetTypeView actual_bits(
                            actual.result->GetRawData(), rows.size());
                        const BitsetTypeView expected_valid(
                            expected_validity.result->GetValidRawData(),
                            rows.size());
                        const BitsetTypeView actual_valid(
                            actual.result->GetValidRawData(), rows.size());
                        for (size_t row = 0; row < rows.size(); ++row) {
                            EXPECT_EQ(actual_bits[row], expected_bits[row])
                                << row;
                            EXPECT_EQ(actual_valid[row], expected_valid[row])
                                << row;
                        }
                    };
                    for (const auto op :
                         {proto::plan::JSONContainsExpr_JSONOp_Contains,
                          proto::plan::JSONContainsExpr_JSONOp_ContainsAny,
                          proto::plan::JSONContainsExpr_JSONOp_ContainsAll}) {
                        std::vector<std::vector<proto::plan::GenericValue>>
                            queries{{first, second, first}, {}};
                        if (op ==
                            proto::plan::JSONContainsExpr_JSONOp_Contains) {
                            queries = {{first}};
                        }
                        for (const auto& terms : queries) {
                            SCOPED_TRACE("query terms=" +
                                         std::to_string(terms.size()));
                            const auto expression =
                                std::make_shared<expr::JsonContainsExpr>(
                                    expr::ColumnInfo(
                                        field, DataType::JSON, {"a"}, true),
                                    op,
                                    true,
                                    terms);
                            if (!terms.empty()) {
                                EXPECT_TRUE(test::CanExprExecuteAllAtOnce(
                                    expression, indexed.get(), rows.size()));
                            }
                            const auto reference = test::EvalExprInBatches(
                                expression, raw.get(), rows.size());
                            const auto actual = test::EvalExprInBatches(
                                expression, indexed.get(), rows.size());
                            expect_equal(reference, actual, reference);
                            const BitsetTypeView actual_bits(
                                actual.result->GetRawData(), rows.size());
                            const BitsetTypeView actual_valid(
                                actual.result->GetValidRawData(), rows.size());
                            // Empty query lists use the shared expression short-circuit;
                            // compare its existing result and validity without changing
                            // the JSON NULL semantics in this index-selection patch.
                            if (!terms.empty()) {
                                const auto negated = std::make_shared<
                                    expr::LogicalUnaryExpr>(
                                    expr::LogicalUnaryExpr::OpType::LogicalNot,
                                    expression);
                                const auto raw_not = test::EvalExprInBatches(
                                    negated, raw.get(), rows.size());
                                const auto indexed_not =
                                    test::EvalExprInBatches(
                                        negated, indexed.get(), rows.size());
                                // NOT preserves the original expression validity.
                                expect_equal(raw_not, indexed_not, reference);
                                const BitsetTypeView indexed_not_bits(
                                    indexed_not.result->GetRawData(),
                                    rows.size());
                                EXPECT_TRUE(actual_valid[2]);
                                EXPECT_TRUE(actual_valid[9]);
                                EXPECT_TRUE(indexed_not_bits[2]);
                                EXPECT_TRUE(indexed_not_bits[9]);
                                EXPECT_FALSE(actual_valid[7]);
                                EXPECT_FALSE(actual_valid[10]);
                                EXPECT_TRUE(actual_valid[11]);
                                EXPECT_TRUE(indexed_not_bits[11]);
                                EXPECT_TRUE(actual_bits[0]);
                                EXPECT_TRUE(actual_bits[8]);
                                EXPECT_EQ(
                                    actual_bits[6],
                                    op !=
                                        proto::plan::
                                            JSONContainsExpr_JSONOp_ContainsAll);
                            }
                        }
                    }
                }
            }
        }
    }
}

TEST(JsonProjectedExpressionTest, StringToDoubleCastReachesExpression) {
    std::vector<std::string> json_raw_data = {
        R"(1)",
        R"({"a": 1.0})",
        R"({"a": 1})",
        R"({"a": "1.0"})",
        R"({"a": true})",
        R"({"a": [1, 2, 3]})",
        R"({"a": {"b": 1}})",
    };

    auto json_path = "/a";
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);

    test::expr_index::RawFieldFiles raw_files;
    auto json_field = test::expr_index::JsonField(json_raw_data);
    auto segment = segcore::CreateSealedSegment(schema);
    auto raw_info = raw_files.Prepare(json_fid, {json_field});
    segment->LoadFieldData(raw_info);
    auto opened = test::expr_index::BuildIndex(
        json_fid,
        DataType::JSON,
        index::INVERTED_INDEX_TYPE,
        {json_field},
        {{JSON_PATH, json_path},
         {JSON_CAST_TYPE, "DOUBLE"},
         {JSON_CAST_FUNCTION, "STRING_TO_DOUBLE"}});
    test::expr_index::InstallIndex(
        *segment, json_fid, DataType::JSON, std::move(opened));

    std::vector<std::tuple<proto::plan::GenericValue, std::vector<int64_t>>>
        test_cases;

    proto::plan::GenericValue value;
    value.set_int64_val(1);
    test_cases.push_back(std::make_tuple(value, std::vector<int64_t>{1, 2, 3}));
    for (auto& test_case : test_cases) {
        auto expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"a"}, true),
            proto::plan::OpType::Equal,
            value,
            std::vector<proto::plan::GenericValue>{});

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

        auto result = query::ExecuteQueryExpr(
            plan, segment.get(), json_raw_data.size(), MAX_TIMESTAMP);

        auto expect_result = std::get<1>(test_case);
        EXPECT_EQ(result.count(), expect_result.size());
        for (auto& id : expect_result) {
            EXPECT_TRUE(result[id]);
        }
    }
}
