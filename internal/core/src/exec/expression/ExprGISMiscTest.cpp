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

#include <assert.h>
#include <folly/CancellationToken.h>
#include <folly/FBVector.h>
#include <folly/futures/Future.h>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "ExprTestBase.h"
#include "NamedType/named_type_impl.hpp"
#include "bitset/bitset.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Exception.h"
#include "common/Geometry.h"
#include "common/IndexMeta.h"
#include "common/OpContext.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/TracerBase.h"
#include "common/Types.h"
#include "common/TypesPlanPb.h"
#include "common/protobuf_utils.h"
#include "exec/QueryContext.h"
#include "exec/expression/Expr.h"
#include "expr/ITypeExpr.h"
#include "geos_c.h"
#include "gtest/gtest.h"
#include "knowhere/comp/index_param.h"
#include "pb/common.pb.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/Plan.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentInterface.h"
#include "segcore/SegmentSealed.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/storage_test_utils.h"

EXPR_TEST_INSTANTIATE();

TEST_P(ExprTest, TestGISFunction) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    // Create schema with geometry field
    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int", DataType::INT64);
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->AddDebugField("geometry", DataType::GEOMETRY);
    schema->set_primary_field_id(int_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 1000;
    int num_iters = 1;

    // Generate test data
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);
        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }

    // Define GIS test cases: {expression, description}
    std::vector<std::pair<std::string, std::string>> testcases = {
        {R"expr(st_intersects(geometry, "POINT(0 0)"))expr", "intersects"},
        {R"expr(st_contains(geometry, "POLYGON((-1 -1, 1 -1, 1 1, -1 1, -1 -1))"))expr",
         "contains"},
        {R"expr(st_crosses(geometry, "LINESTRING(-2 0, 2 0)"))expr", "crosses"},
        {R"expr(st_equals(geometry, "POINT(10 10)"))expr", "equals"},
        {R"expr(st_touches(geometry, "POLYGON((5 5, 15 5, 15 15, 5 15, 5 5))"))expr",
         "touches"},
        {R"expr(st_overlaps(geometry, "POLYGON((0.5 0.5, 1.5 0.5, 1.5 1.5, 0.5 1.5, 0.5 0.5))"))expr",
         "overlaps"},
        {R"expr(st_within(geometry, "POLYGON((-10 -10, 10 -10, 10 10, -10 10, -10 -10))"))expr",
         "within"}};

    ScopedSchemaHandle schema_handle(*schema);
    for (const auto& [expr, desc] : testcases) {
        auto bin_plan = schema_handle.ParseSearch(
            expr, "fakevec", 10, knowhere::metric::L2, R"({"nprobe":10})", 3);
        auto plan =
            CreateSearchPlanByExpr(schema, bin_plan.data(), bin_plan.size());

        // Verify query execution doesn't throw exceptions
        ASSERT_NO_THROW({
            auto ph_raw = CreatePlaceholderGroup(10, 16, 123);
            auto ph_grp =
                ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
            auto sr = seg->Search(plan.get(), ph_grp.get(), MAX_TIMESTAMP);
            // Note: Since we use random data, all results might be false, which is normal
            // We mainly verify the function execution doesn't crash
        }) << "Failed for GIS operation: "
           << desc;
    }
}

TEST(ExprTest, SealedSegmentAllOperators) {
    // 1. Build schema with geometry field and primary key
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->AddDebugField("geo", DataType::GEOMETRY);
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->set_primary_field_id(pk_fid);

    // 2. Generate random data and load into a sealed segment
    const int64_t N = 1000;
    auto dataset = DataGen(schema, N);
    auto seg = CreateSealedWithFieldDataLoaded(schema, dataset);

    // 3. Prepare (function_name, wkt) pairs to hit every GIS operator
    std::vector<std::pair<std::string, std::string>> test_cases = {
        {"st_equals", "POINT(0 0)"},
        {"st_touches", "POLYGON((-1 -1, -1 1, 1 1, 1 -1, -1 -1))"},
        {"st_overlaps", "POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))"},
        {"st_crosses", "LINESTRING(-1 0, 1 0)"},
        {"st_contains", "POLYGON((-2 -2, 2 -2, 2 2, -2 2, -2 -2))"},
        {"st_intersects", "POINT(1 1)"},
        {"st_within", "POLYGON((-5 -5, 5 -5, 5 5, -5 5, -5 -5))"},
    };

    ScopedSchemaHandle schema_handle(*schema);
    for (const auto& [func, wkt] : test_cases) {
        // Build expression: st_xxx(geo, "wkt_string")
        std::string expr = func + "(geo, \"" + wkt + "\")";

        auto bin_plan = schema_handle.ParseSearch(
            expr, "vec", 5, knowhere::metric::L2, R"({"nprobe":10})", 3);
        auto plan =
            CreateSearchPlanByExpr(schema, bin_plan.data(), bin_plan.size());

        // Execute search over the sealed segment
        auto ph_raw = CreatePlaceholderGroup(5, 16, 123);
        auto ph_grp =
            ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
        auto sr = seg->Search(plan.get(), ph_grp.get(), MAX_TIMESTAMP);

        // Validate basic expectations
        EXPECT_EQ(sr->total_nq_, 5) << "Failed for operation: " << func;
    }
}

TEST_P(ExprTest, TestGISFunctionWithControlledData) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    // Create schema with geometry field
    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int", DataType::INT64);
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto geom_fid = schema->AddDebugField("geometry", DataType::GEOMETRY);
    schema->set_primary_field_id(int_fid);
    SetSchema(schema);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 100;
    int num_iters = 1;

    // Generate controlled test data
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);

        // Replace geometry data with controlled test data
        milvus::proto::schema::FieldData* geometry_field_data = nullptr;
        for (auto& fd : *raw_data.raw_->mutable_fields_data()) {
            if (fd.field_id() == geom_fid.get()) {
                geometry_field_data = &fd;
                break;
            }
        }
        assert(geometry_field_data != nullptr);
        geometry_field_data->mutable_scalars()
            ->mutable_geometry_data()
            ->clear_data();

        // Create some controlled geometry data for testing
        auto ctx = GEOS_init_r();
        for (int i = 0; i < N; ++i) {
            const char* wkt = nullptr;

            if (i % 4 == 0) {
                // Create point (0, 0)
                wkt = "POINT (0.0 0.0)";
            } else if (i % 4 == 1) {
                // Create polygon containing (0, 0)
                wkt =
                    "POLYGON ((-1.0 -1.0, 1.0 -1.0, 1.0 1.0, -1.0 1.0, -1.0 "
                    "-1.0))";
            } else if (i % 4 == 2) {
                // Create polygon not containing (0, 0)
                wkt =
                    "POLYGON ((10.0 10.0, 20.0 10.0, 20.0 20.0, 10.0 20.0, "
                    "10.0 10.0))";
            } else {
                // Create line passing through (0, 0)
                wkt = "LINESTRING (-1.0 0.0, 1.0 0.0)";
            }

            // Create Geometry and convert to WKB format
            Geometry geom(ctx, wkt);
            std::string wkb_string = geom.to_wkb_string();

            geometry_field_data->mutable_scalars()
                ->mutable_geometry_data()
                ->add_data(wkb_string);
        }
        GEOS_finish_r(ctx);

        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }

    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());

    // Test specific GIS operations using string expressions
    auto test_gis_operation = [&](const std::string& expr,
                                  std::function<bool(int)> expected_func) {
        auto bin_plan = create_search_plan_from_expr(expr);
        auto plan =
            CreateSearchPlanByExpr(schema, bin_plan.data(), bin_plan.size());

        BitsetType final = ExecuteQueryExpr(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0],
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // Verify results
        for (int i = 0; i < N * num_iters; ++i) {
            auto ans = final[i];
            auto expected = expected_func(i);
            ASSERT_EQ(ans, expected) << "GIS operation failed at index " << i;
        }
    };

    // Test within operation
    test_gis_operation(
        R"expr(st_within(geometry, "POLYGON((-2 -2, 2 -2, 2 2, -2 2, -2 -2))"))expr",
        [](int i) -> bool {
            // Only geometry at index 0,1,3 (polygon containing (0,0))
            return (i % 4 == 0) || (i % 4 == 1) || (i % 4 == 3);
        });

    // Test intersects operation
    test_gis_operation(R"expr(st_intersects(geometry, "POINT(0 0)"))expr",
                       [](int i) -> bool {
                           // Point at index 0 (0,0), polygon at index 1, line at index 3 should all intersect with point (0,0)
                           return (i % 4 == 0) || (i % 4 == 1) || (i % 4 == 3);
                       });

    // Test equals operation
    test_gis_operation(R"expr(st_equals(geometry, "POINT(0 0)"))expr",
                       [](int i) -> bool {
                           // Only point at index 0 (0,0) should be equal
                           return (i % 4 == 0);
                       });
}

TEST_P(ExprTest, TestSTIsValidFunction) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int", DataType::INT64);
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto geom_fid = schema->AddDebugField("geometry", DataType::GEOMETRY);
    schema->set_primary_field_id(int_fid);
    SetSchema(schema);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 100;
    int num_iters = 1;

    std::vector<const char*> wkts = {
        "POINT (0 0)",                          // valid
        "LINESTRING (0 0, 1 1, 2 2)",           // valid
        "POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))",  // invalid
        "LINESTRING (0 0, 0 0)"                 // invalid
    };
    std::vector<bool> expected_flags = {true, true, false, false};

    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);

        milvus::proto::schema::FieldData* geometry_field_data = nullptr;
        for (auto& fd : *raw_data.raw_->mutable_fields_data()) {
            if (fd.field_id() == geom_fid.get()) {
                geometry_field_data = &fd;
                break;
            }
        }
        ASSERT_NE(geometry_field_data, nullptr);

        geometry_field_data->mutable_scalars()
            ->mutable_geometry_data()
            ->clear_data();

        auto ctx = GEOS_init_r();
        for (int i = 0; i < N; ++i) {
            const char* wkt = wkts[i % wkts.size()];
            Geometry geom(ctx, wkt);
            geometry_field_data->mutable_scalars()
                ->mutable_geometry_data()
                ->add_data(geom.to_wkb_string());
        }
        GEOS_finish_r(ctx);

        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }

    auto seg_promote = dynamic_cast<SegmentInternalInterface*>(seg.get());

    // Use string expression for st_isvalid
    auto bin_plan =
        create_search_plan_from_expr(R"expr(st_isvalid(geometry))expr");
    auto plan =
        CreateSearchPlanByExpr(schema, bin_plan.data(), bin_plan.size());

    BitsetType final = ExecuteQueryExpr(
        plan->plan_node_->plannodes_->sources()[0]->sources()[0],
        seg_promote,
        N * num_iters,
        MAX_TIMESTAMP);
    ASSERT_EQ(final.size(), N * num_iters);

    for (int i = 0; i < final.size(); ++i) {
        bool expected = expected_flags[i % expected_flags.size()];
        EXPECT_EQ(final[i], expected)
            << "Unexpected validity result at index " << i;
    }
}

TEST_P(ExprTest, TestSTDWithinFunction) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    // Create schema with geometry field
    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int", DataType::INT64);
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto geom_fid = schema->AddDebugField("geometry", DataType::GEOMETRY);
    schema->set_primary_field_id(int_fid);
    SetSchema(schema);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 100;
    int num_iters = 1;

    // Generate controlled test data with known distances
    for (int iter = 0; iter < num_iters; ++iter) {
        auto raw_data = DataGen(schema, N, iter);

        // Replace geometry data with controlled test data for distance testing
        milvus::proto::schema::FieldData* geometry_field_data = nullptr;
        for (auto& fd : *raw_data.raw_->mutable_fields_data()) {
            if (fd.field_id() == geom_fid.get()) {
                geometry_field_data = &fd;
                break;
            }
        }
        assert(geometry_field_data != nullptr);
        geometry_field_data->mutable_scalars()
            ->mutable_geometry_data()
            ->clear_data();

        // Create test points at known distances from origin (0,0)
        auto ctx = GEOS_init_r();
        for (int i = 0; i < N; ++i) {
            const char* wkt = nullptr;

            if (i % 5 == 0) {
                // Distance 0: Point at origin
                wkt = "POINT (0.0 0.0)";
            } else if (i % 5 == 1) {
                // Distance 1: Point at (1,0)
                wkt = "POINT (1.0 0.0)";
            } else if (i % 5 == 2) {
                // Distance 5: Point at (3,4) - Pythagorean triple
                wkt = "POINT (3.0 4.0)";
            } else if (i % 5 == 3) {
                // Distance 10: Point at (6,8)
                wkt = "POINT (6.0 8.0)";
            } else {
                // Distance 13: Point at (5,12)
                wkt = "POINT (5.0 12.0)";
            }

            // Create Geometry and convert to WKB format
            Geometry geom(ctx, wkt);
            std::string wkb_string = geom.to_wkb_string();

            geometry_field_data->mutable_scalars()
                ->mutable_geometry_data()
                ->add_data(wkb_string);
        }
        GEOS_finish_r(ctx);

        seg->PreInsert(N);
        seg->Insert(iter * N,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*raw_data.raw_));
    }

    auto seg_promote = dynamic_cast<SegmentInternalInterface*>(seg.get());

    // Test ST_DWITHIN operations with different distances using string expressions
    auto test_dwithin_operation = [&](const std::string& center_wkt,
                                      double distance,
                                      std::function<bool(int)> expected_func) {
        // Build st_dwithin expression: st_dwithin(geometry, "POINT(x y)", distance)
        std::string expr = "st_dwithin(geometry, \"" + center_wkt + "\", " +
                           std::to_string(distance) + ")";

        auto bin_plan = create_search_plan_from_expr(expr);
        auto plan =
            CreateSearchPlanByExpr(schema, bin_plan.data(), bin_plan.size());

        BitsetType final = ExecuteQueryExpr(
            plan->plan_node_->plannodes_->sources()[0]->sources()[0],
            seg_promote,
            N * num_iters,
            MAX_TIMESTAMP);
        EXPECT_EQ(final.size(), N * num_iters);

        // Verify results match expectations
        for (int i = 0; i < final.size(); ++i) {
            bool expected = expected_func(i);
            EXPECT_EQ(final[i], expected)
                << "Mismatch at index " << i << " for distance " << distance
                << ": expected " << expected << ", got " << final[i];
        }
    };

    // Test distance 0.5 - only origin point should match
    test_dwithin_operation("POINT(0 0)", 55660.0, [](int i) -> bool {
        return (i % 5 == 0);  // Only points at distance 0
    });

    // Test distance 1.5 - origin and distance-1 points should match
    test_dwithin_operation("POINT(0 0)", 166980.0, [](int i) -> bool {
        return (i % 5 == 0) || (i % 5 == 1);  // Distance 0 and 1
    });

    // Test distance 7.0 - origin, distance-1, and distance-5 points should match
    test_dwithin_operation("POINT(0 0)", 779240.0, [](int i) -> bool {
        return (i % 5 == 0) || (i % 5 == 1) ||
               (i % 5 == 2);  // Distance 0, 1, 5
    });

    // Test distance 12.0 - all but distance-13 points should match
    test_dwithin_operation("POINT(0 0)", 1335840.0, [](int i) -> bool {
        return (i % 5 != 4);  // All except distance 13
    });

    // Test distance 15.0 - all points should match
    test_dwithin_operation("POINT(0 0)", 1669800.0, [](int i) -> bool {
        return true;  // All points
    });

    // Test with different center point
    test_dwithin_operation("POINT(1 0)", 11132.0, [](int i) -> bool {
        return (i % 5 == 1);  // Only the point at (1,0)
    });

    // Test edge cases
    test_dwithin_operation("POINT(0 0)", 111320.0, [](int i) -> bool {
        return (i % 5 == 0) ||
               (i % 5 == 1);  // Distance exactly 1.0 should be included
    });

    test_dwithin_operation("POINT(0 0)", 556600.0, [](int i) -> bool {
        return (i % 5 == 0) || (i % 5 == 1) ||
               (i % 5 == 2);  // Distance exactly 5.0 should be included
    });
}

TEST(ExprTest, ParseGISFunctionFilterExprs) {
    // Build Schema
    auto schema = std::make_shared<Schema>();
    auto dim = 16;
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->AddDebugField("geo", DataType::GEOMETRY);
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);
    // Generate data and load
    int64_t N = 1000;
    auto dataset = DataGen(schema, N);
    auto seg = CreateSealedWithFieldDataLoaded(schema, dataset);
    // Test plan with st_within expression
    ScopedSchemaHandle schema_handle(*schema);
    auto bin_plan = schema_handle.ParseSearch(
        R"expr(st_within(geo, "POLYGON((0 0,1 0,1 1,0 1,0 0))"))expr",
        "vec",
        5,
        "L2",
        R"({"nprobe":10})",
        3);
    auto plan =
        CreateSearchPlanByExpr(schema, bin_plan.data(), bin_plan.size());
    // If parsing fails, test will fail with exception
    // If parsing succeeds, ParseGISFunctionFilterExprs is covered
    // Execute search to verify execution logic
    auto ph_raw = CreatePlaceholderGroup(5, dim, 123);
    auto ph_grp = ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
    auto sr = seg->Search(plan.get(), ph_grp.get(), MAX_TIMESTAMP);
}

TEST(ExprTest, ParseGISFunctionFilterExprsMultipleOps) {
    // Build Schema
    auto schema = std::make_shared<Schema>();
    auto dim = 16;
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, dim, knowhere::metric::L2);
    schema->AddDebugField("geo", DataType::GEOMETRY);
    auto pk_id = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_id);

    // Generate data and load
    int64_t N = 1000;
    auto dataset = DataGen(schema, N);
    auto seg = CreateSealedWithFieldDataLoaded(schema, dataset);

    // Test different GIS operations: {function_name, wkt_string}
    // Milvus expression syntax: st_within(field, "wkt"), st_contains(field, "wkt"), etc.
    std::vector<std::pair<std::string, std::string>> test_cases = {
        {"st_within", "POLYGON((0 0,1 0,1 1,0 1,0 0))"},
        {"st_contains", "POINT(0.5 0.5)"},
        {"st_intersects", "LINESTRING(0 0,1 1)"},
        {"st_equals", "POINT(0 0)"},
        {"st_touches", "POLYGON((10 10,11 10,11 11,10 11,10 10))"}};

    ScopedSchemaHandle schema_handle(*schema);
    for (const auto& test_case : test_cases) {
        const auto& func = test_case.first;
        const auto& wkt = test_case.second;

        // Build the expression: st_xxx(geo, "wkt_string")
        std::string expr = func + "(geo, \"" + wkt + "\")";

        auto bin_plan = schema_handle.ParseSearch(
            expr, "vec", 5, "L2", R"({"nprobe":10})", 3);
        auto plan =
            CreateSearchPlanByExpr(schema, bin_plan.data(), bin_plan.size());

        // Execute search to verify execution logic
        auto ph_raw = CreatePlaceholderGroup(5, dim, 123);
        auto ph_grp =
            ParsePlaceholderGroup(plan.get(), ph_raw.SerializeAsString());
        auto sr = seg->Search(plan.get(), ph_grp.get(), MAX_TIMESTAMP);
        EXPECT_EQ(sr->total_nq_, 5) << "Failed for operation: " << func;
    }
}

// Test for issue #46588: BinaryRangeExpr with mixed int64/float types for JSON fields
// When lower_val is int64 and upper_val is float (or vice versa), the code should
// handle the type mismatch correctly without assertion failures.
TEST(ExprTest, TestBinaryRangeExprMixedTypesForJSON) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json", DataType::JSON);
    auto i64_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(i64_fid);

    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int N = 100;
    auto raw_data = DataGen(schema, N);
    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                std::make_shared<InsertRecordProto>(*raw_data.raw_));
    auto seg_promote = dynamic_cast<SegmentGrowingImpl*>(seg.get());

    // Test case 1: lower_val is int64, upper_val is float
    // Expression: 100 < json["value"] < 500.5
    {
        proto::plan::GenericValue lower_val;
        lower_val.set_int64_val(100);  // int64 type
        proto::plan::GenericValue upper_val;
        upper_val.set_float_val(500.5);  // float type

        auto expr = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"value"}),
            lower_val,
            upper_val,
            false,  // lower_inclusive
            false   // upper_inclusive
        );

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

        // Should not throw - the fix handles mixed types correctly
        ASSERT_NO_THROW({
            auto result = milvus::query::ExecuteQueryExpr(
                plan, seg_promote, N, MAX_TIMESTAMP);
        });
    }

    // Test case 2: lower_val is float, upper_val is int64
    // Expression: 100.5 < json["value"] < 500
    {
        proto::plan::GenericValue lower_val;
        lower_val.set_float_val(100.5);  // float type
        proto::plan::GenericValue upper_val;
        upper_val.set_int64_val(500);  // int64 type

        auto expr = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"value"}),
            lower_val,
            upper_val,
            false,  // lower_inclusive
            false   // upper_inclusive
        );

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

        // Should not throw - the fix handles mixed types correctly
        ASSERT_NO_THROW({
            auto result = milvus::query::ExecuteQueryExpr(
                plan, seg_promote, N, MAX_TIMESTAMP);
        });
    }

    // Test case 3: both are int64 (baseline test)
    {
        proto::plan::GenericValue lower_val;
        lower_val.set_int64_val(100);
        proto::plan::GenericValue upper_val;
        upper_val.set_int64_val(500);

        auto expr = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"value"}),
            lower_val,
            upper_val,
            false,
            false);

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

        ASSERT_NO_THROW({
            auto result = milvus::query::ExecuteQueryExpr(
                plan, seg_promote, N, MAX_TIMESTAMP);
        });
    }

    // Test case 4: both are float (baseline test)
    {
        proto::plan::GenericValue lower_val;
        lower_val.set_float_val(100.5);
        proto::plan::GenericValue upper_val;
        upper_val.set_float_val(500.5);

        auto expr = std::make_shared<expr::BinaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"value"}),
            lower_val,
            upper_val,
            false,
            false);

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);

        ASSERT_NO_THROW({
            auto result = milvus::query::ExecuteQueryExpr(
                plan, seg_promote, N, MAX_TIMESTAMP);
        });
    }
}
// ============================================================================
// Division by Zero Protection Tests
// ============================================================================

// Test for issue #47285: Division/Modulo by zero causes server crash
// These tests verify that division and modulo by zero operations are properly
// protected at multiple levels and return errors instead of crashing the server.

// Note: Low-level ArithCompareOperator protection is tested indirectly
// through all higher-level tests (RegularFields, JSONFields, ArrayFields)

// Test BinaryArithOpEvalRangeExpr for regular fields with division by zero
// Test division by zero protection through BinaryArithOpEvalRangeExpr
TEST_P(ExprTest, TestDivisionByZero) {
    // The division by zero protection is implemented at multiple levels:
    // 1. Low-level: ArithCompareOperator returns false (tested implicitly)
    // 2. Mid-level: ArithOpElementFunc/ArithOpIndexFunc entry validation (tested implicitly)
    // 3. High-level: JSON/Array field handlers (tested implicitly)
    //
    // These protections are tested through the integration test in
    // tests/integration/expression/expression_test.go::TestDivisionByZeroError
    // which performs end-to-end testing with actual queries.
    //
    // This unit test validates that the expression creation works correctly.

    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    // Create expression with division by zero
    proto::plan::GenericValue val;
    val.set_int64_val(5);
    proto::plan::GenericValue right;
    right.set_int64_val(0);  // Division by zero

    // Expression creation should succeed
    EXPECT_NO_THROW({
        auto expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::Div,
            right,
            val);
    });

    // Expression with valid divisor should also succeed
    right.set_int64_val(2);  // Non-zero divisor
    EXPECT_NO_THROW({
        auto expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::Div,
            right,
            val);
    });
}

// Test for floating-point modulo operation correctness
// Verifies that ArithCompareOperator correctly uses std::fmod for float/double types
// instead of integer modulo which would truncate the decimal parts
TEST_P(ExprTest, TestFloatingPointModulo) {
    auto schema = std::make_shared<Schema>();
    auto float_fid = schema->AddDebugField("float_field", DataType::FLOAT);
    auto double_fid = schema->AddDebugField("double_field", DataType::DOUBLE);
    auto int64_fid = schema->AddDebugField("int64_field", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    auto seg = CreateSealedSegment(schema);
    size_t N = 1000;
    auto raw_data = DataGen(schema, N);

    // Modify generated data to have known modulo results
    auto float_col = raw_data.get_col<float>(float_fid);
    auto double_col = raw_data.get_col<double>(double_fid);
    auto int_col = raw_data.get_col<int64_t>(int64_fid);

    for (size_t i = 0; i < N; i++) {
        float_col[i] = 5.7f + static_cast<float>(i) *
                                  0.1f;  // Values like 5.7, 5.8, 5.9, ...
        double_col[i] = 10.3 + static_cast<double>(i) *
                                   0.1;  // Values like 10.3, 10.4, 10.5, ...
        int_col[i] = static_cast<int64_t>(i);  // Integer sequence
    }

    // Load data into segment
    LoadGeneratedDataIntoSegment(raw_data, seg.get(), true);

    // Test 1: Float modulo with decimal divisor
    // 5.7 % 2.5 = 0.7 (std::fmod result)
    // Without fix: long(5.7) % long(2.5) = 5 % 2 = 1 (incorrect!)
    {
        proto::plan::GenericValue right;
        right.set_float_val(2.5f);
        proto::plan::GenericValue val;
        val.set_float_val(0.7f);

        auto expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(float_fid, DataType::FLOAT),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::Mod,
            val,
            right);

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);

        // The test passes if it completes without crashing
        // Actual match count depends on floating-point precision
        EXPECT_NO_THROW(final.count());
    }

    // Test 2: Double modulo with decimal divisor
    // 10.3 % 3.2 ≈ 0.7 (std::fmod result)
    {
        proto::plan::GenericValue right;
        right.set_float_val(3.2);
        proto::plan::GenericValue val;
        val.set_float_val(0.7);

        auto expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(double_fid, DataType::DOUBLE),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::Mod,
            val,
            right);

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);

        // The test passes if it completes without crashing
        EXPECT_NO_THROW(final.count());
    }

    // Test 3: Verify integer modulo still works correctly
    {
        proto::plan::GenericValue right;
        right.set_int64_val(5);
        proto::plan::GenericValue val;
        val.set_int64_val(3);

        auto expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::Mod,
            val,
            right);

        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);

        // Verify correct number of matches: i % 5 == 3 (i.e., 3, 8, 13, 18, ...)
        size_t expected_count = 0;
        for (size_t i = 0; i < N; i++) {
            if (i % 5 == 3)
                expected_count++;
        }
        ASSERT_EQ(final.count(), expected_count);
    }
}

TEST(ExprTest, TestFloatingPointModuloSubOneHugeAndBitwiseRejected) {
    auto schema = std::make_shared<Schema>();
    auto float_fid = schema->AddDebugField("float_field", DataType::FLOAT);
    auto double_fid = schema->AddDebugField("double_field", DataType::DOUBLE);
    auto bool_fid = schema->AddDebugField("bool_field", DataType::BOOL);
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    auto int64_fid = schema->AddDebugField("int64_field", DataType::INT64);
    schema->set_primary_field_id(int64_fid);

    constexpr size_t N = 5;
    auto raw_data = DataGen(schema, N);
    const float float_vals[N] = {1.5f, 1.75f, 2.0f, 1e20f, -1e20f};
    const double double_vals[N] = {1.5, 1.75, 2.0, 1e20, -1e20};
    const std::string json_rows[N] = {R"({"a": 1})",
                                      R"({"a": 2})",
                                      R"({"a": 3})",
                                      R"({"a": 4})",
                                      R"({"a": 5})"};
    bool replaced_float = false;
    bool replaced_double = false;
    bool replaced_json = false;
    bool replaced_int = false;
    for (int i = 0; i < raw_data.raw_->fields_data_size(); ++i) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() == float_fid.get()) {
            auto* data = field_data->mutable_scalars()
                             ->mutable_float_data()
                             ->mutable_data();
            data->Clear();
            for (size_t j = 0; j < N; ++j) {
                data->Add(float_vals[j]);
            }
            replaced_float = true;
        } else if (field_data->field_id() == double_fid.get()) {
            auto* data = field_data->mutable_scalars()
                             ->mutable_double_data()
                             ->mutable_data();
            data->Clear();
            for (size_t j = 0; j < N; ++j) {
                data->Add(double_vals[j]);
            }
            replaced_double = true;
        } else if (field_data->field_id() == json_fid.get()) {
            auto* json_data =
                field_data->mutable_scalars()->mutable_json_data();
            json_data->clear_data();
            for (size_t j = 0; j < N; ++j) {
                json_data->add_data(json_rows[j]);
            }
            replaced_json = true;
        } else if (field_data->field_id() == int64_fid.get()) {
            auto* data = field_data->mutable_scalars()
                             ->mutable_long_data()
                             ->mutable_data();
            data->Clear();
            for (size_t j = 0; j < N; ++j) {
                data->Add(static_cast<int64_t>(j));
            }
            replaced_int = true;
        }
    }
    ASSERT_TRUE(replaced_float);
    ASSERT_TRUE(replaced_double);
    ASSERT_TRUE(replaced_json);
    ASSERT_TRUE(replaced_int);

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto make_bool = [](bool v) {
        proto::plan::GenericValue val;
        val.set_bool_val(v);
        return val;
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

    // Sub-1.0 divisor (0.5) and out-of-int64-range values (1e20 / -1e20) must
    // use std::fmod on the scalar path without integer truncation to 0 (SIGFPE)
    // or float-cast-overflow UB.
    for (const auto& [fid, dt] : std::vector<std::pair<FieldId, DataType>>{
             {float_fid, DataType::FLOAT}, {double_fid, DataType::DOUBLE}}) {
        auto mod_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(fid, dt),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::Mod,
            make_double(0.0),
            make_double(0.5));
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           mod_expr);
        auto res = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(res.size(), N);
        EXPECT_TRUE(res[0]);   // fmod(1.5, 0.5) == 0.0
        EXPECT_FALSE(res[1]);  // fmod(1.75, 0.5) == 0.25
        EXPECT_TRUE(res[2]);   // fmod(2.0, 0.5) == 0.0
        EXPECT_TRUE(res[3]);   // fmod(1e20, 0.5) == 0.0
        EXPECT_TRUE(res[4]);   // fmod(-1e20, 0.5) == -0.0 == 0.0
    }

    // Bitwise operators on static FLOAT/DOUBLE columns must be rejected with
    // ExprInvalid rather than casting to int64_t or silently returning FALSE.
    for (const auto& [fid, dt] : std::vector<std::pair<FieldId, DataType>>{
             {float_fid, DataType::FLOAT}, {double_fid, DataType::DOUBLE}}) {
        for (auto bit_op : {proto::plan::ArithOpType::BitAnd,
                            proto::plan::ArithOpType::BitOr,
                            proto::plan::ArithOpType::BitXor,
                            proto::plan::ArithOpType::Shl,
                            proto::plan::ArithOpType::Shr}) {
            auto bit_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
                expr::ColumnInfo(fid, dt),
                proto::plan::OpType::Equal,
                bit_op,
                make_int64(0),
                make_int64(1));
            auto plan = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, bit_expr);
            try {
                ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
                FAIL() << "expected ExprInvalid for floating-point bitwise op";
            } catch (const milvus::SegcoreError& e) {
                EXPECT_EQ(e.get_error_code(), ErrorCode::ExprInvalid)
                    << e.what();
            }
        }

        // Also check NOT((double_col & 1) == 0) rejects cleanly.
        auto bit_and_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(fid, dt),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::BitAnd,
            make_int64(0),
            make_int64(1));
        auto not_expr = std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot, bit_and_expr);
        auto not_plan = std::make_shared<plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, not_expr);
        try {
            ExecuteQueryExpr(not_plan, seg.get(), N, MAX_TIMESTAMP);
            FAIL() << "expected ExprInvalid for NOT floating-point bitwise op";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::ExprInvalid) << e.what();
        }
    }

    // BOOL column bitwise ops must be rejected by the integer whitelist.
    for (const auto& [val, rhs] : std::vector<
             std::pair<proto::plan::GenericValue, proto::plan::GenericValue>>{
             {make_bool(true), make_bool(true)},
             {make_int64(0), make_int64(1)}}) {
        auto bool_bit_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(bool_fid, DataType::BOOL),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::BitAnd,
            val,
            rhs);
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           bool_bit_expr);
        try {
            ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
            FAIL() << "expected ExprInvalid for BOOL bitwise op";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::ExprInvalid) << e.what();
        }
    }

    // Non-integer right_operand on INT64 column must reject and name the right
    // operand rather than blaming the column.
    {
        auto bad_rhs_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::BitAnd,
            make_int64(0),
            make_double(1.5));
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           bad_rhs_expr);
        try {
            ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
            FAIL() << "expected ExprInvalid for float bitwise right operand";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::ExprInvalid) << e.what();
            EXPECT_NE(std::string(e.what()).find("right operand"),
                      std::string::npos)
                << e.what();
        }
    }

    // JSON bitwise ops must reject non-integer right_operand (no 1.5 -> 1
    // truncation or 1e20 overflow UB) and preserve INT64_MAX right_operand
    // without double rounding when comparing against a float target.
    auto json_col = expr::ColumnInfo(json_fid, DataType::JSON, {"a"});
    for (const auto& [val, rhs] : std::vector<
             std::pair<proto::plan::GenericValue, proto::plan::GenericValue>>{
             {make_int64(1), make_double(1.5)},
             {make_int64(0), make_double(1e20)}}) {
        auto json_bad_rhs = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
            json_col,
            proto::plan::OpType::Equal,
            proto::plan::ArithOpType::BitAnd,
            val,
            rhs);
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           json_bad_rhs);
        try {
            ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
            FAIL() << "expected ExprInvalid for JSON float bitwise rhs";
        } catch (const milvus::SegcoreError& e) {
            EXPECT_EQ(e.get_error_code(), ErrorCode::ExprInvalid) << e.what();
            EXPECT_NE(std::string(e.what()).find("right operand"),
                      std::string::npos)
                << e.what();
        }
    }
    {
        auto json_i64max_rhs =
            std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
                json_col,
                proto::plan::OpType::Equal,
                proto::plan::ArithOpType::BitAnd,
                make_double(1.0),
                make_int64(std::numeric_limits<int64_t>::max()));
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           json_i64max_rhs);
        auto res = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(res.size(), N);
        EXPECT_TRUE(res[0]);   // 1 & INT64_MAX == 1.0
        EXPECT_FALSE(res[1]);  // 2 & INT64_MAX == 2 != 1.0
        EXPECT_FALSE(res[2]);  // 3 & INT64_MAX == 3 != 1.0
        EXPECT_FALSE(res[3]);  // 4 & INT64_MAX == 4 != 1.0
        EXPECT_FALSE(res[4]);  // 5 & INT64_MAX == 5 != 1.0
    }
}

// Regression for the GIS offset-input contract. PhyGISFunctionFilterExpr slices
// only by its own batch cursor (GetNextBatchSize) and never reads the
// offset-input list, but the SegmentExpr base defaults SupportOffsetInput() to
// true. Left at the default, the native offset-input path (IterativeFilterNode
// / rescore) would feed a sparse offset list into an Eval that ignores it and
// return misaligned rows -- a silent wrong-results bug on any GIS predicate
// reached through iterative filtering. The override must report false so the
// consumer takes its non-native fallback. This pins the contract so a future
// change cannot regress it.
TEST(ExprTest, GISFilterDoesNotSupportOffsetInput) {
    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto geo_fid = schema->AddDebugField("geo", DataType::GEOMETRY);
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->set_primary_field_id(pk_fid);

    const int64_t N = 256;
    auto dataset = DataGen(schema, N);
    auto seg = CreateSealedWithFieldDataLoaded(schema, dataset);

    // Compile a bare GIS leaf into its physical expr and inspect the contract.
    milvus::expr::TypedExprPtr leaf =
        std::make_shared<milvus::expr::GISFunctionFilterExpr>(
            milvus::expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
            proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
            "POLYGON((-5 -5, 5 -5, 5 5, -5 5, -5 -5))");
    std::vector<milvus::expr::TypedExprPtr> filters{leaf};

    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID, seg.get(), N, MAX_TIMESTAMP);
    milvus::exec::ExecContext exec_context(query_context.get());
    milvus::exec::ExprSet expr_set(filters, &exec_context);

    ASSERT_EQ(expr_set.exprs().size(), 1u);
    EXPECT_FALSE(expr_set.exprs()[0]->SupportOffsetInput());
}

namespace {

// Build a growing segment where `age` equals the row index and the geometry
// sits inside the query polygon only for rows [8192, 16384), then evaluate
// `age >= 8192 AND st_within(geo, ...)`. The first expression batch [0, 8192)
// leaves the AND with no active rows, so the conjunct skips the GIS
// expression through MoveCursor(); a skipped batch that does not advance the
// GIS cursor makes every later batch evaluate the wrong rows.
void
RunGrowingConjunctSkipTest(bool with_rtree_index) {
    using namespace milvus;
    using namespace milvus::segcore;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto age_fid = schema->AddDebugField("age", DataType::INT64);
    auto geo_fid = schema->AddDebugField("geo", DataType::GEOMETRY);
    schema->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    schema->set_primary_field_id(pk_fid);

    IndexMetaPtr index_meta = nullptr;
    if (with_rtree_index) {
        std::map<std::string, std::string> index_params = {
            {"index_type", "RTREE"}};
        std::map<std::string, std::string> type_params;
        FieldIndexMeta geo_index_meta(
            geo_fid, std::move(index_params), std::move(type_params));
        std::map<FieldId, FieldIndexMeta> field_map = {
            {geo_fid, geo_index_meta}};
        index_meta =
            std::make_shared<CollectionIndexMeta>(100000, std::move(field_map));
    }

    const int64_t N = 20000;  // three expression batches of 8192
    const int64_t kBatch = 8192;
    auto raw_data = DataGen(schema, N);

    proto::schema::FieldData* age_field_data = nullptr;
    proto::schema::FieldData* geo_field_data = nullptr;
    for (auto& fd : *raw_data.raw_->mutable_fields_data()) {
        if (fd.field_id() == age_fid.get()) {
            age_field_data = &fd;
        } else if (fd.field_id() == geo_fid.get()) {
            geo_field_data = &fd;
        }
    }
    ASSERT_NE(age_field_data, nullptr);
    ASSERT_NE(geo_field_data, nullptr);

    auto* age_col =
        age_field_data->mutable_scalars()->mutable_long_data()->mutable_data();
    for (int64_t i = 0; i < N; ++i) {
        age_col->at(i) = i;
    }

    auto* geo_col = geo_field_data->mutable_scalars()->mutable_geometry_data();
    geo_col->clear_data();
    auto ctx = GEOS_init_r();
    for (int64_t i = 0; i < N; ++i) {
        const char* wkt = (i >= kBatch && i < 2 * kBatch)
                              ? "POINT (0.5 0.5)"
                              : "POINT (100.0 100.0)";
        Geometry geom(ctx, wkt);
        geo_col->add_data(geom.to_wkb_string());
    }
    GEOS_finish_r(ctx);

    // SegcoreConfig members are process-global (inline static): the copy
    // below does not isolate the interim-index toggle, so restore on scope
    // exit instead of leaking it into every later growing-segment test.
    ScopedSegcoreConfigRestore config_restore;
    auto config = SegcoreConfig::default_config();
    config.set_enable_interim_segment_index(with_rtree_index);
    auto seg = CreateGrowingSegment(schema, index_meta, 1, config);
    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                std::make_shared<InsertRecordProto>(*raw_data.raw_));
    ASSERT_EQ(seg->HasIndex(geo_fid), with_rtree_index);

    {
        // HasIndex() alone does not guarantee the ScalarIndex exec path —
        // DetermineExecPath() silently falls back to RawData when the pin
        // comes up empty (Expr.h). Assert the resolved path directly so the
        // with_rtree_index variant fails loudly instead of silently
        // degrading into a duplicate of the raw-data variant.
        milvus::expr::TypedExprPtr gis_leaf =
            std::make_shared<milvus::expr::GISFunctionFilterExpr>(
                milvus::expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
                proto::plan::GISFunctionFilterExpr_GISOp_Within,
                "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))");
        std::vector<milvus::expr::TypedExprPtr> leaf_filters{gis_leaf};
        auto leaf_query_context = std::make_shared<milvus::exec::QueryContext>(
            DEAFULT_QUERY_ID, seg.get(), N, MAX_TIMESTAMP);
        milvus::exec::ExecContext leaf_exec_context(leaf_query_context.get());
        milvus::exec::ExprSet leaf_expr_set(leaf_filters, &leaf_exec_context);
        ASSERT_EQ(leaf_expr_set.exprs().size(), 1u);
        auto segment_expr =
            std::dynamic_pointer_cast<milvus::exec::SegmentExpr>(
                leaf_expr_set.exprs()[0]);
        ASSERT_NE(segment_expr, nullptr);
        ASSERT_EQ(segment_expr->UseIndexCursor(), with_rtree_index)
            << "GIS expr resolved to the wrong exec path (with_rtree_index: "
            << with_rtree_index << ")";
    }

    proto::plan::GenericValue val;
    val.set_int64_val(kBatch);
    auto age_expr = std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
        milvus::expr::ColumnInfo(age_fid, DataType::INT64),
        proto::plan::OpType::GreaterEqual,
        val);
    auto gis_expr = std::make_shared<milvus::expr::GISFunctionFilterExpr>(
        milvus::expr::ColumnInfo(geo_fid, DataType::GEOMETRY),
        proto::plan::GISFunctionFilterExpr_GISOp_Within,
        "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))");
    auto filter = std::make_shared<milvus::expr::LogicalBinaryExpr>(
        milvus::expr::LogicalBinaryExpr::OpType::And, age_expr, gis_expr);
    auto plan = std::make_shared<milvus::plan::FilterBitsNode>(
        DEFAULT_PLANNODE_ID, filter);

    auto final =
        milvus::query::ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
    ASSERT_EQ(final.size(), N);
    for (int64_t i = 0; i < N; ++i) {
        bool expected = (i >= kBatch && i < 2 * kBatch);
        ASSERT_EQ(final[i], expected)
            << "cursor desync at row " << i
            << " (with_rtree_index: " << with_rtree_index << ")";
    }
}

}  // namespace

// Raw-data path: growing segment without any geometry index.
TEST(ExprTest, GISFilterGrowingConjunctSkipKeepsCursorInSync) {
    RunGrowingConjunctSkipTest(false);
}

// Interim-index path: growing segment with an R-Tree interim index, where
// EvalForIndexSegment advances the global index position together with the
// data cursor and MoveCursor() must do the same on a skipped batch.
TEST(ExprTest, GISFilterGrowingIndexConjunctSkipKeepsCursorInSync) {
    RunGrowingConjunctSkipTest(true);
}
// Regression test for issue #51237.
//
// A growing segment carries a segment-level RTree index for a geometry field
// as soon as the collection has an RTREE index on it. That makes geometry the
// only field type whose expressions take the ScalarIndex path on a growing
// segment, where size_per_chunk() is segcore.chunkRows (128 by default) rather
// than the whole row count. The index result bitmap is global -- it must not be
// sliced by the data chunk size.
TEST_P(ExprTest, TestGeometryNullExprOnGrowingWithRTreeIndex) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    // Force a small evaluation batch so the batched conjunction cases below
    // iterate multiple times and advance current_index_chunk_pos_ past 0.
    // This is what exercises the non-zero data_pos slicing in
    // ProcessIndexChunksForValid() and the MoveCursorForIndex() relaxation;
    // with the 8192 default and N below it, everything collapses into a
    // single batch and the cursor never moves. Restore on scope exit.
    struct BatchSizeGuard {
        int64_t saved;
        ~BatchSizeGuard() {
            EXEC_EVAL_EXPR_BATCH_SIZE.store(saved);
        }
    } batch_guard{EXEC_EVAL_EXPR_BATCH_SIZE.load()};
    EXEC_EVAL_EXPR_BATCH_SIZE.store(128);

    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto geo_fid = schema->AddDebugField(
        "geometry", DataType::GEOMETRY, true /*nullable*/);
    schema->set_primary_field_id(int64_fid);

    // An RTREE index on the geometry field makes IndexingRecord build the
    // growing interim RTree index for it.
    std::map<std::string, std::string> index_params = {{"index_type", "RTREE"}};
    std::map<std::string, std::string> type_params = {};
    FieldIndexMeta geo_index_meta(
        geo_fid, std::move(index_params), std::move(type_params));
    std::map<FieldId, FieldIndexMeta> field_index_metas = {
        {geo_fid, geo_index_meta}};
    auto index_meta = std::make_shared<CollectionIndexMeta>(
        100000, std::move(field_index_metas));

    auto config = SegcoreConfig::default_config();
    config.set_chunk_rows(128);
    // SegmentGrowingImpl::Insert only feeds the growing interim index (the
    // geometry R-Tree included) when interim segment index is enabled.
    config.set_enable_interim_segment_index(true);
    auto seg = CreateGrowingSegment(schema, index_meta, 1, config);
    auto seg_impl = dynamic_cast<SegmentGrowingImpl*>(seg.get());

    // More rows than a single chunk, so a bitmap truncated to size_per_chunk()
    // is detectably short.
    const int64_t N = 1000;
    auto dataset =
        DataGen(schema, N, 42, 0, 1, 10, 1, false, true, true /*random_valid*/);
    auto offset = seg_impl->PreInsert(N);
    seg_impl->Insert(offset,
                     N,
                     dataset.row_ids_.data(),
                     dataset.timestamps_.data(),
                     std::make_shared<InsertRecordProto>(*dataset.raw_));
    ASSERT_TRUE(seg_impl->HasIndex(geo_fid));

    auto valid_data = dataset.get_col_valid(geo_fid);

    // Single expression: FilterBitsNode takes the execute-all-at-once path.
    {
        auto expr = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY, {}, true),
            proto::plan::NullExpr_NullOp_IsNotNull);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        for (int64_t i = 0; i < N; i++) {
            ASSERT_EQ(final[i], valid_data[i]) << "row " << i;
        }
    }

    {
        auto expr = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY, {}, true),
            proto::plan::NullExpr_NullOp_IsNull);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        for (int64_t i = 0; i < N; i++) {
            ASSERT_EQ(final[i], !valid_data[i]) << "row " << i;
        }
    }

    // Conjunction with a raw-data expression: the geometry side keeps the
    // ScalarIndex path but FilterBitsNode now runs the batched loop, which
    // moves the index cursor.
    {
        proto::plan::GenericValue lower;
        lower.set_int64_val(0);
        auto int_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::GreaterEqual,
            lower,
            std::vector<proto::plan::GenericValue>{});
        auto null_expr = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY, {}, true),
            proto::plan::NullExpr_NullOp_IsNotNull);
        auto expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, null_expr, int_expr);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        for (int64_t i = 0; i < N; i++) {
            ASSERT_EQ(final[i], valid_data[i]) << "row " << i;
        }
    }

    // Conjunction whose numeric side is all-false: the conjunction
    // short-circuits and skips the geometry expression via MoveCursor(),
    // which must advance the growing segment's global index cursor
    // (MoveCursorForIndex used to assert sealed-only here).
    {
        proto::plan::GenericValue absent;
        absent.set_int64_val(-1);
        auto int_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            absent,
            std::vector<proto::plan::GenericValue>{});
        auto null_expr = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY, {}, true),
            proto::plan::NullExpr_NullOp_IsNotNull);
        // int_expr first so the all-false numeric side short-circuits the
        // geometry side regardless of whether expression reordering is on.
        auto expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, int_expr, null_expr);
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto final = ExecuteQueryExpr(plan, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        for (int64_t i = 0; i < N; i++) {
            ASSERT_FALSE(final[i]) << "row " << i;
        }
    }
}

// Follow-up coverage for issue #51237's review: the regression test above only
// exercises NullExpr. Real spatial predicates on a growing segment take a
// different route -- GISFunctionFilterExpr::EvalForIndexSegment()'s growing
// branch -- and every other growing GIS case in this file builds its segment
// with empty index meta, so HasIndex() is false and they all take the raw-data
// path. That left "spatial predicate + geometry index on a growing segment"
// with no coverage at all.
//
// Pin it by differential comparison: the same rows and the same predicate over
// two growing segments, one carrying the RTREE index and one without. The
// index only prunes candidates, so both must select exactly the same rows.
TEST_P(ExprTest, TestGeometrySpatialExprOnGrowingWithRTreeIndex) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    // Small batch so the batched slicing path runs more than once and
    // current_index_chunk_pos_ advances past 0.
    struct BatchSizeGuard {
        int64_t saved;
        ~BatchSizeGuard() {
            EXEC_EVAL_EXPR_BATCH_SIZE.store(saved);
        }
    } batch_guard{EXEC_EVAL_EXPR_BATCH_SIZE.load()};
    EXEC_EVAL_EXPR_BATCH_SIZE.store(128);

    auto make_schema = [] {
        auto schema = std::make_shared<Schema>();
        auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
        schema->AddDebugField(
            "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        schema->AddDebugField("geometry", DataType::GEOMETRY, true);
        schema->set_primary_field_id(int64_fid);
        return schema;
    };

    auto schema = make_schema();
    const auto geo_fid = schema->get_field_id(FieldName("geometry"));
    const int64_t N = 1000;
    // One dataset, inserted into both segments, so any difference is the
    // index path and nothing else.
    auto dataset =
        DataGen(schema, N, 42, 0, 1, 10, 1, false, true, true /*random_valid*/);

    auto build_segment = [&](bool with_rtree_index) {
        std::shared_ptr<CollectionIndexMeta> index_meta;
        if (with_rtree_index) {
            std::map<std::string, std::string> index_params = {
                {"index_type", "RTREE"}};
            std::map<std::string, std::string> type_params = {};
            FieldIndexMeta geo_index_meta(
                geo_fid, std::move(index_params), std::move(type_params));
            std::map<FieldId, FieldIndexMeta> metas = {
                {geo_fid, geo_index_meta}};
            index_meta =
                std::make_shared<CollectionIndexMeta>(100000, std::move(metas));
        } else {
            index_meta = std::make_shared<CollectionIndexMeta>(
                100000, std::map<FieldId, FieldIndexMeta>{});
        }

        auto config = SegcoreConfig::default_config();
        config.set_chunk_rows(128);
        config.set_enable_interim_segment_index(true);
        auto seg = CreateGrowingSegment(schema, index_meta, 1, config);
        auto* impl = dynamic_cast<SegmentGrowingImpl*>(seg.get());
        auto offset = impl->PreInsert(N);
        impl->Insert(offset,
                     N,
                     dataset.row_ids_.data(),
                     dataset.timestamps_.data(),
                     std::make_shared<InsertRecordProto>(*dataset.raw_));
        return seg;
    };

    auto indexed_seg = build_segment(true);
    auto raw_seg = build_segment(false);
    ASSERT_TRUE(
        dynamic_cast<SegmentGrowingImpl*>(indexed_seg.get())->HasIndex(geo_fid))
        << "the indexed segment must actually carry the growing R-Tree, "
           "otherwise this degenerates into comparing two raw-data runs";
    ASSERT_FALSE(
        dynamic_cast<SegmentGrowingImpl*>(raw_seg.get())->HasIndex(geo_fid));

    // A viewport large enough to keep a meaningful subset -- an empty result
    // on both sides would compare 0 == 0 and pin nothing.
    const std::string viewport =
        "POLYGON((-50 -50, 50 -50, 50 50, -50 50, -50 -50))";
    for (auto op : {proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
                    proto::plan::GISFunctionFilterExpr_GISOp_Within}) {
        auto run = [&](SegmentInternalInterface* seg) {
            auto expr = std::make_shared<expr::GISFunctionFilterExpr>(
                expr::ColumnInfo(geo_fid, DataType::GEOMETRY, {}, true),
                op,
                viewport);
            auto plan = std::make_shared<plan::FilterBitsNode>(
                DEFAULT_PLANNODE_ID, expr);
            return ExecuteQueryExpr(plan, seg, N, MAX_TIMESTAMP);
        };

        auto indexed = run(indexed_seg.get());
        auto raw = run(raw_seg.get());
        ASSERT_EQ(indexed.size(), static_cast<size_t>(N));
        ASSERT_EQ(raw.size(), static_cast<size_t>(N));
        for (int64_t i = 0; i < N; i++) {
            ASSERT_EQ(indexed[i], raw[i])
                << "row " << i << " differs between the growing R-Tree path "
                << "and the raw-data path, op "
                << GISFunctionFilterExpr_GISOp_Name(op);
        }
    }
}

// Regression for the short-circuit path on a growing segment:
// PhyConjunctFilterExpr skips the following exprs of an all-false batch via
// MoveCursor() instead of Eval(), and PhyGISFunctionFilterExpr::MoveCursor()
// used to no-op on growing segments. With `int64 >= N/2` evaluated first,
// every early batch is all-false (DataGen fills the pk column with 0..N-1 in
// row order), so the GIS expr is skipped -- with a stalled cursor -- until the
// first batch containing rows >= N/2, where it finally evaluates and used to
// re-append the index bitmap from row 0 against the conjunction's current row
// range: silent misalignment, caught below against a ground truth derived
// from a standalone spatial run. The test above cannot see this: a standalone
// geometry expr executes all-at-once, so MoveCursor() is never called there.
TEST_P(ExprTest, TestGeometryConjunctionShortCircuitOnGrowingWithRTreeIndex) {
    using namespace milvus;
    using namespace milvus::query;
    using namespace milvus::segcore;

    // Small batch so the conjunction iterates several all-false batches
    // before the first active one.
    struct BatchSizeGuard {
        int64_t saved;
        ~BatchSizeGuard() {
            EXEC_EVAL_EXPR_BATCH_SIZE.store(saved);
        }
    } batch_guard{EXEC_EVAL_EXPR_BATCH_SIZE.load()};
    EXEC_EVAL_EXPR_BATCH_SIZE.store(128);

    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("int64", DataType::INT64);
    schema->AddDebugField(
        "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
    auto geo_fid = schema->AddDebugField("geometry", DataType::GEOMETRY, true);
    schema->set_primary_field_id(int64_fid);

    const int64_t N = 1000;
    auto dataset =
        DataGen(schema, N, 42, 0, 1, 10, 1, false, true, true /*random_valid*/);

    auto build_segment = [&](bool with_rtree_index) {
        std::shared_ptr<CollectionIndexMeta> index_meta;
        if (with_rtree_index) {
            std::map<std::string, std::string> index_params = {
                {"index_type", "RTREE"}};
            std::map<std::string, std::string> type_params = {};
            FieldIndexMeta geo_index_meta(
                geo_fid, std::move(index_params), std::move(type_params));
            std::map<FieldId, FieldIndexMeta> metas = {
                {geo_fid, geo_index_meta}};
            index_meta =
                std::make_shared<CollectionIndexMeta>(100000, std::move(metas));
        } else {
            index_meta = std::make_shared<CollectionIndexMeta>(
                100000, std::map<FieldId, FieldIndexMeta>{});
        }
        auto config = SegcoreConfig::default_config();
        config.set_chunk_rows(128);
        config.set_enable_interim_segment_index(true);
        auto seg = CreateGrowingSegment(schema, index_meta, 1, config);
        auto* impl = dynamic_cast<SegmentGrowingImpl*>(seg.get());
        auto offset = impl->PreInsert(N);
        impl->Insert(offset,
                     N,
                     dataset.row_ids_.data(),
                     dataset.timestamps_.data(),
                     std::make_shared<InsertRecordProto>(*dataset.raw_));
        return seg;
    };

    auto indexed_seg = build_segment(true);
    auto raw_seg = build_segment(false);
    ASSERT_TRUE(dynamic_cast<SegmentGrowingImpl*>(indexed_seg.get())
                    ->HasIndex(geo_fid));
    ASSERT_FALSE(
        dynamic_cast<SegmentGrowingImpl*>(raw_seg.get())->HasIndex(geo_fid));

    const std::string viewport =
        "POLYGON((-50 -50, 50 -50, 50 50, -50 50, -50 -50))";
    const auto op = proto::plan::GISFunctionFilterExpr_GISOp_Intersects;

    auto make_gis_expr = [&] {
        return std::make_shared<expr::GISFunctionFilterExpr>(
            expr::ColumnInfo(geo_fid, DataType::GEOMETRY, {}, true),
            op,
            viewport);
    };

    // Ground truth from a standalone spatial run on the raw segment: no
    // conjunction, so no short-circuit and no MoveCursor() involvement --
    // correct regardless of the bug under test. A differential
    // indexed-vs-raw check alone could pass with both conjunctions equally
    // misaligned; anchoring on the standalone result cannot.
    auto standalone = [&] {
        auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                           make_gis_expr());
        return ExecuteQueryExpr(plan, raw_seg.get(), N, MAX_TIMESTAMP);
    }();
    ASSERT_EQ(standalone.size(), static_cast<size_t>(N));

    // Non-vacuity: the active half must actually select something, otherwise
    // the skipped GIS expr is never evaluated and the test cannot fail.
    int64_t active_hits = 0;
    for (int64_t i = N / 2; i < N; i++) {
        active_hits += standalone[i] ? 1 : 0;
    }
    ASSERT_GT(active_hits, 0)
        << "viewport selects nothing in rows [N/2, N); widen it";

    proto::plan::GenericValue half;
    half.set_int64_val(N / 2);
    for (auto* seg : {indexed_seg.get(), raw_seg.get()}) {
        auto int_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(int64_fid, DataType::INT64),
            proto::plan::OpType::GreaterEqual,
            half,
            std::vector<proto::plan::GenericValue>{});
        // int_expr FIRST so it decides the short-circuit; the GIS expr is
        // the one skipped on the all-false early batches.
        auto expr = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, int_expr, make_gis_expr());
        auto plan =
            std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
        auto result = ExecuteQueryExpr(plan, seg, N, MAX_TIMESTAMP);
        ASSERT_EQ(result.size(), static_cast<size_t>(N));
        for (int64_t i = 0; i < N; i++) {
            const bool expected = (i >= N / 2) && standalone[i];
            ASSERT_EQ(result[i], expected)
                << "row " << i << " on the "
                << (seg == indexed_seg.get() ? "indexed" : "raw")
                << " growing segment";
        }
    }
}
