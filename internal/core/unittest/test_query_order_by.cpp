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
#include <algorithm>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <vector>
#include "test_utils/DataGen.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "plan/PlanNode.h"
#include "plan/PlanNodeIdGenerator.h"
#include "test_utils/storage_test_utils.h"
#include "exec/expression/function/FunctionFactory.h"
#include "exec/QueryContext.h"
#include "common/Consts.h"
#include "common/Exception.h"
#include "common/FieldData.h"
#include "pb/plan.pb.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "query/PlanProto.h"
#include "common/TypesPlanPb.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::plan;

namespace {

void
SetInt64FieldData(GeneratedData& raw_data,
                  FieldId field_id,
                  const std::vector<int64_t>& values) {
    AssertInfo(raw_data.raw_->num_rows() == values.size(),
               "values size must match row count");
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != field_id.get()) {
            continue;
        }
        auto* data =
            field_data->mutable_scalars()->mutable_long_data()->mutable_data();
        data->Clear();
        data->Add(values.data(), values.data() + values.size());
        return;
    }
    ThrowInfo(FieldIDInvalid, "field id not found");
}

void
SetIntArrayFieldData(GeneratedData& raw_data,
                     FieldId field_id,
                     const std::vector<std::vector<int32_t>>& rows) {
    AssertInfo(raw_data.raw_->num_rows() == rows.size(),
               "array rows size must match row count");
    for (int i = 0; i < raw_data.raw_->fields_data_size(); i++) {
        auto* field_data = raw_data.raw_->mutable_fields_data(i);
        if (field_data->field_id() != field_id.get()) {
            continue;
        }
        auto* arrays =
            field_data->mutable_scalars()->mutable_array_data()->mutable_data();
        arrays->Clear();
        for (const auto& row : rows) {
            auto* array_data = arrays->Add();
            array_data->mutable_int_data()->mutable_data()->Add(
                row.data(), row.data() + row.size());
        }
        return;
    }
    ThrowInfo(FieldIDInvalid, "field id not found");
}

void
AddPositiveElementFilter(proto::plan::QueryPlanNode* query,
                         FieldId array_field_id) {
    auto* element_filter =
        query->mutable_predicates()->mutable_element_filter_expr();
    element_filter->set_struct_name("structA");

    auto* unary_range =
        element_filter->mutable_element_expr()->mutable_unary_range_expr();
    auto* column_info = unary_range->mutable_column_info();
    column_info->set_field_id(array_field_id.get());
    column_info->set_data_type(proto::schema::DataType::Int32);
    column_info->set_element_type(proto::schema::DataType::Int32);
    column_info->set_is_element_level(true);

    unary_range->set_op(proto::plan::OpType::GreaterThan);
    unary_range->mutable_value()->set_int64_val(0);
}

}  // namespace

class QueryOrderByTest : public testing::TestWithParam<bool> {
 public:
    constexpr static const char int8_field[] = "int8";
    constexpr static const char int16_field[] = "int16";
    constexpr static const char int32_field[] = "int32";
    constexpr static const char int64_field[] = "int64";
    constexpr static const char float_field[] = "float";
    constexpr static const char double_field[] = "double";
    constexpr static const char string_field[] = "string";
    constexpr static const char vector_field[] = "vector";

 protected:
    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        auto vec_fid = schema_->AddDebugField(
            "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        auto nullable = GetParam();
        auto int8_fid =
            schema_->AddDebugField(int8_field, DataType::INT8, nullable);
        auto int16_fid =
            schema_->AddDebugField(int16_field, DataType::INT16, nullable);
        auto int32_fid =
            schema_->AddDebugField(int32_field, DataType::INT32, nullable);
        auto int64_fid =
            schema_->AddDebugField(int64_field, DataType::INT64, nullable);
        auto float_fid =
            schema_->AddDebugField(float_field, DataType::FLOAT, nullable);
        auto double_fid =
            schema_->AddDebugField(double_field, DataType::DOUBLE, nullable);
        auto str_fid = schema_->AddDebugField(string_field, DataType::VARCHAR);
        auto vector_fid = schema_->AddDebugField(
            vector_field, DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        field_map_[int8_field] = int8_fid;
        field_map_[int16_field] = int16_fid;
        field_map_[int32_field] = int32_fid;
        field_map_[int64_field] = int64_fid;
        field_map_[float_field] = float_fid;
        field_map_[double_field] = double_fid;
        field_map_[string_field] = str_fid;
        field_map_[vector_field] = vector_fid;
        schema_->set_primary_field_id(str_fid);

        num_rows_ = 20;
        raw_data_ =
            DataGen(schema_, num_rows_, 42, 0, 1, 10, false, false, false);

        auto segment = CreateSealedWithFieldDataLoaded(schema_, raw_data_);
        segment_ = SegmentSealedSPtr(segment.release());

        milvus::exec::expression::FunctionFactory& factory =
            milvus::exec::expression::FunctionFactory::Instance();
        factory.Initialize();
    }

    void
    TearDown() override {
    }

    // Helper: create RetrievePlan with ORDER BY settings
    std::unique_ptr<query::RetrievePlan>
    createOrderByPlan(PlanNodePtr top_node,
                      int64_t limit,
                      const std::vector<FieldId>& pipeline_field_ids,
                      const std::vector<FieldId>& deferred_field_ids = {}) {
        auto retrieve_plan = std::make_unique<query::RetrievePlan>(schema_);
        retrieve_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
        retrieve_plan->plan_node_->plannodes_ = top_node;
        retrieve_plan->plan_node_->limit_ = limit;
        retrieve_plan->plan_node_->has_order_by_ = true;
        retrieve_plan->plan_node_->pipeline_field_ids_ = pipeline_field_ids;
        retrieve_plan->plan_node_->deferred_field_ids_ = deferred_field_ids;
        return retrieve_plan;
    }

    RowVectorPtr
    runProjectOnlyPlan(const std::vector<FieldId>& field_ids,
                       const std::vector<std::string>& field_names,
                       const std::vector<DataType>& field_types) {
        std::vector<PlanNodePtr> sources;
        PlanNodePtr mvcc_node =
            std::make_shared<MvccNode>(GetNextPlanNodeId(), sources);
        sources = {mvcc_node};
        PlanNodePtr project_node =
            std::make_shared<ProjectNode>(GetNextPlanNodeId(),
                                          std::vector<FieldId>(field_ids),
                                          std::vector<std::string>(field_names),
                                          std::vector<DataType>(field_types),
                                          sources);
        auto query_context = std::make_shared<milvus::exec::QueryContext>(
            "test_project_node",
            segment_.get(),
            num_rows_,
            MAX_TIMESTAMP,
            0,
            0,
            query::PlanOptions{false},
            std::make_shared<milvus::exec::QueryConfig>(
                std::unordered_map<std::string, std::string>{}));
        milvus::OpContext op_context;
        query_context->set_op_context(&op_context);
        auto plan_fragment = plan::PlanFragment(project_node);
        return milvus::query::ExecPlanNodeVisitor::ExecuteTask(plan_fragment,
                                                               query_context);
    }

    ColumnVectorPtr
    createInt64FieldDataColumn(const std::vector<int64_t>& data,
                               TargetBitmap&& valid,
                               size_t null_count) {
        FixedVector<int64_t> values(data.size());
        std::copy(data.begin(), data.end(), values.begin());
        auto field_data = std::make_shared<FieldData<int64_t>>(
            DataType::INT64, false, std::move(values));
        return std::make_shared<ColumnVector>(
            std::move(field_data), std::move(valid), null_count);
    }

    PlanNodePtr
    buildOrderByPlan(const std::string& sort_field_name,
                     const std::vector<std::string>& project_field_names,
                     bool ascending,
                     bool nulls_first,
                     int64_t limit,
                     std::vector<FieldId>& out_pipeline_ids) {
        // MvccNode
        std::vector<PlanNodePtr> sources;
        PlanNodePtr mvcc_node =
            std::make_shared<MvccNode>(GetNextPlanNodeId(), sources);
        sources = {mvcc_node};

        // Collect projected field IDs and types
        std::vector<FieldId> field_ids;
        std::vector<std::string> field_names;
        std::vector<DataType> field_types;
        for (auto& name : project_field_names) {
            auto fid = field_map_[name];
            field_ids.push_back(fid);
            field_names.push_back(name);
            field_types.push_back(schema_->operator[](fid).get_data_type());
        }
        // Append SegmentOffsetFieldID as the last pipeline column
        field_ids.push_back(SegmentOffsetFieldID);
        field_names.push_back("__segment_offset__");
        field_types.push_back(DataType::INT64);

        out_pipeline_ids = field_ids;

        // ProjectNode
        PlanNodePtr project_node =
            std::make_shared<ProjectNode>(GetNextPlanNodeId(),
                                          std::vector<FieldId>(field_ids),
                                          std::vector<std::string>(field_names),
                                          std::vector<DataType>(field_types),
                                          sources);
        sources = {project_node};

        // OrderByNode
        std::vector<expr::FieldAccessTypeExprPtr> sorting_keys;
        auto sort_fid = field_map_[sort_field_name];
        auto sort_type = schema_->operator[](sort_fid).get_data_type();
        sorting_keys.emplace_back(
            std::make_shared<const expr::FieldAccessTypeExpr>(
                sort_type, sort_field_name, sort_fid));

        std::vector<SortOrder> sorting_orders;
        sorting_orders.emplace_back(ascending, nulls_first);

        PlanNodePtr order_by_node =
            std::make_shared<OrderByNode>(GetNextPlanNodeId(),
                                          std::move(sorting_keys),
                                          std::move(sorting_orders),
                                          limit,
                                          sources);

        return order_by_node;
    }

 public:
    int64_t num_rows_{0};
    SegmentSealedSPtr segment_;
    std::shared_ptr<Schema> schema_;
    std::map<std::string, FieldId> field_map_;
    GeneratedData raw_data_;
};

INSTANTIATE_TEST_SUITE_P(QueryOrderBySuite,
                         QueryOrderByTest,
                         ::testing::Values(true, false));

TEST_P(QueryOrderByTest, ProjectNodeSegmentOffsetColumnAppendsAfterProjection) {
    auto output = runProjectOnlyPlan(
        {SegmentOffsetFieldID}, {"__segment_offset__"}, {DataType::INT64});
    ASSERT_NE(output, nullptr);
    ASSERT_EQ(output->size(), num_rows_);

    auto col = std::dynamic_pointer_cast<ColumnVector>(output->child(0));
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->size(), num_rows_);
    for (int64_t i = 0; i < num_rows_; ++i) {
        EXPECT_EQ(col->ValueAt<int64_t>(i), i);
    }

    auto other =
        createInt64FieldDataColumn({num_rows_}, TargetBitmap(1, true), 0);
    ASSERT_NO_THROW(col->append(*other));
    EXPECT_EQ(col->size(), num_rows_ + 1);
    EXPECT_EQ(col->ValueAt<int64_t>(num_rows_), num_rows_);
}

TEST_P(QueryOrderByTest,
       ProjectNodeMissingFieldAllNullColumnAppendsAfterProjection) {
    auto missing_field_id = FieldId(1000000);
    auto output = runProjectOnlyPlan(
        {missing_field_id}, {"missing_int64"}, {DataType::INT64});
    ASSERT_NE(output, nullptr);
    ASSERT_EQ(output->size(), num_rows_);

    auto col = std::dynamic_pointer_cast<ColumnVector>(output->child(0));
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->size(), num_rows_);
    ASSERT_EQ(col->nullCount(), num_rows_);
    for (int64_t i = 0; i < num_rows_; ++i) {
        EXPECT_FALSE(col->ValidAt(i));
    }

    auto other = createInt64FieldDataColumn({0}, TargetBitmap(1, false), 1);
    ASSERT_NO_THROW(col->append(*other));
    EXPECT_EQ(col->size(), num_rows_ + 1);
    EXPECT_EQ(col->nullCount(), num_rows_ + 1);
    EXPECT_FALSE(col->ValidAt(num_rows_));
}

TEST(QueryOrderByElementLevel, RestoresElementIndicesAfterSorting) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    auto array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto rank_fid = schema->AddDebugField("rank", DataType::INT64);
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);

    constexpr size_t N = 3;
    constexpr int array_len = 3;
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);
    SetInt64FieldData(raw_data, pk_fid, {10, 20, 30});
    SetInt64FieldData(raw_data, rank_fid, {20, 10, 30});
    SetIntArrayFieldData(raw_data,
                         array_fid,
                         {
                             {1, 0, 3},
                             {0, 5, 0},
                             {7, 8, 0},
                         });
    auto segment = SegmentSealedSPtr(
        CreateSealedWithFieldDataLoaded(schema, raw_data).release());

    proto::plan::PlanNode plan_node;
    plan_node.add_output_field_ids(pk_fid.get());
    plan_node.add_output_field_ids(rank_fid.get());

    auto* query = plan_node.mutable_query();
    query->set_limit(5);
    AddPositiveElementFilter(query, array_fid);
    auto* order_by = query->add_order_by_fields();
    order_by->set_field_id(rank_fid.get());
    order_by->set_ascending(true);
    order_by->set_nulls_first(false);

    auto parser = milvus::query::ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);
    auto results = segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_EQ(results->fields_data_size(), 2);
    ASSERT_TRUE(results->element_level());
    ASSERT_EQ(results->element_indices_size(), 5);
    ASSERT_EQ(results->offset_size(), 5);

    const auto& pk_data = results->fields_data(0).scalars().long_data().data();
    const auto& rank_data =
        results->fields_data(1).scalars().long_data().data();
    ASSERT_EQ(pk_data.size(), 5);
    ASSERT_EQ(rank_data.size(), 5);

    EXPECT_EQ(rank_data.Get(0), 10);
    EXPECT_EQ(pk_data.Get(0), 20);
    EXPECT_EQ(results->offset(0), 1);
    ASSERT_EQ(results->element_indices(0).indices_size(), 1);
    EXPECT_EQ(results->element_indices(0).indices(0), 1);

    for (int i : {1, 2}) {
        EXPECT_EQ(rank_data.Get(i), 20);
        EXPECT_EQ(pk_data.Get(i), 10);
        EXPECT_EQ(results->offset(i), 0);
        ASSERT_EQ(results->element_indices(i).indices_size(), 1);
    }
    std::set<int32_t> rank20_indices;
    rank20_indices.insert(results->element_indices(1).indices(0));
    rank20_indices.insert(results->element_indices(2).indices(0));
    EXPECT_EQ(rank20_indices, (std::set<int32_t>{0, 2}));

    for (int i : {3, 4}) {
        EXPECT_EQ(rank_data.Get(i), 30);
        EXPECT_EQ(pk_data.Get(i), 30);
        EXPECT_EQ(results->offset(i), 2);
        ASSERT_EQ(results->element_indices(i).indices_size(), 1);
    }
    std::set<int32_t> rank30_indices;
    rank30_indices.insert(results->element_indices(3).indices(0));
    rank30_indices.insert(results->element_indices(4).indices(0));
    EXPECT_EQ(rank30_indices, (std::set<int32_t>{0, 1}));
}

TEST_P(QueryOrderByTest, OrderBySingleInt64Asc) {
    auto nullable = GetParam();
    std::vector<FieldId> pipeline_ids;
    auto top_node = buildOrderByPlan(
        int64_field,
        {string_field, int64_field},  // project PK + sort field
        true,                         // ASC
        false,                        // NULLS LAST
        10,
        pipeline_ids);

    auto plan = createOrderByPlan(top_node, 10, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    // Should have at least 2 fields (string PK + int64)
    ASSERT_GE(results->fields_data_size(), 2);

    // Verify int64 column is sorted ASC
    auto& int64_data = results->fields_data(1);
    auto count = int64_data.scalars().long_data().data_size();
    ASSERT_GT(count, 0);
    ASSERT_LE(count, 10);

    if (!nullable) {
        for (int i = 1; i < count; i++) {
            EXPECT_LE(int64_data.scalars().long_data().data(i - 1),
                      int64_data.scalars().long_data().data(i))
                << "int64 values should be in ascending order at index " << i;
        }
    }
}

TEST_P(QueryOrderByTest, OrderBySingleInt64Desc) {
    auto nullable = GetParam();
    std::vector<FieldId> pipeline_ids;
    auto top_node = buildOrderByPlan(int64_field,
                                     {string_field, int64_field},
                                     false,  // DESC
                                     true,   // NULLS FIRST
                                     10,
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, 10, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_GE(results->fields_data_size(), 2);

    auto& int64_data = results->fields_data(1);
    auto count = int64_data.scalars().long_data().data_size();
    ASSERT_GT(count, 0);

    if (!nullable) {
        for (int i = 1; i < count; i++) {
            EXPECT_GE(int64_data.scalars().long_data().data(i - 1),
                      int64_data.scalars().long_data().data(i))
                << "int64 values should be in descending order at index " << i;
        }
    }
}

TEST_P(QueryOrderByTest, OrderByDoubleAsc) {
    auto nullable = GetParam();
    std::vector<FieldId> pipeline_ids;
    auto top_node = buildOrderByPlan(double_field,
                                     {string_field, double_field},
                                     true,   // ASC
                                     false,  // NULLS LAST
                                     num_rows_,
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, num_rows_, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_GE(results->fields_data_size(), 2);

    auto& double_data = results->fields_data(1);
    auto count = double_data.scalars().double_data().data_size();
    ASSERT_GT(count, 0);

    if (!nullable) {
        for (int i = 1; i < count; i++) {
            EXPECT_LE(double_data.scalars().double_data().data(i - 1),
                      double_data.scalars().double_data().data(i))
                << "double values should be in ascending order at index " << i;
        }
    }
}

TEST_P(QueryOrderByTest, OrderByStringAsc) {
    std::vector<FieldId> pipeline_ids;
    // string_field is PK and always non-nullable
    auto top_node = buildOrderByPlan(string_field,
                                     {string_field},
                                     true,   // ASC
                                     false,  // NULLS LAST
                                     num_rows_,
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, num_rows_, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_GE(results->fields_data_size(), 1);

    auto& str_data = results->fields_data(0);
    auto count = str_data.scalars().string_data().data_size();
    ASSERT_GT(count, 0);

    for (int i = 1; i < count; i++) {
        EXPECT_LE(str_data.scalars().string_data().data(i - 1),
                  str_data.scalars().string_data().data(i))
            << "string values should be in ascending order at index " << i;
    }
}

TEST_P(QueryOrderByTest, OrderByWithLimit) {
    std::vector<FieldId> pipeline_ids;
    int64_t limit = 5;
    auto top_node = buildOrderByPlan(int64_field,
                                     {string_field, int64_field},
                                     true,   // ASC
                                     false,  // NULLS LAST
                                     limit,
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, limit, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_GE(results->fields_data_size(), 2);

    auto& int64_data = results->fields_data(1);
    auto count = int64_data.scalars().long_data().data_size();
    // Should return at most `limit` rows
    EXPECT_LE(count, limit);
    EXPECT_GT(count, 0);
}

TEST_P(QueryOrderByTest, OrderByWithDeferredFields) {
    auto nullable = GetParam();
    // Two-project mode: project PK + sort field in pipeline,
    // defer double_field for late materialization
    std::vector<FieldId> pipeline_ids;
    auto top_node =
        buildOrderByPlan(int64_field,
                         {string_field, int64_field},  // pipeline fields
                         true,                         // ASC
                         false,                        // NULLS LAST
                         10,
                         pipeline_ids);

    auto double_fid = field_map_[double_field];
    auto plan = createOrderByPlan(top_node, 10, pipeline_ids, {double_fid});

    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    // Should have 3 fields: string PK + int64 + deferred double
    ASSERT_GE(results->fields_data_size(), 3);

    // Verify the deferred double field is present
    auto& deferred_data = results->fields_data(2);
    auto count = deferred_data.scalars().double_data().data_size();
    EXPECT_GT(count, 0);
}

TEST_P(QueryOrderByTest, OrderByWithDenseVectorOutput) {
    auto pk_fid = field_map_[string_field];
    auto double_fid = field_map_[double_field];
    auto vector_fid = field_map_[vector_field];

    proto::plan::PlanNode plan_node;
    plan_node.add_output_field_ids(pk_fid.get());
    plan_node.add_output_field_ids(vector_fid.get());

    auto* query = plan_node.mutable_query();
    query->set_limit(10);
    // Sort on the random double column, not the VARCHAR PK: DataGen pre-sorts
    // VARCHAR, so a PK sort would make the segment offsets handed to the
    // deferred bulk fetch the identity permutation and leave the vector
    // reordering unexercised.
    auto* order_by = query->add_order_by_fields();
    order_by->set_field_id(double_fid.get());
    order_by->set_ascending(true);
    order_by->set_nulls_first(false);

    auto parser = milvus::query::ProtoParser(schema_);
    auto plan = parser.CreateRetrievePlan(plan_node);
    EXPECT_EQ(plan->plan_node_->deferred_field_ids_,
              std::vector<FieldId>{vector_fid});
    EXPECT_EQ(plan->plan_node_->pipeline_field_ids_,
              (std::vector<FieldId>{pk_fid, double_fid, SegmentOffsetFieldID}));

    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    // Pipeline columns [pk, double] + deferred vector.
    ASSERT_EQ(results->fields_data_size(), 3);
    const auto& pk_data = results->fields_data(0);
    const auto& double_data = results->fields_data(1);
    const auto& vector_data = results->fields_data(2);
    auto row_count = pk_data.scalars().string_data().data_size();
    ASSERT_GT(row_count, 0);
    EXPECT_LE(row_count, query->limit());
    EXPECT_EQ(vector_data.field_id(), vector_fid.get());
    EXPECT_EQ(vector_data.vectors().dim(), 16);
    ASSERT_EQ(vector_data.vectors().float_vector().data_size(), row_count * 16);

    if (!GetParam()) {
        // Non-nullable double: the returned sort column must be ascending.
        for (int i = 1; i < row_count; i++) {
            EXPECT_LE(double_data.scalars().double_data().data(i - 1),
                      double_data.scalars().double_data().data(i));
        }
    }

    // Verify each deferred vector row carries the payload of the ORIGINAL row
    // selected by the sort: map returned PK -> original segment offset, then
    // compare the vector payload element-wise against the generated data.
    auto raw_pks = raw_data_.get_col<std::string>(pk_fid);
    auto raw_vectors = raw_data_.get_col<float>(vector_fid);
    std::map<std::string, int64_t> pk_to_offset;
    for (int64_t i = 0; i < num_rows_; i++) {
        pk_to_offset[raw_pks[i]] = i;
    }
    bool permuted = false;
    for (int i = 0; i < row_count; i++) {
        auto offset = pk_to_offset.at(pk_data.scalars().string_data().data(i));
        permuted = permuted || (offset != i);
        for (int d = 0; d < 16; d++) {
            EXPECT_EQ(vector_data.vectors().float_vector().data(i * 16 + d),
                      raw_vectors[offset * 16 + d])
                << "vector mismatch at result row " << i << " dim " << d
                << " (segment offset " << offset << ")";
        }
    }
    // The double sort must actually permute rows relative to insertion order;
    // an identity mapping would mean the deferred fetch path was never
    // exercised — the exact gap this test guards against.
    EXPECT_TRUE(permuted);
}

TEST_P(QueryOrderByTest, OrderByInt16Asc) {
    auto nullable = GetParam();
    std::vector<FieldId> pipeline_ids;
    auto top_node = buildOrderByPlan(int16_field,
                                     {string_field, int16_field},
                                     true,   // ASC
                                     false,  // NULLS LAST
                                     num_rows_,
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, num_rows_, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_GE(results->fields_data_size(), 2);

    auto& int_data = results->fields_data(1);
    // INT16 is stored as INT32 in protobuf
    auto count = int_data.scalars().int_data().data_size();
    ASSERT_GT(count, 0);

    if (!nullable) {
        for (int i = 1; i < count; i++) {
            EXPECT_LE(int_data.scalars().int_data().data(i - 1),
                      int_data.scalars().int_data().data(i))
                << "int16 values should be in ascending order at index " << i;
        }
    }
}

TEST_P(QueryOrderByTest, OrderByFloatDesc) {
    auto nullable = GetParam();
    std::vector<FieldId> pipeline_ids;
    auto top_node = buildOrderByPlan(float_field,
                                     {string_field, float_field},
                                     false,  // DESC
                                     true,   // NULLS FIRST
                                     num_rows_,
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, num_rows_, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_GE(results->fields_data_size(), 2);

    auto& float_data = results->fields_data(1);
    auto count = float_data.scalars().float_data().data_size();
    ASSERT_GT(count, 0);

    if (!nullable) {
        for (int i = 1; i < count; i++) {
            EXPECT_GE(float_data.scalars().float_data().data(i - 1),
                      float_data.scalars().float_data().data(i))
                << "float values should be in descending order at index " << i;
        }
    }
}

TEST_P(QueryOrderByTest, OrderByUnlimited) {
    // limit = -1 means return all rows
    std::vector<FieldId> pipeline_ids;
    auto top_node = buildOrderByPlan(int64_field,
                                     {string_field, int64_field},
                                     true,   // ASC
                                     false,  // NULLS LAST
                                     -1,     // unlimited
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, -1, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_GE(results->fields_data_size(), 2);

    auto& int64_data = results->fields_data(1);
    auto count = int64_data.scalars().long_data().data_size();
    // Should return all non-null rows
    EXPECT_GT(count, 0);
}

TEST_P(QueryOrderByTest, OrderByPopulatesIDs) {
    // Verify that FillOrderByResult populates the IDs field from PK
    std::vector<FieldId> pipeline_ids;
    auto top_node = buildOrderByPlan(int64_field,
                                     {string_field, int64_field},
                                     true,
                                     false,
                                     10,
                                     pipeline_ids);

    auto plan = createOrderByPlan(top_node, 10, pipeline_ids);
    auto results = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    // PK is VARCHAR, so IDs should be populated as str_id
    ASSERT_TRUE(results->has_ids());
    auto& ids = results->ids();
    ASSERT_TRUE(ids.has_str_id());
    auto pk_count = ids.str_id().data_size();
    EXPECT_GT(pk_count, 0);

    // IDs count should match fields_data row count
    auto& first_field = results->fields_data(0);
    auto field_count = first_field.scalars().string_data().data_size();
    EXPECT_EQ(pk_count, field_count);
}

TEST_P(QueryOrderByTest, OrderByMultiKey) {
    // Compound ORDER BY: int8 ASC, int16 DESC
    // Use integer types for both sort keys because DataGen's DOUBLE/FLOAT
    // always uses random values (ignoring random_val), making deterministic
    // secondary sort verification impossible.
    //
    // With random_val=true, repeat_count=1, N=100:
    // - VARCHAR PK: unique random strings (repeat_count=1 guarantees uniqueness)
    // - INT8: random() % 200 cast to int8_t → small range, many collisions
    // - INT16: random() % 200 → different values within INT8 groups
    auto nullable = GetParam();
    int64_t N = 100;
    auto raw_data = DataGen(schema_,
                            N,
                            /*seed=*/99,
                            /*ts_offset=*/0,
                            /*repeat_count=*/1,
                            /*array_len=*/10,
                            /*group_count=*/false,
                            /*random_pk=*/false,
                            /*random_val=*/true);
    auto local_segment = SegmentSealedSPtr(
        CreateSealedWithFieldDataLoaded(schema_, raw_data).release());

    // MvccNode
    std::vector<PlanNodePtr> sources;
    PlanNodePtr mvcc_node =
        std::make_shared<MvccNode>(GetNextPlanNodeId(), sources);
    sources = {mvcc_node};

    // Project: PK (string) + int8 + int16 + SegmentOffset
    auto str_fid = field_map_[string_field];
    auto i8_fid = field_map_[int8_field];
    auto i16_fid = field_map_[int16_field];

    std::vector<FieldId> field_ids = {
        str_fid, i8_fid, i16_fid, SegmentOffsetFieldID};
    std::vector<std::string> field_names = {
        string_field, int8_field, int16_field, "__segment_offset__"};
    std::vector<DataType> field_types = {
        schema_->operator[](str_fid).get_data_type(),
        schema_->operator[](i8_fid).get_data_type(),
        schema_->operator[](i16_fid).get_data_type(),
        DataType::INT64};
    auto pipeline_ids = field_ids;

    PlanNodePtr project_node =
        std::make_shared<ProjectNode>(GetNextPlanNodeId(),
                                      std::vector<FieldId>(field_ids),
                                      std::vector<std::string>(field_names),
                                      std::vector<DataType>(field_types),
                                      sources);
    sources = {project_node};

    // OrderByNode: int8 ASC NULLS LAST, int16 DESC NULLS FIRST
    std::vector<expr::FieldAccessTypeExprPtr> sorting_keys;
    sorting_keys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        schema_->operator[](i8_fid).get_data_type(), int8_field, i8_fid));
    sorting_keys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        schema_->operator[](i16_fid).get_data_type(), int16_field, i16_fid));

    std::vector<SortOrder> sorting_orders;
    sorting_orders.emplace_back(true, false);  // int8 ASC, NULLS LAST
    sorting_orders.emplace_back(false, true);  // int16 DESC, NULLS FIRST

    PlanNodePtr order_by_node =
        std::make_shared<OrderByNode>(GetNextPlanNodeId(),
                                      std::move(sorting_keys),
                                      std::move(sorting_orders),
                                      N,
                                      sources);

    auto plan = createOrderByPlan(order_by_node, N, pipeline_ids);
    auto results = local_segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    // Should have 3 user fields: string PK + int8 + int16
    // INT8 and INT16 are both stored as int_data in protobuf
    ASSERT_GE(results->fields_data_size(), 3);

    auto& i8_data = results->fields_data(1);
    auto& i16_data = results->fields_data(2);
    auto count = i8_data.scalars().int_data().data_size();
    ASSERT_GT(count, 0);
    ASSERT_EQ(count, i16_data.scalars().int_data().data_size());

    if (!nullable) {
        // INT8 has small value range → guaranteed collisions in 100 rows.
        // Within each INT8 group, verify INT16 is sorted DESC.
        bool secondary_sort_tested = false;
        for (int i = 1; i < count; i++) {
            auto prev_i8 = i8_data.scalars().int_data().data(i - 1);
            auto curr_i8 = i8_data.scalars().int_data().data(i);
            EXPECT_LE(prev_i8, curr_i8)
                << "int8 should be ascending at index " << i;

            if (prev_i8 == curr_i8) {
                secondary_sort_tested = true;
                EXPECT_GE(i16_data.scalars().int_data().data(i - 1),
                          i16_data.scalars().int_data().data(i))
                    << "int16 should be descending within equal int8 group "
                       "at index "
                    << i;
            }
        }
        EXPECT_TRUE(secondary_sort_tested)
            << "No duplicate int8 values found — secondary sort was not tested";
    }
}

// ORDER BY on JSON paths, planned from the proto and run on a sealed (false)
// and a growing (true) segment.
class QueryOrderByJsonPathTest : public testing::TestWithParam<bool> {
 protected:
    static constexpr int64_t kFirstKey = -20000;
    static constexpr int64_t kSecondKey = -20001;

    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        pk_ = schema_->AddDebugField("id", DataType::INT64);
        schema_->set_primary_field_id(pk_);
        rank_ = schema_->AddDebugField("rank", DataType::INT64);
        meta_ = schema_->AddDebugField("meta", DataType::JSON, true);
        dynamic_ = schema_->AddDebugField("$meta", DataType::JSON);
        schema_->set_dynamic_field_id(dynamic_);
    }

    // Primary keys are 1..N in row order. nullopt is a NULL meta document.
    std::shared_ptr<SegmentInterface>
    MakeSegment(const std::vector<std::optional<std::string>>& meta,
                const std::vector<std::string>& dynamic = {},
                const std::vector<int64_t>& rank = {}) const {
        const auto rows = static_cast<int64_t>(meta.size());
        auto data = DataGen(schema_, rows);
        std::vector<int64_t> pks(rows);
        std::iota(pks.begin(), pks.end(), 1);
        SetInt64FieldData(data, pk_, pks);
        SetInt64FieldData(
            data, rank_, rank.empty() ? std::vector<int64_t>(rows, 0) : rank);
        for (auto& field : *data.raw_->mutable_fields_data()) {
            const bool is_meta = field.field_id() == meta_.get();
            if (!is_meta && field.field_id() != dynamic_.get()) {
                continue;
            }
            auto* documents =
                field.mutable_scalars()->mutable_json_data()->mutable_data();
            documents->Clear();
            for (int64_t i = 0; i < rows; ++i) {
                if (is_meta) {
                    *documents->Add() = meta[i].value_or("");
                } else {
                    *documents->Add() = dynamic.empty() ? "{}" : dynamic[i];
                }
            }
            if (is_meta) {
                auto* valid = MutableFieldDataRowValidData(&field);
                valid->Clear();
                for (const auto& document : meta) {
                    valid->Add(document.has_value());
                }
                SyncFieldDataRowValidData(&field);
            }
        }

        if (!GetParam()) {
            return CreateSealedWithFieldDataLoaded(schema_, data);
        }
        auto segment = CreateGrowingSegment(schema_, empty_index_meta);
        const auto offset = segment->PreInsert(rows);
        segment->Insert(offset,
                        rows,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        std::make_shared<InsertRecordProto>(*data.raw_));
        return segment;
    }

    static void
    AddPathKey(proto::plan::PlanNode& plan,
               int64_t column_id,
               FieldId json_field,
               const std::vector<std::string>& path,
               bool ascending,
               bool nulls_first) {
        auto* order_by = plan.mutable_query()->add_order_by_fields();
        order_by->set_field_id(column_id);
        order_by->set_ascending(ascending);
        order_by->set_nulls_first(nulls_first);
        auto* source = order_by->mutable_json_path();
        source->set_field_id(json_field.get());
        source->set_data_type(proto::schema::DataType::JSON);
        for (const auto& key : path) {
            source->add_nested_path(key);
        }
    }

    proto::plan::PlanNode
    MakePlan(int64_t limit) const {
        proto::plan::PlanNode plan;
        plan.add_output_field_ids(pk_.get());
        plan.mutable_query()->set_limit(limit);
        return plan;
    }

    static std::unique_ptr<proto::segcore::RetrieveResults>
    Run(const SegmentInterface& segment,
        const SchemaPtr& schema,
        const proto::plan::PlanNode& plan_node) {
        auto plan =
            milvus::query::ProtoParser(schema).CreateRetrievePlan(plan_node);
        return segment.Retrieve(
            nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    }

    static std::vector<int64_t>
    Pks(const proto::segcore::RetrieveResults& results) {
        const auto& ids = results.ids().int_id().data();
        return {ids.begin(), ids.end()};
    }

    SchemaPtr schema_;
    FieldId pk_{0};
    FieldId rank_{0};
    FieldId meta_{0};
    FieldId dynamic_{0};
};

INSTANTIATE_TEST_SUITE_P(SealedAndGrowing,
                         QueryOrderByJsonPathTest,
                         ::testing::Values(false, true));

TEST_P(QueryOrderByJsonPathTest, MixedValuesAndNullPlacement) {
    const auto segment = MakeSegment({
        R"({"price":9007199254740993})",
        R"({"price":9007199254740992})",
        R"({"price":9007199254740992.5})",
        R"({"price":1.5})",
        R"({"price":"9"})",
        R"({"price":null})",
        "{}",
        std::nullopt,
        R"({"price":-3})",
        R"({"price":true})",
        R"({"price":{"x":1}})",
        R"({"price":2})",
    });
    const auto run = [&](int64_t limit, bool ascending, bool nulls_first) {
        auto plan = MakePlan(limit);
        AddPathKey(
            plan, kFirstKey, meta_, {"price"}, ascending, nulls_first);
        return Pks(*Run(*segment, schema_, plan));
    };

    // The limit is smaller than the input, so a wrong comparison anywhere
    // would drop a row that belongs to the page.
    EXPECT_EQ(run(8, true, false),
              (std::vector<int64_t>{10, 9, 4, 12, 2, 3, 1, 5}));
    EXPECT_EQ(run(3, false, false), (std::vector<int64_t>{5, 1, 3}));

    // JSON null, a missing key, a NULL document and an object are all NULL.
    auto nulls_first = run(6, true, true);
    ASSERT_EQ(nulls_first.size(), 6);
    EXPECT_EQ(std::set<int64_t>(nulls_first.begin(), nulls_first.begin() + 4),
              (std::set<int64_t>{6, 7, 8, 11}));
    EXPECT_EQ(nulls_first[4], 10);
    EXPECT_EQ(nulls_first[5], 9);
    EXPECT_EQ(run(12, false, true).back(), 10);
}

TEST_P(QueryOrderByJsonPathTest, BestRowsInLastReadBatch) {
    // More than two read batches, with the smallest keys at the end.
    constexpr int64_t rows = 2500;
    std::vector<std::optional<std::string>> meta;
    for (int64_t i = 0; i < rows; ++i) {
        meta.push_back(R"({"a":{"b":[0,)" + std::to_string(rows - i) + "]}}");
    }
    const auto segment = MakeSegment(meta);
    auto plan = MakePlan(5);
    AddPathKey(plan, kFirstKey, meta_, {"a", "b", "1"}, true, false);
    EXPECT_EQ(Pks(*Run(*segment, schema_, plan)),
              (std::vector<int64_t>{2500, 2499, 2498, 2497, 2496}));
}

TEST_P(QueryOrderByJsonPathTest, TwoPathsWithProjectedDynamicOutput) {
    const std::vector<std::string> dynamic = {
        R"({"a":2,"b":{"c":"x"},"keep":1})",
        R"({"a":1,"b":{"c":"x"},"keep":2})",
        R"({"a":1,"b":{"c":"z"},"keep":3})",
        R"({"b":{"c":"z"},"keep":4})",
        R"({"a":1.0,"b":{"c":"y"},"keep":5})",
    };
    const auto segment = MakeSegment(
        std::vector<std::optional<std::string>>(dynamic.size(), "{}"), dynamic);
    auto plan_node = MakePlan(4);
    // The dynamic field is both the sort source and a projected output.
    plan_node.add_output_field_ids(dynamic_.get());
    plan_node.add_dynamic_fields("keep");
    AddPathKey(plan_node, kFirstKey, dynamic_, {"a"}, true, false);
    AddPathKey(plan_node, kSecondKey, dynamic_, {"b", "c"}, false, true);

    auto plan =
        milvus::query::ProtoParser(schema_).CreateRetrievePlan(plan_node);
    EXPECT_EQ(plan->plan_node_->pipeline_field_ids_,
              (std::vector<FieldId>{pk_,
                                    FieldId(kFirstKey),
                                    FieldId(kSecondKey),
                                    SegmentOffsetFieldID}));
    EXPECT_EQ(plan->plan_node_->deferred_field_ids_,
              std::vector<FieldId>{dynamic_});
    // Access checks see the JSON field, not the reserved column IDs.
    EXPECT_EQ(plan->access_entries_, (std::vector<FieldId>{dynamic_, pk_}));

    const auto results = Run(*segment, schema_, plan_node);
    EXPECT_EQ(Pks(*results), (std::vector<int64_t>{3, 5, 2, 1}));
    ASSERT_EQ(results->fields_data_size(), 4);
    EXPECT_EQ(results->fields_data(1).field_id(), kFirstKey);
    EXPECT_EQ(results->fields_data(2).field_id(), kSecondKey);
    const auto& output = results->fields_data(3);
    EXPECT_EQ(output.field_id(), dynamic_.get());
    const auto& documents = output.scalars().json_data().data();
    ASSERT_EQ(documents.size(), 4);
    EXPECT_EQ(documents.Get(0), R"({"keep":3})");
    EXPECT_EQ(documents.Get(1), R"({"keep":5})");
    EXPECT_EQ(documents.Get(2), R"({"keep":2})");
    EXPECT_EQ(documents.Get(3), R"({"keep":1})");
}

TEST_P(QueryOrderByJsonPathTest, ScalarKeyBreaksPathTies) {
    const auto segment = MakeSegment({R"({"p":1})",
                                      R"({"p":1.0})",
                                      R"({"p":10e-1})",
                                      R"({"p":0})",
                                      "{}",
                                      R"({"p":null})"},
                                     {},
                                     {3, 1, 2, 9, 8, 7});
    auto plan = MakePlan(6);
    AddPathKey(plan, kFirstKey, meta_, {"p"}, true, false);
    auto* rank = plan.mutable_query()->add_order_by_fields();
    rank->set_field_id(rank_.get());
    rank->set_ascending(true);
    EXPECT_EQ(Pks(*Run(*segment, schema_, plan)),
              (std::vector<int64_t>{4, 2, 3, 1, 6, 5}));
}

TEST_P(QueryOrderByJsonPathTest, FieldAddedAfterSegmentIsNull) {
    const auto segment =
        MakeSegment({"{}", "{}", "{}"}, {}, /*rank=*/{2, 3, 1});
    auto evolved = std::make_shared<Schema>(*schema_);
    const auto added = evolved->AddDebugField("added", DataType::JSON, true);
    auto plan = MakePlan(2);
    AddPathKey(plan, kFirstKey, added, {"p"}, true, false);
    auto* rank = plan.mutable_query()->add_order_by_fields();
    rank->set_field_id(rank_.get());
    rank->set_ascending(true);
    const auto results = Run(*segment, evolved, plan);
    EXPECT_EQ(Pks(*results), (std::vector<int64_t>{3, 1}));
    const auto& validity = GetFieldDataRowValidData(results->fields_data(1));
    ASSERT_EQ(validity.size(), 2);
    EXPECT_FALSE(validity.Get(0));
    EXPECT_FALSE(validity.Get(1));
}

TEST_P(QueryOrderByJsonPathTest, CorruptedDocumentFailsTheQuery) {
    const auto segment = MakeSegment({R"({"p":1})", R"({"p":1x})"});
    auto plan = MakePlan(1);
    AddPathKey(plan, kFirstKey, meta_, {"p"}, true, false);
    try {
        Run(*segment, schema_, plan);
        FAIL() << "a corrupted document was sorted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }
}

TEST_P(QueryOrderByJsonPathTest, NumberWithoutSortKeyFailsTheQuery) {
    // Row 2 is the smaller number. A tie would let the id pick row 1.
    const auto segment = MakeSegment({R"({"v":1e2147483648,"w":2})",
                                      R"({"v":9e2147483647,"w":1})",
                                      R"({"v":9e2147483646,"w":3})",
                                      R"({"v":1e2147483646,"w":4})"},
                                     {},
                                     /*rank=*/{1, 2, 3, 4});
    const auto make_plan = [&](const std::string& path) {
        auto plan = MakePlan(1);
        AddPathKey(plan, kFirstKey, meta_, {path}, true, false);
        auto* id = plan.mutable_query()->add_order_by_fields();
        id->set_field_id(pk_.get());
        id->set_ascending(true);
        return plan;
    };

    auto plan = make_plan("v");
    try {
        Run(*segment, schema_, plan);
        FAIL() << "a number without a sort key was sorted";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::InvalidParameter);
    }

    // Rows that the filter excludes and paths that are not sort keys do not
    // matter.
    auto* range = plan.mutable_query()
                      ->mutable_predicates()
                      ->mutable_unary_range_expr();
    range->mutable_column_info()->set_field_id(rank_.get());
    range->mutable_column_info()->set_data_type(proto::schema::DataType::Int64);
    range->set_op(proto::plan::OpType::GreaterThan);
    range->mutable_value()->set_int64_val(2);
    EXPECT_EQ(Pks(*Run(*segment, schema_, plan)), std::vector<int64_t>{4});
    EXPECT_EQ(Pks(*Run(*segment, schema_, make_plan("w"))),
              std::vector<int64_t>{2});
}

TEST(QueryOrderByJsonPathPlanTest, RejectsInvalidPathKeys) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto meta = schema->AddDebugField("meta", DataType::JSON);

    const auto add_key = [](proto::plan::PlanNode& plan,
                            int64_t column_id,
                            FieldId source,
                            const std::vector<std::string>& path) {
        auto* order_by = plan.mutable_query()->add_order_by_fields();
        order_by->set_field_id(column_id);
        order_by->mutable_json_path()->set_field_id(source.get());
        for (const auto& key : path) {
            order_by->mutable_json_path()->add_nested_path(key);
        }
    };
    const auto parse = [&](const proto::plan::PlanNode& plan) {
        milvus::query::ProtoParser(schema).CreateRetrievePlan(plan);
    };

    proto::plan::PlanNode valid;
    valid.add_output_field_ids(pk.get());
    valid.mutable_query()->set_limit(1);
    add_key(valid, -20000, meta, {"p"});
    EXPECT_NO_THROW(parse(valid));

    auto duplicate = valid;
    add_key(duplicate, -20000, meta, {"q"});
    EXPECT_THROW(parse(duplicate), SegcoreError);

    auto grouped = valid;
    grouped.mutable_query()->add_group_by_field_ids(pk.get());
    EXPECT_THROW(parse(grouped), SegcoreError);

    const auto expect_rejected = [&](int64_t column_id,
                                     FieldId source,
                                     const std::vector<std::string>& path) {
        proto::plan::PlanNode plan;
        plan.add_output_field_ids(pk.get());
        plan.mutable_query()->set_limit(1);
        add_key(plan, column_id, source, path);
        EXPECT_THROW(parse(plan), SegcoreError) << column_id;
    };
    expect_rejected(-20000, meta, {});
    expect_rejected(-20000, pk, {"p"});
    expect_rejected(-20000, FieldId(99999), {"p"});
    expect_rejected(meta.get(), meta, {"p"});
    expect_rejected(SegmentOffsetFieldID.get(), meta, {"p"});
    expect_rejected(ElementIndexFieldID.get(), meta, {"p"});
}
