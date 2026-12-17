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
#include <map>
#include <optional>
#include <numeric>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>
#include "common/Utils.h"
#include "test_utils/DataGen.h"
#include "segcore/SegmentSealed.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "plan/PlanNode.h"
#include "plan/PlanNodeIdGenerator.h"
#include "test_utils/storage_test_utils.h"
#include "exec/expression/function/FunctionFactory.h"
#include "exec/operator/query-agg/CountAggregateBase.h"
#include "exec/HashTable.h"
#include "exec/VectorHasher.h"
#include "pb/plan.pb.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "query/PlanProto.h"

using namespace milvus;
using namespace milvus::segcore;
using namespace milvus::plan;

class QueryAggTest : public testing::TestWithParam<bool> {
 public:
    constexpr static const char bool_field[] = "bool";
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
        schema_->AddDebugField(
            "fakevec", DataType::VECTOR_FLOAT, 16, knowhere::metric::L2);
        auto nullable = GetParam();
        auto bool_fid =
            schema_->AddDebugField(bool_field, DataType::BOOL, nullable);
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
        field_map_[bool_field] = bool_fid;
        field_map_[int8_field] = int8_fid;
        field_map_[int16_field] = int16_fid;
        field_map_[int32_field] = int32_fid;
        field_map_[int64_field] = int64_fid;
        field_map_[float_field] = float_fid;
        field_map_[double_field] = double_fid;
        field_map_[string_field] = str_fid;
        field_map_[vector_field] = vector_fid;
        schema_->set_primary_field_id(str_fid);

        num_rows_ = 10;
        auto raw_data =
            DataGen(schema_, num_rows_, 42, 0, 2, 10, false, false, false);

        auto segment = CreateSealedWithFieldDataLoaded(schema_, raw_data);
        segment_ = SegmentSealedSPtr(segment.release());

        milvus::exec::expression::FunctionFactory& factory =
            milvus::exec::expression::FunctionFactory::Instance();
        factory.Initialize();
    }

    void
    TearDown() override {
    }

 public:
    int64_t num_rows_{0};
    SegmentSealedSPtr segment_;
    std::shared_ptr<Schema> schema_;
    std::map<std::string, FieldId> field_map_;
};

INSTANTIATE_TEST_SUITE_P(TaskTestSuite,
                         QueryAggTest,
                         ::testing::Values(true, false));

// Helper function to create RetrievePlan from aggregation plan node
std::unique_ptr<query::RetrievePlan>
createRetrievePlan(SchemaPtr schema,
                   milvus::plan::PlanNodePtr agg_node,
                   int64_t limit) {
    auto retrieve_plan = std::make_unique<query::RetrievePlan>(schema);
    retrieve_plan->plan_node_ = std::make_unique<query::RetrievePlanNode>();
    retrieve_plan->plan_node_->plannodes_ = agg_node;
    retrieve_plan->plan_node_->limit_ = limit;
    return retrieve_plan;
}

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
SetInt32FieldData(GeneratedData& raw_data,
                  FieldId field_id,
                  const std::vector<int32_t>& values,
                  const std::vector<bool>& valid) {
    AssertInfo(raw_data.raw_->num_rows() == values.size() &&
                   (valid.empty() || values.size() == valid.size()),
               "values and validity must match row count");
    for (auto& field : *raw_data.raw_->mutable_fields_data()) {
        if (field.field_id() != field_id.get()) {
            continue;
        }
        auto* data =
            field.mutable_scalars()->mutable_int_data()->mutable_data();
        data->Clear();
        data->Add(values.data(), values.data() + values.size());
        auto* validity = field.mutable_scalars()->mutable_valid_data();
        validity->Clear();
        for (bool is_valid : valid) {
            validity->Add(is_valid);
        }
        return;
    }
    ThrowInfo(FieldIDInvalid, "field id not found");
}

std::string
PercentileInt64GroupKey(int64_t value) {
    std::string key(1, '\x01');
    for (unsigned byte = 0; byte < sizeof(value); ++byte) {
        key.push_back(
            static_cast<char>(static_cast<uint64_t>(value) >> (byte * 8)));
    }
    return key;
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

SegmentSealedSPtr
CreateElementLevelQuerySegment(SchemaPtr schema,
                               FieldId pk_fid,
                               FieldId array_fid) {
    constexpr size_t N = 3;
    constexpr int array_len = 3;
    auto raw_data = DataGen(schema, N, 42, 0, 1, array_len);
    SetInt64FieldData(raw_data, pk_fid, {10, 20, 30});
    SetIntArrayFieldData(raw_data,
                         array_fid,
                         {
                             {1, 0, 3},
                             {0, 5, 0},
                             {7, 8, 0},
                         });
    return SegmentSealedSPtr(
        CreateSealedWithFieldDataLoaded(schema, raw_data).release());
}

}  // namespace

TEST_P(QueryAggTest, GroupFixedLengthType) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    auto nullable = GetParam();
    //set up mvcc_node + project_node + agg_node
    // group by int16_field
    // mvcc node
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};
    // project node
    auto int16_id = field_map_[int16_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{int16_id},
        std::vector<std::string>{int16_field},
        std::vector<DataType>{DataType::INT16},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};
    // agg node
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT16, int16_field, int16_id));
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::vector<std::string>{},
        std::vector<plan::AggregationNode::Aggregate>{},
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 1);
    auto& field_data = retrieve_results->fields_data(0);
    auto result_size = field_data.scalars().int_data().data_size();

    if (nullable) {
        // as there are 10 values repeating 2 times, after groupby, at most 6 valid unique values will be returned
        EXPECT_EQ(result_size, 6);
    } else {
        EXPECT_EQ(result_size, 5);
    }

    if (!nullable) {
        std::set<int32_t> set;
        for (int i = 0; i < result_size; i++) {
            int32_t val = field_data.scalars().int_data().data(i);
            EXPECT_EQ(set.count(val), 0)
                << "there should not be any duplicated vals in the returned "
                   "column";
            set.insert(val);
        }
        EXPECT_EQ(set.size(), result_size);
    }
}

TEST_P(QueryAggTest, ProjectIndexOnlyGroupBy) {
    auto field = field_map_[int64_field];
    auto data = DataGen(schema_, num_rows_, 42, 0, 2, 10, false, false, false);
    auto values = data.get_col<int64_t>(field);
    auto validity =
        GetParam() ? data.get_col_valid(field) : FixedVector<bool>();
    auto opened = test::consumer::BuildScalarReader(
        field,
        DataType::INT64,
        "STL_SORT",
        num_rows_,
        values.data(),
        GetParam() ? validity.data() : nullptr);
    auto info = test::consumer::MakeLoadIndexInfo(
        std::move(opened), DataType::INT64, field.get());
    info.load_resource_request.reset();
    segment_->LoadIndex(info);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment_.get());
    ASSERT_NE(sealed, nullptr);
    ASSERT_TRUE(sealed->IndexHasRawData(field));
    segment_->DropFieldData(field);
    ASSERT_FALSE(segment_->HasFieldData(field));

    auto mvcc = std::make_shared<MvccNode>(GetNextPlanNodeId(),
                                           std::vector<PlanNodePtr>{});
    auto project =
        std::make_shared<ProjectNode>(GetNextPlanNodeId(),
                                      std::vector<FieldId>{field},
                                      std::vector<std::string>{int64_field},
                                      std::vector<DataType>{DataType::INT64},
                                      std::vector<PlanNodePtr>{mvcc});
    auto count = std::make_shared<const expr::CallExpr>(
        "count", std::vector<expr::TypedExprPtr>{}, nullptr);
    std::vector<AggregationNode::Aggregate> aggregates{{count}};
    aggregates.back().resultType_ = DataType::INT64;
    auto aggregate = std::make_shared<AggregationNode>(
        GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{
            std::make_shared<const expr::FieldAccessTypeExpr>(
                DataType::INT64, int64_field, field)},
        std::vector<std::string>{"count"},
        std::move(aggregates),
        std::vector<PlanNodePtr>{project});
    auto plan = createRetrievePlan(schema_, aggregate, num_rows_);
    auto result = segment_->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_EQ(result->fields_data_size(), 2);
    std::map<std::optional<int64_t>, int64_t> expected, actual;
    for (int64_t i = 0; i < num_rows_; ++i) {
        auto key = !GetParam() || validity[i]
                       ? std::optional<int64_t>(values[i])
                       : std::nullopt;
        ++expected[key];
    }
    const auto& keys = result->fields_data(0);
    const auto key_validity = GetFieldDataRowValidData(keys);
    const auto& counts = result->fields_data(1).scalars().long_data();
    for (int64_t i = 0; i < keys.scalars().long_data().data_size(); ++i) {
        auto key =
            !GetParam() || key_validity[i]
                ? std::optional<int64_t>(keys.scalars().long_data().data(i))
                : std::nullopt;
        ASSERT_EQ(actual.count(key), 0);
        actual[key] = counts.data(i);
    }
    EXPECT_EQ(actual, expected);
}

TEST_P(QueryAggTest, GroupFixedLengthMultipleColumn) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    auto nullable = GetParam();
    //set up mvcc_node + project_node + agg_node
    // group by int16_field and int32_field
    // mvcc node
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};
    // project node
    auto int16_id = field_map_[int16_field];
    auto int32_id = field_map_[int32_field];
    auto int64_id = field_map_[int64_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{int16_id, int32_id, int64_id},
        std::vector<std::string>{int16_field, int32_field, int64_field},
        std::vector<DataType>{
            DataType::INT16, DataType::INT32, DataType::INT64},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};
    // agg node, group by int16, int32, sum(int64)
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT16, int16_field, int16_id));
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT32, int32_field, int32_id));
    std::string agg_name = "sum";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    auto agg_input = std::make_shared<expr::FieldAccessTypeExpr>(
        DataType::INT64, int64_field, int64_id);
    auto call = std::make_shared<const expr::CallExpr>(
        agg_name, std::vector<expr::TypedExprPtr>{agg_input}, nullptr);
    aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
    aggregates.back().rawInputTypes_.emplace_back(DataType::INT64);
    aggregates.back().resultType_ = GetAggResultType(agg_name, DataType::INT64);
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::vector<std::string>{"sum"},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 3);

    // Check all columns have the same size
    int size =
        retrieve_results->fields_data(0).scalars().int_data().data_size();
    EXPECT_EQ(retrieve_results->fields_data(1).scalars().int_data().data_size(),
              size);
    EXPECT_EQ(
        retrieve_results->fields_data(2).scalars().long_data().data_size(),
        size);

    if (nullable) {
        EXPECT_EQ(size, 6);
    } else {
        EXPECT_EQ(size, 5);
    }

    // Print values for debugging
    for (int j = 0; j < size; j++) {
        auto int16_val =
            retrieve_results->fields_data(0).scalars().int_data().data(j);
        auto int32_val =
            retrieve_results->fields_data(1).scalars().int_data().data(j);
        auto int64_val =
            retrieve_results->fields_data(2).scalars().long_data().data(j);
        std::cout << "int16_val:" << int16_val << " int32_val:" << int32_val
                  << " sum(int64):" << int64_val << std::endl;
    }
}

TEST_P(QueryAggTest, GroupVariableLengthMultipleColumn) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    auto nullable = GetParam();
    //set up mvcc_node + project_node + agg_node
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};
    // project node
    auto int8_id = field_map_[int8_field];
    auto str_id = field_map_[string_field];
    auto float_id = field_map_[float_field];
    auto double_id = field_map_[double_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{int8_id, str_id, float_id, double_id},
        std::vector<std::string>{
            int8_field, string_field, float_field, double_field},
        std::vector<DataType>{DataType::INT8,
                              DataType::VARCHAR,
                              DataType::FLOAT,
                              DataType::DOUBLE},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};
    // group by int8_field, str_field, sum(float), sum(double)
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT8, int8_field, int8_id));
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::VARCHAR, string_field, str_id));
    std::string agg_name = "sum";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    // agg1: sum(float)
    {
        auto agg_input = std::make_shared<expr::FieldAccessTypeExpr>(
            DataType::FLOAT, float_field, float_id);
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{agg_input}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().rawInputTypes_.emplace_back(DataType::FLOAT);
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::FLOAT);
    }
    // agg2: sum(double)
    {
        auto agg_input = std::make_shared<expr::FieldAccessTypeExpr>(
            DataType::DOUBLE, double_field, double_id);
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{agg_input}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().rawInputTypes_.emplace_back(DataType::DOUBLE);
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::DOUBLE);
    }
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::vector<std::string>{"sum", "sum"},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 4);

    // Check all columns have the same size
    int size =
        retrieve_results->fields_data(0).scalars().int_data().data_size();
    EXPECT_EQ(
        retrieve_results->fields_data(1).scalars().string_data().data_size(),
        size);
    EXPECT_EQ(
        retrieve_results->fields_data(2).scalars().double_data().data_size(),
        size);
    EXPECT_EQ(
        retrieve_results->fields_data(3).scalars().double_data().data_size(),
        size);

    if (nullable) {
        EXPECT_EQ(size, 10);
    } else {
        EXPECT_EQ(size, 5);
    }

    // Print values for debugging
    for (int j = 0; j < size; j++) {
        auto int8_val =
            retrieve_results->fields_data(0).scalars().int_data().data(j);
        auto str_val =
            retrieve_results->fields_data(1).scalars().string_data().data(j);
        auto float_sum =
            retrieve_results->fields_data(2).scalars().double_data().data(j);
        auto double_sum =
            retrieve_results->fields_data(3).scalars().double_data().data(j);
        std::cout << "int8_val:" << int8_val << " str_val:" << str_val
                  << " sum(float):" << float_sum
                  << " sum(double):" << double_sum << std::endl;
    }
}

TEST_P(QueryAggTest, CountAggTest) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    auto nullable = GetParam();
    //set up mvcc_node + project_node + agg_node
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};
    // project node
    auto int8_id = field_map_[int8_field];
    auto str_id = field_map_[string_field];
    auto double_id = field_map_[double_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{int8_id, str_id, double_id},
        std::vector<std::string>{int8_field, string_field, double_field},
        std::vector<DataType>{
            DataType::INT8, DataType::VARCHAR, DataType::DOUBLE},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};
    // group by int8_field, str_field, count(*), count(double)
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT8, int8_field, int8_id));
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::VARCHAR, string_field, str_id));
    std::string agg_name = "count";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    //  count(*)
    {
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::NONE);
    }
    // count(double)
    {
        auto agg_input = std::make_shared<expr::FieldAccessTypeExpr>(
            DataType::DOUBLE, double_field, double_id);
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{agg_input}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().rawInputTypes_.emplace_back(DataType::DOUBLE);
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::DOUBLE);
    }
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::vector<std::string>{agg_name, agg_name},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 4);

    // Check all columns have the same size
    int size =
        retrieve_results->fields_data(0).scalars().int_data().data_size();
    EXPECT_EQ(
        retrieve_results->fields_data(1).scalars().string_data().data_size(),
        size);
    EXPECT_EQ(
        retrieve_results->fields_data(2).scalars().long_data().data_size(),
        size);
    EXPECT_EQ(
        retrieve_results->fields_data(3).scalars().long_data().data_size(),
        size);

    if (nullable) {
        EXPECT_EQ(size, 10);
    } else {
        EXPECT_EQ(size, 5);
    }

    // Check the count values in column 2 (count(*))
    for (int j = 0; j < size; j++) {
        auto count_val =
            retrieve_results->fields_data(2).scalars().long_data().data(j);
        if (nullable) {
            // For nullable case, each count should be 1
            EXPECT_EQ(count_val, 1);
        } else {
            // For non-nullable case, each count should be 2
            EXPECT_EQ(count_val, 2);
        }
    }

    // Print values for debugging
    for (int j = 0; j < size; j++) {
        auto int8_val =
            retrieve_results->fields_data(0).scalars().int_data().data(j);
        auto str_val =
            retrieve_results->fields_data(1).scalars().string_data().data(j);
        auto count_star =
            retrieve_results->fields_data(2).scalars().long_data().data(j);
        auto count_double =
            retrieve_results->fields_data(3).scalars().long_data().data(j);
        std::cout << "int8_val:" << int8_val << " str_val:" << str_val
                  << " count(*):" << count_star
                  << " count(double):" << count_double << std::endl;
    }
}

TEST_P(QueryAggTest, GlobalCountAggTest) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    // MvccNode -> ProjectNode (empty fields) -> AggNode
    // ProjectNode is always created in production (PlanProto.cpp),
    // so tests should match that code path.
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};

    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{},
        std::vector<std::string>{},
        std::vector<DataType>{},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};

    std::string agg_name = "count";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    //  count(*)
    {
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::NONE);
    }
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{},
        std::vector<std::string>{agg_name},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 1);
    auto& field_data = retrieve_results->fields_data(0);
    ASSERT_EQ(field_data.scalars().long_data().data_size(), 1);
    auto actual_count = field_data.scalars().long_data().data(0);
    std::cout << "count:" << actual_count << std::endl;
    EXPECT_EQ(num_rows_, actual_count);
    // count(*) will always get all results' count no matter nullable or not
}

// Test count(*) when activeCount is zero
TEST_P(QueryAggTest, GlobalCountEmptyTest) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};

    // Add a FilterBitsNode with always-false expression (field IN empty set)
    // to filter out all rows
    auto str_id = field_map_[string_field];
    expr::ColumnInfo column_info(str_id, DataType::VARCHAR);
    auto always_false_expr = std::make_shared<expr::TermFilterExpr>(
        column_info, std::vector<proto::plan::GenericValue>{});
    PlanNodePtr filter_node = std::make_shared<milvus::plan::FilterBitsNode>(
        milvus::plan::GetNextPlanNodeId(), always_false_expr, sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{filter_node};

    // ProjectNode with empty field list to consume the filter bitmap,
    // matching the production code path (PlanProto.cpp always creates
    // ProjectNode when aggregation is present).
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{},
        std::vector<std::string>{},
        std::vector<DataType>{},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};

    std::string agg_name = "count";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    //  count(*)
    {
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::NONE);
    }
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{},
        std::vector<std::string>{agg_name},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 1);
    auto& field_data = retrieve_results->fields_data(0);
    ASSERT_EQ(field_data.scalars().long_data().data_size(), 1);
    auto actual_count = field_data.scalars().long_data().data(0);
    EXPECT_EQ(0, actual_count);
    // count(*) will get zero if no valid input into agg node
}

// Regression test for #47509: count(*) returns wrong result when queried
// together with count(nullable_field) in global aggregation (no GROUP BY).
// Before fix, populateTempVectors had a buggy special case that passed the
// nullable field column to count(*), making count(*) == count(field).
TEST_P(QueryAggTest, GlobalCountStarWithCountField) {
    auto nullable = GetParam();
    std::vector<milvus::plan::PlanNodePtr> sources;

    // MvccNode
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};

    // ProjectNode with double field (for count(double))
    auto double_id = field_map_[double_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{double_id},
        std::vector<std::string>{double_field},
        std::vector<DataType>{DataType::DOUBLE},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};

    // Global aggregation: count(*), count(double)
    std::string agg_name = "count";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    // count(*)
    {
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::NONE);
    }
    // count(double)
    {
        auto agg_input = std::make_shared<expr::FieldAccessTypeExpr>(
            DataType::DOUBLE, double_field, double_id);
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{agg_input}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().rawInputTypes_.emplace_back(DataType::DOUBLE);
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::DOUBLE);
    }

    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{},
        std::vector<std::string>{agg_name, agg_name},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 2);
    auto count_star =
        retrieve_results->fields_data(0).scalars().long_data().data(0);
    auto count_double =
        retrieve_results->fields_data(1).scalars().long_data().data(0);

    std::cout << "GlobalCountStarWithCountField: count(*)=" << count_star
              << " count(double)=" << count_double << " nullable=" << nullable
              << std::endl;

    // count(*) must equal total rows regardless of nullable
    EXPECT_EQ(count_star, num_rows_);

    if (nullable) {
        // count(nullable_field) should be less than count(*)
        EXPECT_LT(count_double, count_star);
        EXPECT_GT(count_double, 0);
    } else {
        EXPECT_EQ(count_double, num_rows_);
    }
}

// Test ProjectNode with empty field list: when only count(*) is requested,
// ProjectNode has no fields to project but must still correctly report the
// row count via resize(selected_count).
TEST_P(QueryAggTest, CountStarOnlyGlobalWithProjectNode) {
    std::vector<milvus::plan::PlanNodePtr> sources;

    // MvccNode
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};

    // Empty ProjectNode (no fields projected)
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{},
        std::vector<std::string>{},
        std::vector<DataType>{},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};

    // Global count(*)
    std::string agg_name = "count";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    {
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::NONE);
    }

    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{},
        std::vector<std::string>{agg_name},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 1);
    auto& field_data = retrieve_results->fields_data(0);
    ASSERT_EQ(field_data.scalars().long_data().data_size(), 1);
    auto actual_count = field_data.scalars().long_data().data(0);
    std::cout << "CountStarOnlyGlobalWithProjectNode: count=" << actual_count
              << std::endl;
    EXPECT_EQ(num_rows_, actual_count);
}

TEST_P(QueryAggTest, PercentileGlobalReturnsArrayColumn) {
    auto field_id = field_map_[int64_field];
    auto raw_data =
        DataGen(schema_, num_rows_, 42, 0, 2, 10, false, false, false);
    std::vector<int64_t> input_values(num_rows_);
    std::iota(input_values.begin(), input_values.end(), 0);
    SetInt64FieldData(raw_data, field_id, input_values);
    for (auto& field : *raw_data.raw_->mutable_fields_data()) {
        if (field.field_id() != field_id.get()) {
            continue;
        }
        field.clear_valid_data();
        auto* validity = field.mutable_scalars()->mutable_valid_data();
        validity->Clear();
        for (int row = 0; row < num_rows_; ++row) {
            validity->Add(!GetParam() || row != num_rows_ - 1);
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema_, raw_data);
    auto mvcc = std::make_shared<plan::MvccNode>(
        plan::GetNextPlanNodeId(), std::vector<plan::PlanNodePtr>{});
    auto project = std::make_shared<plan::ProjectNode>(
        plan::GetNextPlanNodeId(),
        std::vector<FieldId>{field_id},
        std::vector<std::string>{int64_field},
        std::vector<DataType>{DataType::INT64},
        std::vector<plan::PlanNodePtr>{mvcc});
    auto input = std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT64, int64_field, field_id);
    auto call = std::make_shared<const expr::CallExpr>(
        "percentile", std::vector<expr::TypedExprPtr>{input}, nullptr);
    plan::AggregationNode::Aggregate aggregate(call);
    aggregate.rawInputTypes_ = {DataType::INT64};
    aggregate.resultType_ = DataType::ARRAY;
    aggregate.resultElementType_ = DataType::INT64;
    auto node = std::make_shared<plan::AggregationNode>(
        plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{},
        std::vector<std::string>{"percentile"},
        std::vector<plan::AggregationNode::Aggregate>{aggregate},
        std::vector<plan::PlanNodePtr>{project});
    auto plan = createRetrievePlan(schema_, node, num_rows_);
    auto result = segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    ASSERT_EQ(result->fields_data_size(), 1);
    const auto& samples = result->fields_data(0);
    EXPECT_EQ(samples.type(), proto::schema::Array);
    EXPECT_EQ(samples.scalars().array_data().element_type(),
              proto::schema::Int64);
    ASSERT_EQ(samples.scalars().array_data().data_size(), 1);
    const auto& values = samples.scalars().array_data().data(0).long_data();
    int expected_count = GetParam() ? num_rows_ - 1 : num_rows_;
    ASSERT_EQ(values.data_size(), 3 + 2 * expected_count);
    EXPECT_EQ(values.data(0), expected_count);
    for (int index = 0; index < expected_count; ++index) {
        EXPECT_EQ(values.data(3 + 2 * index), index);
        EXPECT_EQ(values.data(4 + 2 * index), 1);
    }
}

TEST_P(QueryAggTest, PercentilePlanMarksPayloadQuotaScope) {
    auto field_id = field_map_[int64_field];
    proto::plan::PlanNode percentile_plan_node;
    auto* percentile_query = percentile_plan_node.mutable_query();
    percentile_query->set_limit(num_rows_);
    auto* percentile = percentile_query->add_aggregates();
    percentile->set_op(proto::plan::percentile);
    percentile->set_field_id(field_id.get());
    percentile->set_input_type(proto::schema::Int64);
    auto percentile_plan =
        milvus::query::ProtoParser(schema_).CreateRetrievePlan(
            percentile_plan_node);
    EXPECT_TRUE(percentile_plan->plan_node_->has_percentile_);

    proto::plan::PlanNode sum_plan_node;
    auto* sum_query = sum_plan_node.mutable_query();
    sum_query->set_limit(num_rows_);
    auto* sum = sum_query->add_aggregates();
    sum->set_op(proto::plan::sum);
    sum->set_field_id(field_id.get());
    auto sum_plan =
        milvus::query::ProtoParser(schema_).CreateRetrievePlan(sum_plan_node);
    EXPECT_FALSE(sum_plan->plan_node_->has_percentile_);
}

TEST_P(QueryAggTest, PercentileCandidateScanDropsEmptyGroups) {
    const bool nullable = GetParam();
    auto group_id = field_map_[int64_field];
    auto value_id = field_map_[int32_field];
    auto raw_data =
        DataGen(schema_, num_rows_, 42, 0, 2, 10, false, false, false);
    SetInt64FieldData(raw_data, group_id, {1, 2, 3, 4, 1, 2, 3, 4, 5, 6});
    for (auto& field : *raw_data.raw_->mutable_fields_data()) {
        if (nullable && field.field_id() == group_id.get()) {
            auto* validity = field.mutable_scalars()->mutable_valid_data();
            validity->Clear();
            for (int row = 0; row < num_rows_; ++row) {
                validity->Add(true);
            }
        }
    }
    std::vector<bool> validity;
    if (nullable) {
        validity = {
            true, true, false, true, true, true, false, true, true, true};
    }
    SetInt32FieldData(
        raw_data, value_id, {10, 20, 30, 40, 10, 20, 30, 40, 50, 60}, validity);
    auto segment = CreateSealedWithFieldDataLoaded(schema_, raw_data);
    auto mvcc = std::make_shared<plan::MvccNode>(
        plan::GetNextPlanNodeId(), std::vector<plan::PlanNodePtr>{});
    auto project = std::make_shared<plan::ProjectNode>(
        plan::GetNextPlanNodeId(),
        std::vector<FieldId>{value_id, group_id},
        std::vector<std::string>{int32_field, int64_field},
        std::vector<DataType>{DataType::INT32, DataType::INT64},
        std::vector<plan::PlanNodePtr>{mvcc});
    auto value = std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT32, int32_field, value_id);
    auto group = std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT64, int64_field, group_id);

    auto candidate_aggregate = [&](int64_t target_group, int32_t target_value) {
        auto scan = std::make_shared<proto::plan::PercentileScan>();
        auto* target = scan->add_targets();
        target->set_group_key(PercentileInt64GroupKey(target_group));
        target->add_edges(target_value);
        auto call = std::make_shared<const expr::CallExpr>(
            "percentile",
            std::vector<expr::TypedExprPtr>{value, group},
            nullptr);
        plan::AggregationNode::Aggregate aggregate(call);
        aggregate.rawInputTypes_ = {DataType::INT32};
        aggregate.resultType_ = DataType::ARRAY;
        aggregate.resultElementType_ = DataType::INT64;
        aggregate.percentile_ = std::move(scan);
        return aggregate;
    };

    std::vector<plan::AggregationNode::Aggregate> aggregates;
    // Group 1 has only endpoint counts in the first slot. Group 2 has them
    // in the second slot. Group 3 contributes only in the non-nullable case.
    aggregates.emplace_back(candidate_aggregate(1, 10));
    aggregates.emplace_back(candidate_aggregate(2, 20));
    aggregates.emplace_back(candidate_aggregate(3, 30));
    auto aggregation = std::make_shared<plan::AggregationNode>(
        plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{group},
        std::vector<std::string>{"first", "second", "third"},
        std::move(aggregates),
        std::vector<plan::PlanNodePtr>{project});
    auto plan = createRetrievePlan(schema_, aggregation, num_rows_);
    auto result = segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_EQ(result->fields_data_size(), 4);
    const auto& groups = result->fields_data(0).scalars().long_data().data();
    ASSERT_EQ(groups.size(), nullable ? 2 : 3);
    std::map<int64_t, int> group_rows;
    for (int row = 0; row < groups.size(); ++row) {
        group_rows[groups.Get(row)] = row;
    }
    ASSERT_TRUE(group_rows.contains(1));
    ASSERT_TRUE(group_rows.contains(2));
    const auto& first = result->fields_data(1).scalars().array_data();
    const auto& second = result->fields_data(2).scalars().array_data();
    const auto& third = result->fields_data(3).scalars().array_data();
    EXPECT_FALSE(first.data(group_rows.at(1)).long_data().data().empty());
    EXPECT_TRUE(second.data(group_rows.at(1)).long_data().data().empty());
    EXPECT_FALSE(second.data(group_rows.at(2)).long_data().data().empty());
    EXPECT_TRUE(first.data(group_rows.at(2)).long_data().data().empty());
    EXPECT_TRUE(third.data(group_rows.at(1)).long_data().data().empty());
    EXPECT_TRUE(third.data(group_rows.at(2)).long_data().data().empty());
    if (!nullable) {
        ASSERT_TRUE(group_rows.contains(3));
        const auto& record = third.data(group_rows.at(3)).long_data().data();
        EXPECT_EQ(std::vector<int64_t>(record.begin(), record.end()),
                  (std::vector<int64_t>{1, 0, 2, 0}));
    }

    // A shard without any targeted group must still return a typed zero-row
    // result. The distributed reducer can then merge it with another shard
    // that did produce the selected group.
    std::vector<plan::AggregationNode::Aggregate> no_match_aggregates;
    no_match_aggregates.emplace_back(candidate_aggregate(99, 99));
    auto no_match_aggregation = std::make_shared<plan::AggregationNode>(
        plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{group},
        std::vector<std::string>{"no_match"},
        std::move(no_match_aggregates),
        std::vector<plan::PlanNodePtr>{project});
    auto no_match_plan =
        createRetrievePlan(schema_, no_match_aggregation, num_rows_);
    auto no_match_result = segment->Retrieve(nullptr,
                                             no_match_plan.get(),
                                             MAX_TIMESTAMP,
                                             DEFAULT_MAX_OUTPUT_SIZE,
                                             false);
    ASSERT_EQ(no_match_result->fields_data_size(), 2);
    EXPECT_TRUE(
        no_match_result->fields_data(0).scalars().long_data().data().empty());
    EXPECT_TRUE(
        no_match_result->fields_data(1).scalars().array_data().data().empty());
}

TEST_P(QueryAggTest, PercentileGroupedTopKKeepsWholeArrayCell) {
    auto field_id = field_map_[int64_field];
    auto raw_data =
        DataGen(schema_, num_rows_, 42, 0, 2, 10, false, false, false);
    SetInt64FieldData(raw_data, field_id, {3, 1, 3, 2, 1, 2, 4, 4, 5, 5});
    if (GetParam()) {
        for (auto& field : *raw_data.raw_->mutable_fields_data()) {
            if (field.field_id() != field_id.get()) {
                continue;
            }
            auto* validity = field.mutable_scalars()->mutable_valid_data();
            validity->Clear();
            for (int row = 0; row < num_rows_; ++row) {
                validity->Add(true);
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema_, raw_data);
    auto mvcc = std::make_shared<plan::MvccNode>(
        plan::GetNextPlanNodeId(), std::vector<plan::PlanNodePtr>{});
    auto project = std::make_shared<plan::ProjectNode>(
        plan::GetNextPlanNodeId(),
        std::vector<FieldId>{field_id},
        std::vector<std::string>{int64_field},
        std::vector<DataType>{DataType::INT64},
        std::vector<plan::PlanNodePtr>{mvcc});
    auto input = std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT64, int64_field, field_id);
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    auto add_aggregate = [&](const std::string& name,
                             DataType result_type,
                             DataType element_type) {
        auto call = std::make_shared<const expr::CallExpr>(
            name, std::vector<expr::TypedExprPtr>{input}, nullptr);
        aggregates.emplace_back(call);
        aggregates.back().rawInputTypes_ = {DataType::INT64};
        aggregates.back().resultType_ = result_type;
        aggregates.back().resultElementType_ = element_type;
    };
    add_aggregate("sum", DataType::INT64, DataType::NONE);
    add_aggregate("percentile", DataType::ARRAY, DataType::INT64);
    auto aggregation = std::make_shared<plan::AggregationNode>(
        plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{input},
        std::vector<std::string>{"sum", "percentile"},
        std::move(aggregates),
        std::vector<plan::PlanNodePtr>{project});
    auto order = std::make_shared<plan::OrderByNode>(
        plan::GetNextPlanNodeId(),
        std::vector<expr::FieldAccessTypeExprPtr>{input},
        std::vector<plan::SortOrder>{plan::SortOrder(true, true)},
        2,
        std::vector<plan::PlanNodePtr>{aggregation});
    auto plan = createRetrievePlan(schema_, order, num_rows_);
    auto result = segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_EQ(result->fields_data_size(), 3);
    const auto& groups = result->fields_data(0).scalars().long_data().data();
    const auto& sums = result->fields_data(1).scalars().long_data().data();
    const auto& samples = result->fields_data(2).scalars().array_data();
    ASSERT_EQ(groups.size(), 2);
    ASSERT_EQ(sums.size(), 2);
    ASSERT_EQ(samples.data_size(), 2);
    EXPECT_EQ(samples.element_type(), proto::schema::Int64);
    for (int row = 0; row < 2; ++row) {
        EXPECT_EQ(groups.Get(row), row + 1);
        EXPECT_EQ(sums.Get(row), 2 * (row + 1));
        const auto& values = samples.data(row).long_data().data();
        ASSERT_EQ(values.size(), 7);
        EXPECT_EQ(values.Get(0), 2);
        EXPECT_EQ(values.Get(3), row + 1);
        EXPECT_EQ(values.Get(5), row + 1);
    }
}

TEST(QueryAggElementLevel, CountStarUsesMatchingElements) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    auto array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);

    auto segment = CreateElementLevelQuerySegment(schema, pk_fid, array_fid);

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_limit(100);
    AddPositiveElementFilter(query, array_fid);

    auto* aggregate = query->add_aggregates();
    aggregate->set_op(proto::plan::count);
    aggregate->set_field_id(0);

    auto parser = milvus::query::ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);
    auto retrieve_results = segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 1);
    const auto& count_data = retrieve_results->fields_data(0);
    ASSERT_EQ(count_data.scalars().long_data().data_size(), 1);
    EXPECT_EQ(count_data.scalars().long_data().data(0), 5);
}

TEST(QueryAggElementLevel, GroupByPkCountStarUsesLogicalRows) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField(
        "structA[array_vec]", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    auto array_fid = schema->AddDebugArrayField(
        "structA[price_array]", DataType::INT32, false);
    auto pk_fid = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk_fid);

    auto segment = CreateElementLevelQuerySegment(schema, pk_fid, array_fid);

    proto::plan::PlanNode plan_node;
    auto* query = plan_node.mutable_query();
    query->set_limit(100);
    query->add_group_by_field_ids(pk_fid.get());
    AddPositiveElementFilter(query, array_fid);

    auto* aggregate = query->add_aggregates();
    aggregate->set_op(proto::plan::count);
    aggregate->set_field_id(0);

    auto parser = milvus::query::ProtoParser(schema);
    auto plan = parser.CreateRetrievePlan(plan_node);
    auto retrieve_results = segment->Retrieve(
        nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);

    ASSERT_EQ(retrieve_results->fields_data_size(), 2);

    const auto& pk_data =
        retrieve_results->fields_data(0).scalars().long_data().data();
    const auto& count_data =
        retrieve_results->fields_data(1).scalars().long_data().data();
    ASSERT_EQ(pk_data.size(), 3);
    ASSERT_EQ(count_data.size(), 3);

    std::map<int64_t, int64_t> counts_by_pk;
    for (int i = 0; i < pk_data.size(); i++) {
        counts_by_pk[pk_data.Get(i)] = count_data.Get(i);
    }
    EXPECT_EQ(counts_by_pk.at(10), 2);
    EXPECT_EQ(counts_by_pk.at(20), 1);
    EXPECT_EQ(counts_by_pk.at(30), 2);
}

TEST(QueryAggElementLevel, FilteredExtremaUseOnlyMatchingElements) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField(
        "structA[vector]", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    const auto score =
        schema->AddDebugArrayField("structA[score]", DataType::FLOAT, false);
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);

    auto data = DataGen(schema, 4, 42, 0, 1, 3);
    SetInt64FieldData(data, pk, {8, 4, 3, 1});
    const std::vector<std::vector<float>> rows{
        {0.25f, 0.75f, 1}, {0, 0.5f, 1}, {0.5f, 0.75f, 0}, {0, 1, 1}};
    for (auto& field : *data.raw_->mutable_fields_data()) {
        if (field.field_id() == score.get()) {
            auto* values =
                field.mutable_scalars()->mutable_array_data()->mutable_data();
            values->Clear();
            for (const auto& row : rows) {
                values->Add()->mutable_float_data()->mutable_data()->Add(
                    row.begin(), row.end());
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);

    proto::plan::PlanNode request;
    auto* query = request.mutable_query();
    query->add_group_by_field_ids(pk.get());
    auto* filter = query->mutable_predicates()->mutable_element_filter_expr();
    filter->set_struct_name("structA");
    auto* bounds = filter->mutable_element_expr()->mutable_binary_range_expr();
    auto* column = bounds->mutable_column_info();
    column->set_field_id(score.get());
    column->set_data_type(proto::schema::Float);
    column->set_element_type(proto::schema::Float);
    column->set_is_element_level(true);
    bounds->mutable_lower_value()->set_float_val(0.25);
    bounds->mutable_upper_value()->set_float_val(0.75);
    bounds->set_lower_inclusive(true);
    bounds->set_upper_inclusive(false);
    auto* aggregate = query->add_aggregates();
    aggregate->set_field_id(score.get());
    auto parser = milvus::query::ProtoParser(schema);
    for (auto op : {proto::plan::max, proto::plan::min}) {
        aggregate->set_op(op);
        auto plan = parser.CreateRetrievePlan(request);
        const auto& root = plan->plan_node_->plannodes_;
        ASSERT_EQ(root->sources().size(), 1);
        auto project =
            std::dynamic_pointer_cast<const milvus::plan::ProjectNode>(
                root->sources()[0]);
        ASSERT_TRUE(project);
        EXPECT_TRUE(project->GetFilteredAggregation().has_value());
        auto out = segment->Retrieve(
            nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
        ASSERT_EQ(out->fields_data_size(), 2);
        const auto& ids = out->fields_data(0).scalars().long_data().data();
        const auto& values = out->fields_data(1).scalars().float_data().data();
        ASSERT_EQ(ids.size(), 3);
        ASSERT_EQ(ids.size(), values.size());
        std::map<int64_t, float> actual;
        for (int i = 0; i < ids.size(); ++i) {
            actual.emplace(ids.Get(i), values.Get(i));
        }
        std::map<int64_t, float> expected{{3, 0.5f}, {4, 0.5f}, {8, 0.25f}};
        EXPECT_EQ(actual, expected);
    }
}

TEST(QueryAggElementLevel, FilteredAggregatesShareTheParentGroup) {
    auto schema = std::make_shared<Schema>();
    const auto score =
        schema->AddDebugArrayField("items[score]", DataType::DOUBLE, false);
    auto camera = schema->AddDebugField("camera", DataType::INT64);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto data = DataGen(schema, 4, 42, 0, 1, 3);
    SetInt64FieldData(data, pk, {0, 1, 2, 3});
    SetInt64FieldData(data, camera, {7, 7, 8, 9});
    for (auto& field : *data.raw_->mutable_fields_data()) {
        if (field.field_id() != score.get()) {
            continue;
        }
        auto* arrays = field.mutable_scalars()->mutable_array_data();
        arrays->clear_data();
        // Summing the second parent before merging would lose the unit.
        for (const auto& row :
             std::vector<std::vector<double>>{{1e20, -1e30, -1e30},
                                              {-1e20, 1, -1e30},
                                              {2, 3, 4},
                                              {-1e30, -1e30, -1e30}}) {
            arrays->add_data()->mutable_double_data()->mutable_data()->Add(
                row.begin(), row.end());
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    proto::plan::PlanNode request;
    auto* query = request.mutable_query();
    query->set_limit(-1);
    query->add_group_by_field_ids(camera.get());
    auto* filter = query->mutable_predicates()->mutable_element_filter_expr();
    filter->set_struct_name("items");
    auto* bound = filter->mutable_element_expr()->mutable_unary_range_expr();
    auto* col = bound->mutable_column_info();
    col->set_field_id(score.get());
    col->set_data_type(proto::schema::Double);
    col->set_element_type(proto::schema::Double);
    col->set_is_element_level(true);
    bound->set_op(proto::plan::GreaterThan);
    bound->mutable_value()->set_float_val(-1e30);

    const auto retrieve = [&](bool fused = true) {
        auto input = request;
        if (!fused) {
            // P OR P has identical semantics and deliberately keeps the bitmap.
            auto* expr = input.mutable_query()
                             ->mutable_predicates()
                             ->mutable_element_filter_expr()
                             ->mutable_element_expr();
            auto* both = expr->mutable_binary_expr();
            both->set_op(proto::plan::BinaryExpr::LogicalOr);
            both->mutable_left()->mutable_unary_range_expr()->CopyFrom(*bound);
            both->mutable_right()->mutable_unary_range_expr()->CopyFrom(*bound);
        }
        auto plan =
            milvus::query::ProtoParser(schema).CreateRetrievePlan(input);
        auto project =
            std::dynamic_pointer_cast<const milvus::plan::ProjectNode>(
                plan->plan_node_->plannodes_->sources().at(0));
        EXPECT_EQ(project && project->GetFilteredAggregation(), fused);
        return segment->Retrieve(
            nullptr, plan.get(), MAX_TIMESTAMP, DEFAULT_MAX_OUTPUT_SIZE, false);
    };
    auto* star = query->add_aggregates();
    star->set_op(proto::plan::count);
    star->set_field_id(0);
    auto counted = retrieve();
    ASSERT_EQ(counted->fields_data_size(), 2);
    const auto& counts = counted->fields_data(1).scalars().long_data();
    ASSERT_EQ(counts.data_size(), 2);
    EXPECT_EQ(counts.data(0), 3);
    EXPECT_EQ(counts.data(1), 3);

    // AVG uses the final SUM and COUNT across all parents.
    for (auto op : {proto::plan::sum,
                    proto::plan::count,
                    proto::plan::min,
                    proto::plan::max}) {
        auto* agg = query->add_aggregates();
        agg->set_field_id(score.get());
        agg->set_op(op);
    }
    auto out = retrieve();
    ASSERT_EQ(out->fields_data_size(), 6);
    const auto& keys = out->fields_data(0).scalars().long_data();
    ASSERT_EQ(keys.data_size(), 2);
    for (int i = 0; i < keys.data_size(); ++i) {
        ASSERT_TRUE(keys.data(i) == 7 || keys.data(i) == 8);
        const bool first = keys.data(i) == 7;
        EXPECT_EQ(out->fields_data(1).scalars().long_data().data(i), 3);
        EXPECT_EQ(out->fields_data(2).scalars().double_data().data(i),
                  first ? 1 : 9);
        EXPECT_EQ(out->fields_data(3).scalars().long_data().data(i), 3);
        EXPECT_EQ(out->fields_data(4).scalars().double_data().data(i),
                  first ? -1e20 : 2);
        EXPECT_EQ(out->fields_data(5).scalars().double_data().data(i),
                  first ? 1e20 : 4);
    }
    query->clear_group_by_field_ids();
    auto global = retrieve();
    ASSERT_EQ(global->fields_data_size(), 5);
    auto baseline = retrieve(false);
    ASSERT_EQ(baseline->fields_data_size(), global->fields_data_size());
    for (int i = 0; i < global->fields_data_size(); ++i) {
        EXPECT_EQ(global->fields_data(i).SerializeAsString(),
                  baseline->fields_data(i).SerializeAsString());
    }
    EXPECT_EQ(global->fields_data(0).scalars().long_data().data(0), 6);
    EXPECT_EQ(global->fields_data(1).scalars().double_data().data(0), 10);
    EXPECT_EQ(global->fields_data(2).scalars().long_data().data(0), 6);
    query->clear_aggregates();
    query->add_aggregates()->set_op(proto::plan::count);
    bound->set_op(proto::plan::LessEqual);
    bound->mutable_value()->set_float_val(-1e30);
    auto only_count = retrieve();
    ASSERT_EQ(only_count->fields_data_size(), 1);
    EXPECT_EQ(only_count->fields_data(0).scalars().long_data().data(0), 6);
    bound->set_op(proto::plan::LessThan);
    auto empty = retrieve();
    ASSERT_EQ(empty->fields_data_size(), 1);
    EXPECT_EQ(empty->fields_data(0).scalars().long_data().data(0), 0);
}

TEST(QueryAggElementLevel, FuseOnlyCompletePredicatesOnTheAggregateField) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugVectorArrayField(
        "structA[vector]", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
    const auto score =
        schema->AddDebugArrayField("structA[score]", DataType::FLOAT, false);
    const auto weight =
        schema->AddDebugArrayField("structA[weight]", DataType::FLOAT, false);
    const auto pk = schema->AddDebugField("id", DataType::INT64);
    schema->set_primary_field_id(pk);
    proto::plan::PlanNode request;
    auto* query = request.mutable_query();
    query->add_group_by_field_ids(pk.get());
    auto* aggregate = query->add_aggregates();
    aggregate->set_field_id(score.get());
    aggregate->set_op(proto::plan::max);
    auto* filter = query->mutable_predicates()->mutable_element_filter_expr();
    filter->set_struct_name("structA");
    auto* both = filter->mutable_element_expr()->mutable_binary_expr();
    both->set_op(proto::plan::BinaryExpr::LogicalAnd);
    auto* high = both->mutable_left()->mutable_unary_range_expr();
    auto* low = both->mutable_right()->mutable_unary_range_expr();
    for (auto* bound : {low, high}) {
        auto* column = bound->mutable_column_info();
        column->set_field_id(score.get());
        column->set_data_type(proto::schema::Float);
        column->set_element_type(proto::schema::Float);
        column->set_is_element_level(true);
    }
    high->set_op(proto::plan::LessThan);
    high->mutable_value()->set_float_val(0.75);
    low->set_op(proto::plan::GreaterEqual);
    low->mutable_value()->set_float_val(0.25);
    auto check = [&](bool fused) {
        auto plan =
            milvus::query::ProtoParser(schema).CreateRetrievePlan(request);
        const auto& root = plan->plan_node_->plannodes_;
        ASSERT_EQ(root->sources().size(), 1);
        auto project =
            std::dynamic_pointer_cast<const milvus::plan::ProjectNode>(
                root->sources()[0]);
        ASSERT_TRUE(project);
        EXPECT_EQ(project->GetFilteredAggregation().has_value(), fused);
        ASSERT_EQ(project->sources().size(), 1);
        const auto* bitmap =
            dynamic_cast<const milvus::plan::ElementFilterBitsNode*>(
                project->sources()[0].get());
        EXPECT_EQ(bitmap == nullptr, fused);
    };
    check(true);
    both->set_op(proto::plan::BinaryExpr::LogicalOr);
    check(false);
    both->set_op(proto::plan::BinaryExpr::LogicalAnd);
    low->mutable_column_info()->set_field_id(weight.get());
    check(false);
    low->mutable_column_info()->set_field_id(score.get());
    low->set_op(proto::plan::LessEqual);
    check(false);
    low->set_op(proto::plan::GreaterEqual);
    auto* other = query->add_aggregates();
    other->set_op(proto::plan::sum);
    other->set_field_id(weight.get());
    check(false);
    other->set_field_id(score.get());
    check(true);
    query->add_group_by_field_ids(weight.get());
    check(false);
}

// Test aggregation through segment->Retrieve() API to cover
// fillDataArrayFromColumnVector and bitmap unpacking logic
TEST_P(QueryAggTest, RetrieveAggregationWithValidityBitmap) {
    auto nullable = GetParam();

    // Build aggregation plan: MvccNode -> ProjectNode -> AggNode
    // Group by int64 field using existing segment_
    std::vector<milvus::plan::PlanNodePtr> sources;
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};

    // Project node with int64 field
    auto int64_id = field_map_[int64_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{int64_id},
        std::vector<std::string>{int64_field},
        std::vector<DataType>{DataType::INT64},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};

    // Aggregation node: group by int64
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT64, int64_field, int64_id));
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::vector<std::string>{},
        std::vector<plan::AggregationNode::Aggregate>{},
        sources);

    // Call segment_->Retrieve() which goes through ExecPlanNodeVisitor
    // and fillDataArrayFromColumnVector with bitmap unpacking
    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    // Verify results
    ASSERT_EQ(retrieve_results->fields_data_size(), 1);
    auto& field_data = retrieve_results->fields_data(0);

    // Check that valid_data is properly populated for nullable fields
    const auto& valid_data = GetFieldDataRowValidData(field_data);
    auto valid_data_size = valid_data.size();
    auto data_size = field_data.scalars().long_data().data_size();

    if (nullable) {
        ASSERT_GT(valid_data_size, 0)
            << "valid_data should be populated for nullable field";

        // Count valid and invalid entries
        int valid_count = 0;
        for (int i = 0; i < valid_data_size; i++) {
            if (valid_data[i]) {
                valid_count++;
            }
        }
        // With nullable fields, we expect some null values
        EXPECT_GT(valid_count, 0) << "Should have some valid values";
        // Note: The exact count depends on DataGen's null pattern
    } else {
        // Without nullable fields, valid_data may be empty (all valid)
        // or all entries should be true if populated
        if (valid_data_size > 0) {
            for (int i = 0; i < valid_data_size; i++) {
                EXPECT_TRUE(valid_data[i])
                    << "All values should be valid for non-nullable field";
            }
        }
    }

    // Verify the data values are present
    ASSERT_TRUE(field_data.has_scalars());
    EXPECT_GT(data_size, 0) << "Should have result data";
}

// ============================================================
// Direct unit tests for CountAggregate optimized paths
// ============================================================

// Helper: allocate a group row buffer with int64_t accumulator at given offset.
// Layout: [nullByte(1)] [padding(7)] [int64_t accumulator]
// Total 16 bytes, accumulator at offset 8 (8-byte aligned).
struct CountAggTestHelper {
    static constexpr int32_t kAccOffset = 8;
    static constexpr int32_t kNullByte = 0;
    static constexpr uint8_t kNullMask = 1;
    static constexpr int32_t kRowSizeOffset = 0;
    static constexpr size_t kRowSize = 16;

    static void
    setupAggregate(milvus::exec::CountAggregate& agg) {
        agg.setOffsets(kAccOffset, kNullByte, kNullMask, kRowSizeOffset);
    }

    static std::vector<char>
    makeGroupRow() {
        return std::vector<char>(kRowSize, 0);
    }

    static int64_t
    getCount(const std::vector<char>& row) {
        return *reinterpret_cast<const int64_t*>(row.data() + kAccOffset);
    }
};

// addSingleGroupRawInput: all valid (nullCount == 0)
TEST(CountAggregateTest, SingleGroupAllValid) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto row = CountAggTestHelper::makeGroupRow();
    char* group = row.data();
    const std::vector<milvus::vector_size_t> indices = {0};
    agg.initializeNewGroups(&group, indices);

    // 100 rows, all valid
    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 100);
    std::vector<milvus::VectorPtr> input = {col};
    agg.addSingleGroupRawInput(group, 100, input);

    EXPECT_EQ(CountAggTestHelper::getCount(row), 100);
}

// addSingleGroupRawInput: all null
TEST(CountAggregateTest, SingleGroupAllNull) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto row = CountAggTestHelper::makeGroupRow();
    char* group = row.data();
    const std::vector<milvus::vector_size_t> indices = {0};
    agg.initializeNewGroups(&group, indices);

    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 100);
    for (size_t i = 0; i < 100; i++) {
        col->nullAt(i);
    }
    std::vector<milvus::VectorPtr> input = {col};
    agg.addSingleGroupRawInput(group, 100, input);

    EXPECT_EQ(CountAggTestHelper::getCount(row), 0);
}

// addSingleGroupRawInput: mixed nulls
TEST(CountAggregateTest, SingleGroupMixedNulls) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto row = CountAggTestHelper::makeGroupRow();
    char* group = row.data();
    const std::vector<milvus::vector_size_t> indices = {0};
    agg.initializeNewGroups(&group, indices);

    // 100 rows, even indices are null
    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 100);
    for (size_t i = 0; i < 100; i += 2) {
        col->nullAt(i);
    }
    std::vector<milvus::VectorPtr> input = {col};
    agg.addSingleGroupRawInput(group, 100, input);

    EXPECT_EQ(CountAggTestHelper::getCount(row), 50);
}

// addSingleGroupRawInput: single row valid
TEST(CountAggregateTest, SingleGroupSingleRow) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto row = CountAggTestHelper::makeGroupRow();
    char* group = row.data();
    const std::vector<milvus::vector_size_t> indices = {0};
    agg.initializeNewGroups(&group, indices);

    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 1);
    std::vector<milvus::VectorPtr> input = {col};
    agg.addSingleGroupRawInput(group, 1, input);

    EXPECT_EQ(CountAggTestHelper::getCount(row), 1);
}

// addSingleGroupRawInput: non-64-multiple size (e.g., 65 rows)
TEST(CountAggregateTest, SingleGroupNon64Multiple) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto row = CountAggTestHelper::makeGroupRow();
    char* group = row.data();
    const std::vector<milvus::vector_size_t> indices = {0};
    agg.initializeNewGroups(&group, indices);

    // 65 rows, last row is null
    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 65);
    col->nullAt(64);
    std::vector<milvus::VectorPtr> input = {col};
    agg.addSingleGroupRawInput(group, 65, input);

    EXPECT_EQ(CountAggTestHelper::getCount(row), 64);
}

// addRawInput (GROUP BY): all valid, multiple groups
TEST(CountAggregateTest, GroupByAllValid) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    // 3 groups
    auto g0 = CountAggTestHelper::makeGroupRow();
    auto g1 = CountAggTestHelper::makeGroupRow();
    auto g2 = CountAggTestHelper::makeGroupRow();
    std::vector<char*> groups_vec = {
        g0.data(), g1.data(), g2.data(), g0.data(), g1.data(), g2.data()};
    char** groups = groups_vec.data();

    const std::vector<milvus::vector_size_t> indices = {0, 1, 2};
    char* init_groups[] = {g0.data(), g1.data(), g2.data()};
    agg.initializeNewGroups(init_groups, indices);

    // 6 rows, all valid, round-robin across 3 groups
    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 6);
    std::vector<milvus::VectorPtr> input = {col};
    agg.addRawInput(groups, 6, input);

    EXPECT_EQ(CountAggTestHelper::getCount(g0), 2);
    EXPECT_EQ(CountAggTestHelper::getCount(g1), 2);
    EXPECT_EQ(CountAggTestHelper::getCount(g2), 2);
}

// addRawInput (GROUP BY): mixed nulls with multiple groups
TEST(CountAggregateTest, GroupByMixedNulls) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto g0 = CountAggTestHelper::makeGroupRow();
    auto g1 = CountAggTestHelper::makeGroupRow();
    // rows: [g0, g1, g0, g1, g0, g1]
    // nulls: row 1 and 4 are null
    std::vector<char*> groups_vec = {
        g0.data(), g1.data(), g0.data(), g1.data(), g0.data(), g1.data()};
    char** groups = groups_vec.data();

    const std::vector<milvus::vector_size_t> indices = {0, 1};
    char* init_groups[] = {g0.data(), g1.data()};
    agg.initializeNewGroups(init_groups, indices);

    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 6);
    col->nullAt(1);  // g1 row null
    col->nullAt(4);  // g0 row null
    std::vector<milvus::VectorPtr> input = {col};
    agg.addRawInput(groups, 6, input);

    // g0: rows 0,2,4 -> row 4 null -> count 2
    // g1: rows 1,3,5 -> row 1 null -> count 2
    EXPECT_EQ(CountAggTestHelper::getCount(g0), 2);
    EXPECT_EQ(CountAggTestHelper::getCount(g1), 2);
}

// addRawInput (GROUP BY): all null
TEST(CountAggregateTest, GroupByAllNull) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto g0 = CountAggTestHelper::makeGroupRow();
    std::vector<char*> groups_vec = {g0.data(), g0.data(), g0.data()};
    char** groups = groups_vec.data();

    const std::vector<milvus::vector_size_t> indices = {0};
    char* init_groups[] = {g0.data()};
    agg.initializeNewGroups(init_groups, indices);

    auto col =
        std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64, 3);
    col->nullAt(0);
    col->nullAt(1);
    col->nullAt(2);
    std::vector<milvus::VectorPtr> input = {col};
    agg.addRawInput(groups, 3, input);

    EXPECT_EQ(CountAggTestHelper::getCount(g0), 0);
}

// addRawInput (GROUP BY): non-64-multiple size with mixed nulls
TEST(CountAggregateTest, GroupByNon64Multiple) {
    milvus::exec::CountAggregate agg;
    CountAggTestHelper::setupAggregate(agg);

    auto g0 = CountAggTestHelper::makeGroupRow();
    const std::vector<milvus::vector_size_t> indices = {0};
    char* init_groups[] = {g0.data()};
    agg.initializeNewGroups(init_groups, indices);

    // 65 rows all in one group, row 63 and 64 are null
    const int numRows = 65;
    std::vector<char*> groups_vec(numRows, g0.data());
    char** groups = groups_vec.data();

    auto col = std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64,
                                                      numRows);
    col->nullAt(63);
    col->nullAt(64);
    std::vector<milvus::VectorPtr> input = {col};
    agg.addRawInput(groups, numRows, input);

    EXPECT_EQ(CountAggTestHelper::getCount(g0), 63);
}

// Contract test: nullCount()-based path matches ValidAt() semantics
TEST(CountAggregateTest, NullCountMatchesValidAt) {
    // Verify that size() - nullCount() equals the number of ValidAt()==true
    for (int size : {1, 7, 63, 64, 65, 127, 128, 129, 200}) {
        auto col = std::make_shared<milvus::ColumnVector>(
            milvus::DataType::INT64, size);
        // null every 3rd element
        for (int i = 0; i < size; i += 3) {
            col->nullAt(i);
        }
        int64_t validAtCount = 0;
        for (int i = 0; i < size; i++) {
            if (col->ValidAt(i))
                validAtCount++;
        }
        EXPECT_EQ(col->size() - static_cast<int64_t>(col->nullCount()),
                  validAtCount)
            << "Mismatch at size=" << size;
    }
}

// Regression test for #47316: GROUP BY aggregation with empty result set
// When filter matches zero rows, outputRowCount() must handle null lookup_
// and setupRetrieveResult must return empty field_data arrays with correct schema.
TEST_P(QueryAggTest, GroupByEmptyResultSet) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};

    // FilterBitsNode with always-false expression to filter out all rows
    auto str_id = field_map_[string_field];
    expr::ColumnInfo column_info(str_id, DataType::VARCHAR);
    auto always_false_expr = std::make_shared<expr::TermFilterExpr>(
        column_info, std::vector<proto::plan::GenericValue>{});
    PlanNodePtr filter_node = std::make_shared<milvus::plan::FilterBitsNode>(
        milvus::plan::GetNextPlanNodeId(), always_false_expr, sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{filter_node};

    // ProjectNode with the grouping key field
    auto int16_id = field_map_[int16_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{int16_id},
        std::vector<std::string>{int16_field},
        std::vector<DataType>{DataType::INT16},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};

    // AggregationNode: GROUP BY int16, count(*)
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::INT16, int16_field, int16_id));
    std::string agg_name = "count";
    std::vector<plan::AggregationNode::Aggregate> aggregates;
    {
        auto call = std::make_shared<const expr::CallExpr>(
            agg_name, std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType(agg_name, DataType::NONE);
    }
    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::vector<std::string>{agg_name},
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    // Should return 2 empty field_data arrays (grouping key + count),
    // not crash or return 0 field_data arrays.
    ASSERT_EQ(retrieve_results->fields_data_size(), 2);
    EXPECT_EQ(retrieve_results->fields_data(0).scalars().int_data().data_size(),
              0);
    EXPECT_EQ(
        retrieve_results->fields_data(1).scalars().long_data().data_size(), 0);
}

// Regression test for #47316: GROUP BY with multiple aggregates and empty result
TEST_P(QueryAggTest, GroupByEmptyResultMultipleAggs) {
    std::vector<milvus::plan::PlanNodePtr> sources;
    PlanNodePtr mvcc_node = std::make_shared<milvus::plan::MvccNode>(
        milvus::plan::GetNextPlanNodeId(), sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{mvcc_node};

    // Always-false filter
    auto str_id = field_map_[string_field];
    expr::ColumnInfo column_info(str_id, DataType::VARCHAR);
    auto always_false_expr = std::make_shared<expr::TermFilterExpr>(
        column_info, std::vector<proto::plan::GenericValue>{});
    PlanNodePtr filter_node = std::make_shared<milvus::plan::FilterBitsNode>(
        milvus::plan::GetNextPlanNodeId(), always_false_expr, sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{filter_node};

    // ProjectNode: group key (string) + agg input (int64, double)
    auto int64_id = field_map_[int64_field];
    auto double_id = field_map_[double_field];
    PlanNodePtr project_node = std::make_shared<milvus::plan::ProjectNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::vector<FieldId>{str_id, int64_id, double_id},
        std::vector<std::string>{string_field, int64_field, double_field},
        std::vector<DataType>{
            DataType::VARCHAR, DataType::INT64, DataType::DOUBLE},
        sources);
    sources = std::vector<milvus::plan::PlanNodePtr>{project_node};

    // AggregationNode: GROUP BY string, count(*), sum(int64), max(double)
    std::vector<expr::FieldAccessTypeExprPtr> groupingKeys;
    groupingKeys.emplace_back(std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::VARCHAR, string_field, str_id));

    std::vector<plan::AggregationNode::Aggregate> aggregates;
    std::vector<std::string> agg_names;

    // count(*)
    {
        auto call = std::make_shared<const expr::CallExpr>(
            "count", std::vector<expr::TypedExprPtr>{}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().resultType_ =
            GetAggResultType("count", DataType::NONE);
        agg_names.push_back("count");
    }
    // sum(int64)
    {
        auto agg_input = std::make_shared<expr::FieldAccessTypeExpr>(
            DataType::INT64, int64_field, int64_id);
        auto call = std::make_shared<const expr::CallExpr>(
            "sum", std::vector<expr::TypedExprPtr>{agg_input}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().rawInputTypes_.emplace_back(DataType::INT64);
        aggregates.back().resultType_ =
            GetAggResultType("sum", DataType::INT64);
        agg_names.push_back("sum");
    }
    // max(double)
    {
        auto agg_input = std::make_shared<expr::FieldAccessTypeExpr>(
            DataType::DOUBLE, double_field, double_id);
        auto call = std::make_shared<const expr::CallExpr>(
            "max", std::vector<expr::TypedExprPtr>{agg_input}, nullptr);
        aggregates.emplace_back(plan::AggregationNode::Aggregate{call});
        aggregates.back().rawInputTypes_.emplace_back(DataType::DOUBLE);
        aggregates.back().resultType_ =
            GetAggResultType("max", DataType::DOUBLE);
        agg_names.push_back("max");
    }

    PlanNodePtr agg_node = std::make_shared<plan::AggregationNode>(
        milvus::plan::GetNextPlanNodeId(),
        std::move(groupingKeys),
        std::move(agg_names),
        std::move(aggregates),
        sources);

    auto retrieve_plan = createRetrievePlan(schema_, agg_node, num_rows_);
    auto retrieve_results = segment_->Retrieve(nullptr,
                                               retrieve_plan.get(),
                                               MAX_TIMESTAMP,
                                               DEFAULT_MAX_OUTPUT_SIZE,
                                               false);

    // 4 columns: string (group key) + count + sum + max, all empty
    ASSERT_EQ(retrieve_results->fields_data_size(), 4);
    EXPECT_EQ(
        retrieve_results->fields_data(0).scalars().string_data().data_size(),
        0);
    EXPECT_EQ(
        retrieve_results->fields_data(1).scalars().long_data().data_size(), 0);
    EXPECT_EQ(
        retrieve_results->fields_data(2).scalars().long_data().data_size(), 0);
    EXPECT_EQ(
        retrieve_results->fields_data(3).scalars().double_data().data_size(),
        0);
}

// ============================================================
// HashTable probe pipeline, rehash, and group limit tests
// ============================================================

namespace {
std::unique_ptr<milvus::exec::HashTable>
createInt64HashTable(
    int64_t maxNumGroups =
        milvus::segcore::SegcoreConfig::kDefaultMaxGroupByGroups) {
    std::vector<milvus::exec::Accumulator> accumulators;
    std::vector<std::unique_ptr<milvus::exec::VectorHasher>> hashers;
    hashers.push_back(
        milvus::exec::VectorHasher::create(milvus::DataType::INT64, 0));
    return std::make_unique<milvus::exec::HashTable>(
        std::move(hashers), accumulators, maxNumGroups);
}

milvus::RowVectorPtr
makeInt64Input(const std::vector<int64_t>& values) {
    auto column = std::make_shared<milvus::ColumnVector>(
        milvus::DataType::INT64,
        static_cast<milvus::vector_size_t>(values.size()));
    auto* data = reinterpret_cast<int64_t*>(column->GetRawData());
    for (size_t i = 0; i < values.size(); ++i) {
        data[i] = values[i];
    }
    std::vector<milvus::VectorPtr> children = {column};
    return std::make_shared<milvus::RowVector>(children);
}

void
probeInt64Values(milvus::exec::HashTable& table,
                 const std::vector<int64_t>& values,
                 milvus::exec::HashLookup& lookup) {
    auto input = makeInt64Input(values);
    table.prepareForGroupProbe(lookup, input);
    table.groupProbe(lookup);
}

void
initializeEmptyHashTable(milvus::exec::HashTable& table) {
    milvus::exec::HashLookup lookup(table.hashers());
    probeInt64Values(table, {}, lookup);
}

std::vector<int64_t>
findInt64KeysWithSameProbeSignature(milvus::exec::HashTable& table,
                                    size_t count,
                                    bool requireSameTag) {
    constexpr int32_t kCandidateCount = 1 << 16;
    std::vector<int64_t> candidates(kCandidateCount);
    for (int32_t i = 0; i < kCandidateCount; ++i) {
        candidates[i] = i;
    }

    auto input = makeInt64Input(candidates);
    milvus::exec::HashLookup lookup(table.hashers());
    table.prepareForGroupProbe(lookup, input);

    std::unordered_map<uint64_t, std::vector<int64_t>> keysBySignature;
    keysBySignature.reserve(kCandidateCount);
    for (int32_t i = 0; i < kCandidateCount; ++i) {
        const auto hash = lookup.hashes_[i];
        auto signature = static_cast<uint64_t>(table.bucketOffset(hash));
        if (requireSameTag) {
            signature =
                (signature << 8) | milvus::exec::HashTable::hashTag(hash);
        }
        auto& keys = keysBySignature[signature];
        keys.push_back(candidates[i]);
        if (keys.size() == count) {
            return keys;
        }
    }
    return {};
}

// Helper to create a HashTable with a single INT64 key column, no accumulators.
// Inserts 'numGroups' distinct INT64 values via groupProbe in batches.
// Returns the HashTable.
std::unique_ptr<milvus::exec::HashTable>
createAndInsertGroups(int64_t numGroups,
                      int64_t maxNumGroups,
                      int batchSize = 1024) {
    std::vector<milvus::exec::Accumulator> accumulators;
    std::vector<std::unique_ptr<milvus::exec::VectorHasher>> hashers;
    hashers.push_back(
        milvus::exec::VectorHasher::create(milvus::DataType::INT64, 0));
    auto table = std::make_unique<milvus::exec::HashTable>(
        std::move(hashers), accumulators, maxNumGroups);

    int64_t inserted = 0;
    while (inserted < numGroups) {
        int64_t thisCount = std::min((int64_t)batchSize, numGroups - inserted);
        auto col = std::make_shared<milvus::ColumnVector>(
            milvus::DataType::INT64, thisCount);
        auto* data = reinterpret_cast<int64_t*>(col->GetRawData());
        for (int64_t i = 0; i < thisCount; i++) {
            data[i] = inserted + i;
        }

        std::vector<milvus::DataType> dtypes = {milvus::DataType::INT64};
        std::vector<milvus::VectorPtr> children = {col};
        auto input = std::make_shared<milvus::RowVector>(children);

        milvus::exec::HashLookup lookup(table->hashers());
        table->prepareForGroupProbe(lookup, input);
        table->groupProbe(lookup);

        inserted += thisCount;
    }
    return table;
}

std::unique_ptr<milvus::exec::HashTable>
createVarcharHashTable() {
    std::vector<milvus::exec::Accumulator> accumulators;
    std::vector<std::unique_ptr<milvus::exec::VectorHasher>> hashers;
    hashers.push_back(
        milvus::exec::VectorHasher::create(milvus::DataType::VARCHAR, 0));
    return std::make_unique<milvus::exec::HashTable>(std::move(hashers),
                                                     accumulators);
}

// A std::nullopt value becomes a NULL key.
milvus::RowVectorPtr
makeVarcharInput(const std::vector<std::optional<std::string>>& values) {
    auto column = std::make_shared<milvus::ColumnVector>(
        milvus::DataType::VARCHAR,
        static_cast<milvus::vector_size_t>(values.size()));
    for (size_t i = 0; i < values.size(); ++i) {
        if (values[i].has_value()) {
            column->SetValueAt<std::string>(i, *values[i]);
        } else {
            column->nullAt(i);
        }
    }
    std::vector<milvus::VectorPtr> children = {column};
    return std::make_shared<milvus::RowVector>(children);
}

void
probeVarcharValues(milvus::exec::HashTable& table,
                   const std::vector<std::optional<std::string>>& values,
                   milvus::exec::HashLookup& lookup) {
    auto input = makeVarcharInput(values);
    table.prepareForGroupProbe(lookup, input);
    table.groupProbe(lookup);
}

// Reads the key stored in a group row. std::nullopt means a NULL key.
std::optional<std::string>
storedVarcharKey(const milvus::exec::HashTable& table, const char* group) {
    const auto& column = table.rows()->columnAt(0);
    if (milvus::exec::RowContainer::isNullAt(
            group, column.nullByte(), column.nullMask())) {
        return std::nullopt;
    }
    return *milvus::exec::RowContainer::strAt(group, column.offset());
}

// Keys longer than the std::string small-buffer size, so they live on the
// heap. All keys share a long prefix and differ only at the end.
std::string
longVarcharKey(int64_t id) {
    constexpr size_t kLength = 256;
    auto key = std::string(kLength, 'p');
    const auto suffix = std::to_string(id);
    key.replace(kLength - suffix.size(), suffix.size(), suffix);
    return key;
}

// Keys with the same signature land on the same tag in the same bucket.
uint64_t
bucketAndTagSignature(const milvus::exec::HashTable& table, uint64_t hash) {
    return (static_cast<uint64_t>(table.bucketOffset(hash)) << 8) |
           milvus::exec::HashTable::hashTag(hash);
}

std::vector<std::string>
findVarcharKeysWithSameProbeSignature(milvus::exec::HashTable& table,
                                      size_t count) {
    constexpr int32_t kCandidateCount = 1 << 16;
    std::vector<std::optional<std::string>> candidates(kCandidateCount);
    for (int32_t i = 0; i < kCandidateCount; ++i) {
        candidates[i] = longVarcharKey(i);
    }

    auto input = makeVarcharInput(candidates);
    milvus::exec::HashLookup lookup(table.hashers());
    table.prepareForGroupProbe(lookup, input);

    std::unordered_map<uint64_t, std::vector<std::string>> keysBySignature;
    keysBySignature.reserve(kCandidateCount);
    for (int32_t i = 0; i < kCandidateCount; ++i) {
        const auto signature = bucketAndTagSignature(table, lookup.hashes_[i]);
        auto& keys = keysBySignature[signature];
        keys.push_back(*candidates[i]);
        if (keys.size() == count) {
            return keys;
        }
    }
    return {};
}
}  // namespace

TEST(HashTableProbePipelineTest, TestDuplicateKeysWithinBatch) {
    auto table = createInt64HashTable();
    const std::vector<int64_t> values = {42, 42, 42, 42};

    milvus::exec::HashLookup lookup(table->hashers());
    probeInt64Values(*table, values, lookup);

    ASSERT_EQ(table->rows()->allRows().size(), 1);
    ASSERT_EQ(lookup.newGroups_.size(), 1);
    EXPECT_EQ(lookup.newGroups_[0], 0);
    ASSERT_EQ(lookup.hits_.size(), values.size());
    ASSERT_NE(lookup.hits_[0], nullptr);
    for (size_t i = 1; i < lookup.hits_.size(); ++i) {
        EXPECT_EQ(lookup.hits_[i], lookup.hits_[0]);
    }

    milvus::exec::HashLookup reprobe(table->hashers());
    probeInt64Values(*table, values, reprobe);
    EXPECT_TRUE(reprobe.newGroups_.empty());
    for (auto* hit : reprobe.hits_) {
        EXPECT_EQ(hit, lookup.hits_[0]);
    }
}

TEST(HashTableProbePipelineTest, TestDifferentKeysSharingBucket) {
    auto table = createInt64HashTable();
    initializeEmptyHashTable(*table);
    const auto values = findInt64KeysWithSameProbeSignature(*table, 4, false);
    ASSERT_EQ(values.size(), 4);

    milvus::exec::HashLookup lookup(table->hashers());
    probeInt64Values(*table, values, lookup);

    ASSERT_EQ(table->rows()->allRows().size(), values.size());
    ASSERT_EQ(lookup.newGroups_.size(), values.size());
    for (size_t i = 0; i < lookup.newGroups_.size(); ++i) {
        EXPECT_EQ(lookup.newGroups_[i], i);
    }
    const std::vector<char*> firstHits(lookup.hits_.begin(),
                                       lookup.hits_.end());

    milvus::exec::HashLookup reprobe(table->hashers());
    probeInt64Values(*table, values, reprobe);
    EXPECT_TRUE(reprobe.newGroups_.empty());
    ASSERT_EQ(reprobe.hits_.size(), firstHits.size());
    for (size_t i = 0; i < firstHits.size(); ++i) {
        EXPECT_EQ(reprobe.hits_[i], firstHits[i]);
    }
}

TEST(HashTableProbePipelineTest, TestRefreshesStaleSameTagCandidate) {
    auto table = createInt64HashTable();
    initializeEmptyHashTable(*table);
    const auto collidingKeys =
        findInt64KeysWithSameProbeSignature(*table, 2, true);
    ASSERT_EQ(collidingKeys.size(), 2);
    const auto keyA = collidingKeys[0];
    const auto keyB = collidingKeys[1];

    milvus::exec::HashLookup preload(table->hashers());
    probeInt64Values(*table, {keyA}, preload);
    ASSERT_EQ(preload.newGroups_.size(), 1);
    ASSERT_NE(preload.hits_[0], nullptr);
    auto* groupA = preload.hits_[0];

    const std::vector<int64_t> values = {keyB, keyB, keyA, keyB};
    milvus::exec::HashLookup lookup(table->hashers());
    probeInt64Values(*table, values, lookup);

    ASSERT_EQ(table->rows()->allRows().size(), 2);
    ASSERT_EQ(lookup.newGroups_.size(), 1);
    EXPECT_EQ(lookup.newGroups_[0], 0);
    ASSERT_EQ(lookup.hits_.size(), values.size());
    ASSERT_NE(lookup.hits_[0], nullptr);
    EXPECT_NE(lookup.hits_[0], groupA);
    EXPECT_EQ(lookup.hits_[1], lookup.hits_[0]);
    EXPECT_EQ(lookup.hits_[2], groupA);
    EXPECT_EQ(lookup.hits_[3], lookup.hits_[0]);

    milvus::exec::HashLookup reprobe(table->hashers());
    probeInt64Values(*table, {keyA, keyB}, reprobe);
    EXPECT_TRUE(reprobe.newGroups_.empty());
    ASSERT_EQ(reprobe.hits_.size(), 2);
    EXPECT_EQ(reprobe.hits_[0], groupA);
    EXPECT_EQ(reprobe.hits_[1], lookup.hits_[0]);
}

TEST(HashTableVarcharKeyTest, TestLongKeysNullsAndDuplicates) {
    auto table = createVarcharHashTable();
    const auto keyA = longVarcharKey(1);
    const auto keyB = longVarcharKey(2);
    const std::vector<std::optional<std::string>> values = {keyA,
                                                            std::nullopt,
                                                            keyB,
                                                            keyA,
                                                            std::string(),
                                                            std::nullopt,
                                                            keyB,
                                                            std::string()};

    milvus::exec::HashLookup lookup(table->hashers());
    probeVarcharValues(*table, values, lookup);

    // Groups: keyA, NULL, keyB, empty string.
    ASSERT_EQ(table->rows()->allRows().size(), 4);
    EXPECT_EQ(lookup.newGroups_,
              (std::vector<milvus::vector_size_t>{0, 1, 2, 4}));
    const auto& hits = lookup.hits_;
    ASSERT_EQ(hits.size(), values.size());
    EXPECT_EQ(hits[3], hits[0]);
    EXPECT_EQ(hits[5], hits[1]);
    EXPECT_EQ(hits[6], hits[2]);
    EXPECT_EQ(hits[7], hits[4]);
    // The empty string is a value, not NULL.
    EXPECT_NE(hits[4], hits[1]);
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_EQ(storedVarcharKey(*table, hits[i]), values[i]) << i;
    }

    milvus::exec::HashLookup reprobe(table->hashers());
    probeVarcharValues(*table, values, reprobe);
    EXPECT_TRUE(reprobe.newGroups_.empty());
    EXPECT_EQ(reprobe.hits_, lookup.hits_);
}

TEST(HashTableVarcharKeyTest, TestDifferentKeysWithSameBucketAndTag) {
    auto table = createVarcharHashTable();
    // groupProbe allocates the table even for empty input, so the key search
    // uses the real bucket mask, not 0. Without it the recheck below may fail.
    milvus::exec::HashLookup init(table->hashers());
    probeVarcharValues(*table, {}, init);
    const auto keys = findVarcharKeysWithSameProbeSignature(*table, 3);
    ASSERT_EQ(keys.size(), 3);

    // Every probe lands on the same tag in the same bucket, so only the full
    // key comparison can tell the groups apart.
    const std::vector<std::optional<std::string>> values = {
        keys[0], keys[1], keys[0], keys[2], keys[1], keys[2]};
    milvus::exec::HashLookup lookup(table->hashers());
    probeVarcharValues(*table, values, lookup);

    // Recheck with the table the probe used, which groupProbe may have
    // allocated or resized. If the keys no longer collide, this test stops
    // covering the full key comparison.
    for (size_t i = 1; i < values.size(); ++i) {
        ASSERT_EQ(bucketAndTagSignature(*table, lookup.hashes_[i]),
                  bucketAndTagSignature(*table, lookup.hashes_[0]))
            << i;
    }

    ASSERT_EQ(table->rows()->allRows().size(), 3);
    EXPECT_EQ(lookup.newGroups_, (std::vector<milvus::vector_size_t>{0, 1, 3}));
    const auto& hits = lookup.hits_;
    ASSERT_EQ(hits.size(), values.size());
    EXPECT_NE(hits[0], hits[1]);
    EXPECT_NE(hits[0], hits[3]);
    EXPECT_NE(hits[1], hits[3]);
    EXPECT_EQ(hits[2], hits[0]);
    EXPECT_EQ(hits[4], hits[1]);
    EXPECT_EQ(hits[5], hits[3]);
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_EQ(storedVarcharKey(*table, hits[i]), values[i]) << i;
    }

    milvus::exec::HashLookup reprobe(table->hashers());
    probeVarcharValues(*table, {keys[2], keys[1], keys[0]}, reprobe);
    EXPECT_TRUE(reprobe.newGroups_.empty());
    ASSERT_EQ(reprobe.hits_.size(), 3);
    EXPECT_EQ(reprobe.hits_[0], hits[3]);
    EXPECT_EQ(reprobe.hits_[1], hits[1]);
    EXPECT_EQ(reprobe.hits_[2], hits[0]);
}

TEST(HashTableVarcharKeyTest, TestStoredKeysOutliveInputBatches) {
    constexpr int32_t kBatchSize = 1000;
    constexpr int32_t kNumBatches = 5;
    auto table = createVarcharHashTable();
    std::vector<char*> groups;
    for (int32_t batch = 0; batch < kNumBatches; ++batch) {
        std::vector<std::optional<std::string>> values;
        for (int32_t i = 0; i < kBatchSize; ++i) {
            values.push_back(longVarcharKey(batch * kBatchSize + i));
        }
        auto input = makeVarcharInput(values);
        milvus::exec::HashLookup lookup(table->hashers());
        table->prepareForGroupProbe(lookup, input);
        table->groupProbe(lookup);
        ASSERT_EQ(lookup.newGroups_.size(), kBatchSize);
        groups.insert(groups.end(), lookup.hits_.begin(), lookup.hits_.end());

        // Overwrite the batch before it is released. A stored key that
        // pointed into the input would change with it.
        auto column =
            std::dynamic_pointer_cast<milvus::ColumnVector>(input->child(0));
        ASSERT_NE(column, nullptr);
        for (int32_t i = 0; i < kBatchSize; ++i) {
            column->SetValueAt<std::string>(i, std::string(256, 'x'));
        }
    }

    ASSERT_EQ(table->rows()->allRows().size(), kBatchSize * kNumBatches);
    for (size_t i = 0; i < groups.size(); ++i) {
        EXPECT_EQ(storedVarcharKey(*table, groups[i]), longVarcharKey(i)) << i;
    }

    // Probe every key again from one new batch. Each must find its group.
    std::vector<std::optional<std::string>> all;
    for (size_t i = 0; i < groups.size(); ++i) {
        all.push_back(longVarcharKey(i));
    }
    milvus::exec::HashLookup reprobe(table->hashers());
    probeVarcharValues(*table, all, reprobe);
    EXPECT_TRUE(reprobe.newGroups_.empty());
    EXPECT_EQ(reprobe.hits_, groups);
}

TEST(HashTableProbePipelineTest, TestScalarTails) {
    for (int32_t size = 1; size <= 8; ++size) {
        SCOPED_TRACE(size);
        auto table = createInt64HashTable();
        std::vector<int64_t> values(size);
        for (int32_t i = 0; i < size; ++i) {
            values[i] = i;
        }
        if (size > 4) {
            values[4] = values[3];
        }

        milvus::exec::HashLookup lookup(table->hashers());
        probeInt64Values(*table, values, lookup);

        const std::set<int64_t> distinct(values.begin(), values.end());
        EXPECT_EQ(table->rows()->allRows().size(), distinct.size());
        EXPECT_EQ(lookup.newGroups_.size(), distinct.size());
        if (size > 4) {
            EXPECT_EQ(lookup.hits_[3], lookup.hits_[4]);
        }

        milvus::exec::HashLookup reprobe(table->hashers());
        probeInt64Values(*table, values, reprobe);
        EXPECT_TRUE(reprobe.newGroups_.empty());
    }
}

TEST(HashTableProbePipelineTest, TestExistingBatchDoesNotRehashNearThreshold) {
    auto table = createInt64HashTable();
    initializeEmptyHashTable(*table);
    const auto threshold = table->rehashSize();
    ASSERT_GT(threshold, 4);

    std::vector<int64_t> initialValues(threshold - 1);
    for (size_t i = 0; i < initialValues.size(); ++i) {
        initialValues[i] = static_cast<int64_t>(i);
    }
    milvus::exec::HashLookup initialLookup(table->hashers());
    probeInt64Values(*table, initialValues, initialLookup);
    ASSERT_EQ(table->rows()->allRows().size(), initialValues.size());
    ASSERT_EQ(table->rehashSize(), threshold);

    const std::vector<int64_t> existingValues = {0, 1, 2, 3};
    milvus::exec::HashLookup existingLookup(table->hashers());
    probeInt64Values(*table, existingValues, existingLookup);

    EXPECT_TRUE(existingLookup.newGroups_.empty());
    EXPECT_EQ(table->rehashSize(), threshold);
    for (auto* hit : existingLookup.hits_) {
        EXPECT_NE(hit, nullptr);
    }
}

TEST(HashTableProbePipelineTest, TestRehashWhenNewGroupsCrossBoundary) {
    auto table = createInt64HashTable();
    initializeEmptyHashTable(*table);
    const auto threshold = table->rehashSize();
    ASSERT_GT(threshold, 4);

    std::vector<int64_t> initialValues(threshold - 3);
    for (size_t i = 0; i < initialValues.size(); ++i) {
        initialValues[i] = static_cast<int64_t>(i);
    }
    milvus::exec::HashLookup initialLookup(table->hashers());
    probeInt64Values(*table, initialValues, initialLookup);
    ASSERT_EQ(table->rows()->allRows().size(), initialValues.size());

    std::vector<int64_t> boundaryValues(4);
    for (size_t i = 0; i < boundaryValues.size(); ++i) {
        boundaryValues[i] = static_cast<int64_t>(threshold + 100 + i);
    }
    milvus::exec::HashLookup boundaryLookup(table->hashers());
    probeInt64Values(*table, boundaryValues, boundaryLookup);
    EXPECT_EQ(boundaryLookup.newGroups_.size(), boundaryValues.size());
    EXPECT_EQ(table->rows()->allRows().size(), threshold + 1);

    std::vector<int64_t> allValues = initialValues;
    allValues.insert(
        allValues.end(), boundaryValues.begin(), boundaryValues.end());
    milvus::exec::HashLookup reprobe(table->hashers());
    probeInt64Values(*table, allValues, reprobe);
    EXPECT_TRUE(reprobe.newGroups_.empty());
    ASSERT_EQ(reprobe.hits_.size(), allValues.size());
    for (auto* hit : reprobe.hits_) {
        EXPECT_NE(hit, nullptr);
    }
}

TEST(HashTableRehashTest, TestHashTableRehashBasic) {
    // Insert 5000 distinct groups (exceeds initial 2048 capacity),
    // verify no crash and numDistinct == 5000
    const int64_t numGroups = 5000;
    auto table = createAndInsertGroups(numGroups, 1000000);
    ASSERT_NE(table->rows(), nullptr);
    EXPECT_EQ(table->rows()->allRows().size(), numGroups);
}

TEST(HashTableRehashTest, TestHashTableRehashCorrectness) {
    // Insert N groups, record row pointers.
    // Then re-probe the same keys and verify we get back the same row pointers.
    const int64_t numGroups = 3000;
    std::vector<milvus::exec::Accumulator> accumulators;
    std::vector<std::unique_ptr<milvus::exec::VectorHasher>> hashers;
    hashers.push_back(
        milvus::exec::VectorHasher::create(milvus::DataType::INT64, 0));
    auto table = std::make_unique<milvus::exec::HashTable>(
        std::move(hashers), accumulators, 1000000);

    // Insert numGroups distinct values
    auto col = std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64,
                                                      numGroups);
    auto* data = reinterpret_cast<int64_t*>(col->GetRawData());
    for (int64_t i = 0; i < numGroups; i++) {
        data[i] = i;
    }
    std::vector<milvus::VectorPtr> children = {col};
    auto input = std::make_shared<milvus::RowVector>(children);

    milvus::exec::HashLookup lookup1(table->hashers());
    table->prepareForGroupProbe(lookup1, input);
    table->groupProbe(lookup1);

    // Record row pointers
    std::vector<char*> firstHits(lookup1.hits_.begin(), lookup1.hits_.end());

    // Re-probe with the same keys — should get the same row pointers
    auto col2 = std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64,
                                                       numGroups);
    auto* data2 = reinterpret_cast<int64_t*>(col2->GetRawData());
    for (int64_t i = 0; i < numGroups; i++) {
        data2[i] = i;
    }
    std::vector<milvus::VectorPtr> children2 = {col2};
    auto input2 = std::make_shared<milvus::RowVector>(children2);

    milvus::exec::HashLookup lookup2(table->hashers());
    table->prepareForGroupProbe(lookup2, input2);
    table->groupProbe(lookup2);

    ASSERT_EQ(lookup2.hits_.size(), numGroups);
    for (int64_t i = 0; i < numGroups; i++) {
        EXPECT_EQ(lookup2.hits_[i], firstHits[i])
            << "Row pointer mismatch for group " << i;
    }
    // No new groups should have been created on re-probe
    EXPECT_TRUE(lookup2.newGroups_.empty());
}

TEST(HashTableRehashTest, TestHashTableMaxGroupsLimit) {
    // Set maxNumGroups=100, insert >100 groups, verify exception
    const int64_t maxGroups = 100;
    EXPECT_THROW(
        {
            try {
                createAndInsertGroups(200, maxGroups);
            } catch (const std::exception& e) {
                // Verify the error message mentions the limit
                std::string msg = e.what();
                EXPECT_NE(msg.find("too many groups"), std::string::npos)
                    << "Expected 'too many groups' in: " << msg;
                EXPECT_NE(msg.find("common.groupBy.maxGroups"),
                          std::string::npos)
                    << "Expected 'common.groupBy.maxGroups' in: " << msg;
                throw;
            }
        },
        std::exception);
}

TEST(HashTableRehashTest, TestHashTableRehashMultipleRounds) {
    // Insert 50K groups forcing ~5 rehash rounds (2048->4096->...->65536)
    // Verify all groups found correctly
    const int64_t numGroups = 50000;
    auto table = createAndInsertGroups(numGroups, 1000000, 2048);
    ASSERT_NE(table->rows(), nullptr);
    EXPECT_EQ(table->rows()->allRows().size(), numGroups);

    // Verify we can look up all groups
    auto col = std::make_shared<milvus::ColumnVector>(milvus::DataType::INT64,
                                                      numGroups);
    auto* data = reinterpret_cast<int64_t*>(col->GetRawData());
    for (int64_t i = 0; i < numGroups; i++) {
        data[i] = i;
    }
    std::vector<milvus::VectorPtr> children = {col};
    auto input = std::make_shared<milvus::RowVector>(children);

    milvus::exec::HashLookup lookup(table->hashers());
    table->prepareForGroupProbe(lookup, input);
    table->groupProbe(lookup);

    // All should be existing groups, no new groups created
    EXPECT_TRUE(lookup.newGroups_.empty());
    // All hits should be non-null
    for (int64_t i = 0; i < numGroups; i++) {
        EXPECT_NE(lookup.hits_[i], nullptr)
            << "Group " << i << " not found after multiple rehashes";
    }
}
