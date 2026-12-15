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

#include "exec/operator/StructCountNode.h"

#include <gtest/gtest.h>

#include <map>
#include <utility>

#include "segcore/SegmentSealed.h"
#include "test_utils/DataGen.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::exec {
namespace {

TEST(StructCountNode, CountsSelectedRowsAcrossBatchBoundaries) {
    constexpr int64_t n = 2051;
    const std::string name = "items[category]";
    auto schema = std::make_shared<Schema>();
    schema->set_primary_field_id(schema->AddDebugField("pk", DataType::INT64));
    auto field = schema->AddDebugArrayField(name, DataType::VARCHAR, false);
    auto data = segcore::DataGen(schema, n, 42, 0, 1, 16);
    for (auto& column : *data.raw_->mutable_fields_data()) {
        if (column.field_id() != field.get()) {
            continue;
        }
        auto* arrays = column.mutable_scalars()->mutable_array_data();
        arrays->clear_data();
        for (int64_t row = 0; row < n; ++row) {
            auto* values = arrays->add_data()->mutable_string_data();
            for (int i = 0; i < 16; ++i) {
                values->add_data(row % 2 == 0 ? "even" : "odd");
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto mvcc = std::make_shared<plan::MvccNode>("mvcc");
    auto project = std::make_shared<plan::ProjectNode>(
        "project",
        std::vector<FieldId>{field},
        std::vector<std::string>{name},
        std::vector<DataType>{DataType::VARCHAR},
        std::vector<plan::PlanNodePtr>{mvcc});
    auto key = std::make_shared<const expr::FieldAccessTypeExpr>(
        DataType::VARCHAR, name, field);
    auto aggregate = [&](std::vector<expr::TypedExprPtr> args) {
        auto call =
            std::make_shared<const expr::CallExpr>("count", args, nullptr);
        plan::AggregationNode::Aggregate count(call);
        count.resultType_ = DataType::INT64;
        return std::make_shared<plan::AggregationNode>(
            "group",
            std::vector<expr::FieldAccessTypeExprPtr>{key},
            std::vector<std::string>{"count"},
            std::vector<plan::AggregationNode::Aggregate>{count},
            std::vector<plan::PlanNodePtr>{project});
    };
    auto agg = aggregate({});
    OpContext op;
    auto ctx = std::make_shared<QueryContext>(
        "count", segment.get(), n, MAX_TIMESTAMP);
    ctx->set_op_context(&op);
    ctx->set_read_schema(schema);
    auto task = Task::Create("count", plan::PlanFragment(agg), 0, ctx);
    DriverContext driver(task, 0, 0, 0, 0);
    EXPECT_FALSE(TryFuseStructCount(0, &driver, *project, agg));
    ctx->set_read_snapshot(segment->CaptureReadSnapshot());
    ctx->set_bitset_is_element_level(true);
    EXPECT_FALSE(TryFuseStructCount(0, &driver, *project, agg));
    ctx->set_bitset_is_element_level(false);
    EXPECT_FALSE(TryFuseStructCount(0, &driver, *project, aggregate({key})));

    // Exercise sparse Take before any summary exists, then change masks.
    for (auto [stride, remainder] :
         {std::pair{2048, 0}, {1, 0}, {2, 0}, {2, 1}, {0, 0}}) {
        auto node = TryFuseStructCount(0, &driver, *project, agg);
        ASSERT_TRUE(node);
        TargetBitmap excluded(n, true);
        std::map<std::string, int64_t> expected;
        for (int64_t i = 0; i < n; ++i) {
            if (stride && i % stride == remainder) {
                excluded.set(i, false);
                expected[i % 2 ? "odd" : "even"] += 16;
            }
        }
        auto mask = std::make_shared<ColumnVector>(std::move(excluded),
                                                   TargetBitmap(n, true));
        auto input = std::make_shared<RowVector>(std::vector<VectorPtr>{mask});
        node->AddInput(input);
        auto result = node->GetOutput();
        ASSERT_TRUE(node->IsFinished());
        EXPECT_FALSE(node->GetOutput());
        if (expected.empty()) {
            EXPECT_FALSE(result);
            continue;
        }
        ASSERT_TRUE(result);
        ASSERT_EQ(result->size(), static_cast<int64_t>(expected.size()));
        auto keys = std::dynamic_pointer_cast<ColumnVector>(result->child(0));
        auto counts = std::dynamic_pointer_cast<ColumnVector>(result->child(1));
        ASSERT_TRUE(keys);
        ASSERT_TRUE(counts);
        std::map<std::string, int64_t> actual;
        for (int64_t i = 0; i < result->size(); ++i) {
            actual.emplace(keys->ValueAt<std::string>(i),
                           counts->ValueAt<int64_t>(i));
        }
        EXPECT_EQ(actual, expected);
    }
}

}  // namespace
}  // namespace milvus::exec
