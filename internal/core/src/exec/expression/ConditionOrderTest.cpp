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

// The order in which an AND or OR runs its conditions.

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cachinglayer/Manager.h"
#include "common/FieldData.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "exec/QueryContext.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/expression/Expr.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "expr/ITypeExpr.h"
#include "index/Meta.h"
#include "pb/plan.pb.h"
#include "query/PlanProto.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/storagev2translator/JsonStatsTranslator.h"
#include "test_utils/DataGen.h"

namespace milvus {
namespace {

using segcore::storagev2translator::JsonStatsTranslator;
using test::expr_index::BuildIndex;
using test::expr_index::InstallIndex;
using Op = expr::LogicalBinaryExpr::OpType;

class ConditionOrderTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        const std::vector<std::string> strings{"a", "b", "c", "d"};
        InstallIndex(*segment_,
                     string_index_,
                     DataType::VARCHAR,
                     BuildIndex(string_index_,
                                DataType::VARCHAR,
                                index::INVERTED_INDEX_TYPE,
                                {test::expr_index::StringField(strings)}));

        const std::vector<std::string> jsons(4, R"({"n": 1})");
        InstallIndex(
            *segment_,
            json_index_,
            DataType::JSON,
            BuildIndex(json_index_,
                       DataType::JSON,
                       index::INVERTED_INDEX_TYPE,
                       {test::expr_index::JsonField(jsons)},
                       {{JSON_PATH, "/n"}, {JSON_CAST_TYPE, "DOUBLE"}}));

        // An index of an old version, which contains does not use.
        InstallIndex(
            *segment_,
            json_old_index_,
            DataType::JSON,
            BuildIndex(json_old_index_,
                       DataType::JSON,
                       index::INVERTED_INDEX_TYPE,
                       {test::expr_index::JsonField(jsons)},
                       {{JSON_PATH, "/n"}, {JSON_CAST_TYPE, "ARRAY_DOUBLE"}}),
            DataType::NONE,
            nullptr,
            /*incompatible_json_validity=*/true);

        std::vector<Array> arrays;
        for (int64_t i = 0; i < 4; ++i) {
            proto::schema::ScalarField field;
            field.mutable_long_data()->add_data(i);
            arrays.emplace_back(field);
        }
        auto array_data =
            std::make_shared<FieldData<Array>>(DataType::ARRAY, false);
        array_data->FillFieldData(arrays.data(), arrays.size());
        for (const auto field_id : {array_index_, struct_index_}) {
            InstallIndex(*segment_,
                         field_id,
                         DataType::ARRAY,
                         BuildIndex(field_id,
                                    DataType::ARRAY,
                                    index::INVERTED_INDEX_TYPE,
                                    {array_data},
                                    Config::object(),
                                    DataType::INT64,
                                    /*nested=*/field_id == struct_index_),
                         DataType::INT64);
        }

        // JSON shredding that is not loaded. The order must not need it.
        auto stats = std::make_shared<proto::indexcgo::LoadJsonKeyIndexInfo>();
        stats->set_warmup_policy("disable");
        dynamic_cast<segcore::ChunkedSegmentSealedImpl&>(*segment_)
            .SetJsonStatsForTesting(
                json_shredded_,
                cachinglayer::Manager::GetInstance()
                    .CreateCacheSlot<index::JsonKeyStats>(
                        std::make_unique<JsonStatsTranslator>(
                            segcore::storagev2translator::JsonStatsLoadInfo{},
                            std::move(stats),
                            nullptr,
                            nullptr)));
    }

    expr::TypedExprPtr
    Parse(const std::string& filter) {
        const auto bytes = parser_->Parse(filter);
        proto::plan::PlanNode node;
        EXPECT_TRUE(node.ParseFromArray(bytes.data(), bytes.size())) << filter;
        return query::ProtoParser(schema_).ParseExprs(
            node.query().predicates());
    }

    // The positions of the conditions of an AND or OR, in order of evaluation.
    std::vector<size_t>
    Order(const expr::TypedExprPtr& filter) {
        exec::QueryContext query(
            DEAFULT_QUERY_ID, segment_.get(), 4, MAX_TIMESTAMP);
        query.set_read_schema(schema_);
        query.set_read_snapshot(segment_->CaptureReadSnapshot());
        exec::ExecContext context(&query);
        const auto compiled =
            exec::CompileExpressions({filter}, &context, {}, false);
        const auto conjunct =
            std::dynamic_pointer_cast<exec::PhyConjunctFilterExpr>(
                compiled.at(0));
        EXPECT_NE(conjunct, nullptr);
        return conjunct ? conjunct->GetReorder() : std::vector<size_t>{};
    }

    // `groups` lists the conditions in order of evaluation. The filter names
    // the last group first, but the conditions of a group in the given order.
    void
    ExpectOrder(Op op, const std::vector<std::vector<std::string>>& groups) {
        std::vector<std::string> conditions;
        std::vector<size_t> group_of;
        expr::TypedExprPtr filter;
        for (size_t group = groups.size(); group-- > 0;) {
            for (const auto& condition : groups[group]) {
                conditions.push_back(condition);
                group_of.push_back(group);
                const auto parsed = Parse(condition);
                filter = filter ? std::make_shared<expr::LogicalBinaryExpr>(
                                      op, filter, parsed)
                                : parsed;
            }
        }
        auto order = Order(filter);
        // The place kept for LIKE conditions that run as one.
        std::erase(order, conditions.size());
        ASSERT_EQ(order.size(), conditions.size());
        for (size_t i = 1; i < order.size(); ++i) {
            const auto before = order[i - 1];
            const auto after = order[i];
            EXPECT_LT(std::pair(group_of[before], before),
                      std::pair(group_of[after], after))
                << conditions[before] << " runs before " << conditions[after];
        }
    }

    SchemaPtr schema_ = std::make_shared<Schema>();
    const FieldId pk_ = schema_->AddDebugField("pk", DataType::VARCHAR);
    const FieldId bool_ = schema_->AddDebugField("bool", DataType::BOOL);
    const FieldId number_ = schema_->AddDebugField("number", DataType::INT64);
    const FieldId time_ = schema_->AddDebugField("time", DataType::TIMESTAMPTZ);
    const FieldId string_ = [&] {
        std::map<std::string, std::string> params;
        return schema_->AddDebugVarcharField(FieldName("string"),
                                             DataType::VARCHAR,
                                             65535,
                                             true,
                                             true,
                                             true,
                                             params,
                                             std::nullopt);
    }();
    const FieldId string_index_ = schema_->AddDebugField(
        "string_index", DataType::VARCHAR, /*nullable=*/true);
    const FieldId json_ = schema_->AddDebugField("json", DataType::JSON);
    const FieldId json_index_ =
        schema_->AddDebugField("json_index", DataType::JSON);
    const FieldId json_old_index_ =
        schema_->AddDebugField("json_old_index", DataType::JSON);
    const FieldId json_shredded_ =
        schema_->AddDebugField("json_shredded", DataType::JSON);
    const FieldId array_ =
        schema_->AddDebugField("array", DataType::ARRAY, DataType::INT64);
    const FieldId array_index_ =
        schema_->AddDebugField("array_index", DataType::ARRAY, DataType::INT64);
    const FieldId struct_number_ =
        schema_->AddDebugArrayField("structs[number]", DataType::INT64, false);
    const FieldId struct_string_ = schema_->AddDebugArrayField(
        "structs[string]", DataType::VARCHAR, false);
    const FieldId struct_index_ = schema_->AddDebugArrayField(
        "structs_index[number]", DataType::INT64, false);
    const FieldId geometry_ =
        schema_->AddDebugField("geometry", DataType::GEOMETRY);
    segcore::SegmentSealedUPtr segment_ = [&] {
        schema_->set_primary_field_id(pk_);
        return segcore::CreateSealedSegment(schema_);
    }();
    std::unique_ptr<segcore::ScopedSchemaHandle> parser_ =
        std::make_unique<segcore::ScopedSchemaHandle>(*schema_);
};

TEST_F(ConditionOrderTest, IndexTypeAndDataTypeDecide) {
    ExpectOrder(
        Op::And,
        {// Lookups in an index.
         {"pk == 'a'",
          "pk in ['a', 'b']",
          "string_index == 'a'",
          "string_index != 'a'",
          "string_index in ['a', 'b']",
          "string_index is null",
          "json_index['n'] == 1",
          "exists json_index['n']",
          "array_contains(array_index, 1)",
          "match_any(structs_index, $[number] == 1)"},
         {"bool == true",
          "number == 1",
          "1 < number < 5",
          "number + 1 > 3",
          "number < number",
          "time > ISO '2025-01-01T00:00:00Z'",
          "string is null",
          "pk is null"},
         // Conditions that go through a whole index, and IN on numbers.
         {"pk > 'a'",
          "'a' < pk < 'c'",
          "string_index > 'a'",
          "'a' < string_index < 'c'",
          "string_index like 'a%'",
          "number in [1, 2]"},
         {"string == 'a'",
          "'a' < string < 'c'",
          "string in ['a', 'b']",
          "string < string_index"},
         {"json_shredded['n'] == 1",
          "json_shredded['n'] in [1, 2]",
          "exists json_shredded['n']"},
         {"text_match(string, 'a')", "phrase_match(string, 'a b')"},
         // NOT and groups count as their slowest condition and follow the
         // others of its kind.
         {"not phrase_match(string, 'a b')",
          "text_match(string, 'a') or number == 1"},
         {"array_contains(array, 1)",
          "array[0] == 1",
          "json_contains(json_shredded['n'], 1)",
          "match_any(structs, $[number] == 1)"},
         // JSON without index or shredding.
         {"json['n'] == 1",
          "json_contains(json['n'], 1)",
          "json_contains(json_old_index['n'], 1)",
          "exists json['n']",
          "json_shredded['n'] + 1 == 2"},
         {"json['n'] not in [1, 2]",
          "text_match(string, 'a') or json['n'] == 1"},
         {"string like '%a%'",
          "string =~ 'a.*b'",
          "json_shredded['n'] like '%a%'",
          "json['n'] like '%a%'"},
         {"time + INTERVAL 'P1D' > ISO '2025-01-01T00:00:00Z'",
          "st_within(geometry, 'POLYGON((0 0, 0 1, 1 1, 0 0))')"}});

    ExpectOrder(Op::Or,
                {{"string_index in ['a', 'b']"},
                 {"number < 1"},
                 {"string == 'a'"},
                 {"json_shredded['n'] == 1"},
                 {"text_match(string, 'a')"},
                 {"text_match(string, 'a') and number < 1"},
                 {"json['n'] == 1"},
                 {"string like '%a%'"}});
}

// element_filter orders its conditions by the type of the elements.
TEST_F(ConditionOrderTest, ElementTypeDecides) {
    const auto match =
        Parse("match_any(structs, $[string] == 'a' && $[number] == 1)");
    EXPECT_EQ(Order(match->inputs().at(0)), (std::vector<size_t>{1, 0}));
}

}  // namespace
}  // namespace milvus
