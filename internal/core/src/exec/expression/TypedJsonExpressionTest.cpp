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
#include <google/protobuf/text_format.h>

#include "exec/expression/ExprBatchTestUtils.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "query/PlanProto.h"
#include "segcore/SegmentGrowing.h"
#include "test_utils/DataGen.h"
#include "test_utils/storage_test_utils.h"

namespace milvus {
namespace {

class TypedJsonExpressionTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        schema_ = std::make_shared<Schema>();
        field_id_ = schema_->AddDebugField("json", DataType::JSON);
        field_ = test::expr_index::JsonField(rows_);
        segment_ = segcore::CreateSealedSegment(schema_);
        segment_->LoadFieldData(files_.Prepare(field_id_, {field_}));
    }

    proto::plan::Expr
    ParseProto(const std::string& expression) {
        proto::plan::Expr out;
        EXPECT_TRUE(
            google::protobuf::TextFormat::ParseFromString(expression, &out));
        return out;
    }

    std::string
    Column(const std::string& key,
           bool index = true,
           bool legacy = false) const {
        const std::string offset = key == "a" ? "1" : "0";
        const std::string prefix =
            "field_id: " + std::to_string(field_id_.get()) +
            " data_type: JSON ";
        if (legacy) {
            return prefix + "nested_path: \"" + key + "\" nested_path: \"" +
                   offset + "\"";
        }
        return prefix + "access_path { steps { object_key: \"" + key +
               "\" } steps { " +
               (index ? "array_index: " + offset
                      : "object_key: \"" + offset + "\"") +
               " } }";
    }

    expr::TypedExprPtr
    Parse(const std::string& text) {
        return query::ProtoParser(schema_).ParseExprs(ParseProto(text));
    }

    void
    Check(const expr::TypedExprPtr& expression,
          const std::vector<int>& matches,
          const std::vector<int>& valid,
          const segcore::SegmentInternalInterface* segment = nullptr) {
        if (!segment) {
            segment = segment_.get();
        }
        for (int batch : {1, 3, 64}) {
            test::ExprBatchSizeGuard guard(batch);
            auto output =
                test::EvalExprInBatches(expression, segment, rows_.size());
            TargetBitmapView bits(output.result->GetRawData(), rows_.size());
            TargetBitmapView validity(output.result->GetValidRawData(),
                                      rows_.size());
            for (size_t i = 0; i < rows_.size(); ++i) {
                EXPECT_EQ(
                    validity[i],
                    std::find(valid.begin(), valid.end(), i) != valid.end())
                    << "row " << i;
                EXPECT_EQ(bits[i],
                          std::find(matches.begin(), matches.end(), i) !=
                              matches.end())
                    << "row " << i;
            }
        }
        exec::OffsetVector offsets{8, 2, 0, 1, 3, 4, 5, 6, 7, 0};
        auto context = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, segment, rows_.size(), MAX_TIMESTAMP);
        context->set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext exec_context(context.get());
        auto physical =
            exec::CompileExpressions({expression}, &exec_context, {}, false);
        exec::EvalCtx eval(&exec_context, &offsets);
        VectorPtr result;
        physical[0]->Eval(eval, result);
        auto column = std::dynamic_pointer_cast<ColumnVector>(result);
        ASSERT_NE(column, nullptr);
        ASSERT_EQ(column->size(), offsets.size());
        TargetBitmapView bits(column->GetRawData(), offsets.size());
        TargetBitmapView validity(column->GetValidRawData(), offsets.size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            EXPECT_EQ(validity[i],
                      std::find(valid.begin(), valid.end(), offsets[i]) !=
                          valid.end());
            EXPECT_EQ(bits[i],
                      std::find(matches.begin(), matches.end(), offsets[i]) !=
                          matches.end());
        }
    }

    const std::vector<std::string> rows_{
        R"({"a":[0,7],"s":["abc"],"v":[[1,2]]})",
        R"({"a":{"1":7},"s":{"0":"abc"},"v":{"0":[1,2]}})",
        R"({"a":[0,8],"s":["xyz"],"v":[[2,3]]})",
        R"({"a":[0,null],"s":[null],"v":[null]})",
        R"({"a":[],"s":[],"v":[]})",
        R"({"a":null})",
        R"({})",
        R"({"a":[0,{}],"s":[1],"v":[{}]})",
        R"({"a":[0,[]],"s":[[]],"v":[[]]})",
    };
    SchemaPtr schema_;
    FieldId field_id_{0};
    FieldDataPtr field_;
    test::expr_index::RawFieldFiles files_;
    segcore::SegmentSealedUPtr segment_;
};

TEST_F(TypedJsonExpressionTest, ScalarOperatorsPreserveValidityAndNot) {
    for (const auto& [op, matches] :
         std::vector<std::pair<std::string, std::vector<int>>>{
             {"Equal", {0}},
             {"NotEqual", {2}},
             {"GreaterThan", {2}},
             {"GreaterEqual", {0, 2}},
             {"LessThan", {}},
             {"LessEqual", {0}},
         }) {
        SCOPED_TRACE(op);
        const auto text = "unary_range_expr { column_info { " + Column("a") +
                          " } op: " + op + " value { int64_val: 7 } }";
        Check(Parse(text), matches, {0, 2});
        std::vector<int> negated;
        for (int i : {0, 2}) {
            if (std::find(matches.begin(), matches.end(), i) == matches.end())
                negated.push_back(i);
        }
        Check(Parse("unary_expr { op: Not child { " + text + " } }"),
              negated,
              {0, 2});
    }
    Check(Parse("term_expr { column_info { " + Column("a") +
                " } values { int64_val: 7 } values { int64_val: 8 } }"),
          {0, 2},
          {0, 2});
    Check(Parse("binary_range_expr { column_info { " + Column("a") +
                " } lower_value { int64_val: 6 } upper_value { int64_val: 8 } "
                "lower_inclusive: true upper_inclusive: false }"),
          {0},
          {0, 2});
    Check(
        Parse("binary_arith_op_eval_range_expr { column_info { " + Column("a") +
              " } arith_op: Add right_operand { int64_val: 1 } op: Equal value "
              "{ int64_val: 8 } }"),
        {0},
        {0, 2});
}

TEST_F(TypedJsonExpressionTest, ExistsAndEmptyValues) {
    auto exists = "exists_expr { info { " + Column("a") + " } }";
    Check(Parse(exists), {0, 2}, {0, 1, 2, 3, 4, 5, 6, 7, 8});
    Check(Parse("unary_expr { op: Not child { " + exists + " } }"),
          {1, 3, 4, 5, 6, 7, 8},
          {0, 1, 2, 3, 4, 5, 6, 7, 8});
    Check(Parse("exists_expr { info { " + Column("a", false) + " } }"),
          {1},
          {0, 1, 2, 3, 4, 5, 6, 7, 8});
}

TEST_F(TypedJsonExpressionTest, StringsAndArrays) {
    for (const auto& [op, literal] :
         std::vector<std::pair<std::string, std::string>>{
             {"PrefixMatch", "a"},
             {"PostfixMatch", "c"},
             {"InnerMatch", "b"},
             {"Match", "a%c"},
             {"RegexMatch", "a.c"},
         }) {
        SCOPED_TRACE(op);
        Check(Parse("unary_range_expr { column_info { " + Column("s") +
                    " } op: " + op + " value { string_val: \"" + literal +
                    "\" } }"),
              {0},
              {0, 2});
    }
    for (auto op : {"Equal", "NotEqual"}) {
        Check(Parse("unary_range_expr { column_info { " + Column("v") +
                    " } op: " + op +
                    " value { array_val { array { int64_val: 1 } array { "
                    "int64_val: 2 } same_type: true element_type: Int64 } } }"),
              std::string(op) == "Equal" ? std::vector<int>{0}
                                         : std::vector<int>{2, 8},
              {0, 2, 8});
    }
    for (auto op : {"Contains", "ContainsAny", "ContainsAll"}) {
        SCOPED_TRACE(op);
        Check(Parse("json_contains_expr { column_info { " + Column("v") +
                    " } op: " + op +
                    " elements { int64_val: 1 } elements_same_type: true }"),
              {0},
              {0, 2, 8});
    }
    Check(
        Parse("binary_arith_op_eval_range_expr { column_info { " + Column("v") +
              " } arith_op: ArrayLength right_operand { int64_val: 0 } op: "
              "Equal value { int64_val: 2 } }"),
        {0, 2},
        {0, 2, 8});
}

TEST_F(TypedJsonExpressionTest, MixedContainsUsesTypedDOMTraversal) {
    for (auto op : {"ContainsAny", "ContainsAll"}) {
        auto expression =
            Parse("json_contains_expr { column_info { " + Column("v") +
                  " } op: " + op +
                  " elements { int64_val: 1 } elements { string_val: "
                  "\"absent\" } elements_same_type: false }");
        Check(expression,
              std::string(op) == "ContainsAny" ? std::vector<int>{0}
                                               : std::vector<int>{},
              {0, 2, 8});
    }
}

TEST_F(TypedJsonExpressionTest, LegacyAndTypedCacheSignaturesAreDistinct) {
    const auto make = [&](bool index, bool legacy) {
        return Parse("unary_range_expr { column_info { " +
                     Column("a", index, legacy) +
                     " } op: Equal value { int64_val: 7 } }");
    };
    auto legacy = make(false, true), key = make(false, false),
         index = make(true, false);
    EXPECT_NE(legacy->ToString(), key->ToString());
    EXPECT_NE(key->ToString(), index->ToString());
    EXPECT_NE(legacy->ToString(), index->ToString());
    for (int round = 0; round < 2; ++round) {
        Check(legacy, {0, 1}, {0, 1, 2});
        Check(key, {1}, {1});
        Check(index, {0}, {0, 2});
    }
}

TEST_F(TypedJsonExpressionTest, GrowingNullableRowsPreserveValidity) {
    auto schema = std::make_shared<Schema>();
    auto json = schema->AddDebugField("json", DataType::JSON, true);
    ASSERT_EQ(json, field_id_);
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto dataset = segcore::DataGen(schema, rows_.size());
    for (auto& field : *dataset.raw_->mutable_fields_data()) {
        if (field.field_id() != json.get()) {
            continue;
        }
        auto* scalars = field.mutable_scalars();
        scalars->mutable_json_data()->clear_data();
        scalars->clear_valid_data();
        for (size_t i = 0; i < rows_.size(); ++i) {
            scalars->mutable_json_data()->add_data(rows_[i]);
            scalars->add_valid_data(i != 0);
        }
    }
    auto growing = segcore::CreateGrowingSegment(schema, empty_index_meta);
    auto offset = growing->PreInsert(rows_.size());
    growing->Insert(offset,
                    rows_.size(),
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.SharedRaw());
    auto equal =
        ParseProto("unary_range_expr { column_info { " + Column("a") +
                   " nullable: true } op: Equal value { int64_val: 7 } }");
    Check(query::ProtoParser(schema).ParseExprs(equal), {}, {2}, growing.get());
    auto exists = ParseProto("exists_expr { info { " + Column("a") +
                             " nullable: true } }");
    Check(query::ProtoParser(schema).ParseExprs(exists),
          {2},
          {0, 1, 2, 3, 4, 5, 6, 7, 8},
          growing.get());
}

TEST_F(TypedJsonExpressionTest, NumericStepsBypassLegacyIndexes) {
    auto indexed = segcore::CreateSealedSegment(schema_);
    indexed->LoadFieldData(files_.Prepare(field_id_, {field_}));
    auto opened = test::expr_index::BuildIndex(
        field_id_,
        DataType::JSON,
        index::INVERTED_INDEX_TYPE,
        {field_},
        {{JSON_PATH, "/a/1"}, {JSON_CAST_TYPE, "DOUBLE"}});
    test::expr_index::InstallIndex(
        *indexed, field_id_, DataType::JSON, std::move(opened));
    for (bool is_index : {false, true}) {
        auto expression =
            Parse("unary_range_expr { column_info { " + Column("a", is_index) +
                  " } op: Equal value { int64_val: 7 } }");
        EXPECT_FALSE(test::CanExprExecuteAllAtOnce(
            expression, indexed.get(), rows_.size()));
        Check(expression,
              is_index ? std::vector<int>{0} : std::vector<int>{1},
              is_index ? std::vector<int>{0, 2} : std::vector<int>{1},
              indexed.get());
        auto exists =
            Parse("exists_expr { info { " + Column("a", is_index) + " } }");
        EXPECT_FALSE(
            test::CanExprExecuteAllAtOnce(exists, indexed.get(), rows_.size()));
        Check(exists,
              is_index ? std::vector<int>{0, 2} : std::vector<int>{1},
              {0, 1, 2, 3, 4, 5, 6, 7, 8},
              indexed.get());
    }
}

TEST_F(TypedJsonExpressionTest, NonNumericKeysRetainLegacyIndex) {
    const std::vector<std::string> rows{R"({"safe":{"value":7}})",
                                        R"({"safe":{"value":8}})"};
    auto field = test::expr_index::JsonField(rows);
    auto indexed = segcore::CreateSealedSegment(schema_);
    indexed->LoadFieldData(files_.Prepare(field_id_, {field}));
    auto opened = test::expr_index::BuildIndex(
        field_id_,
        DataType::JSON,
        index::INVERTED_INDEX_TYPE,
        {field},
        {{JSON_PATH, "/safe/value"}, {JSON_CAST_TYPE, "DOUBLE"}});
    test::expr_index::InstallIndex(
        *indexed, field_id_, DataType::JSON, std::move(opened));
    auto expression = Parse(
        "unary_range_expr { column_info { field_id: " +
        std::to_string(field_id_.get()) +
        " data_type: JSON access_path { steps { object_key: \"safe\" } steps { "
        "object_key: \"value\" } } } op: Equal value { int64_val: 7 } }");
    EXPECT_TRUE(
        test::CanExprExecuteAllAtOnce(expression, indexed.get(), rows.size()));
    auto evaluated =
        test::EvalExprInBatches(expression, indexed.get(), rows.size());
    TargetBitmapView bits(evaluated.result->GetRawData(), rows.size());
    TargetBitmapView valid(evaluated.result->GetValidRawData(), rows.size());
    EXPECT_TRUE(bits[0]);
    EXPECT_FALSE(bits[1]);
    EXPECT_TRUE(valid[0]);
    EXPECT_TRUE(valid[1]);

    auto exists = Parse(
        "exists_expr { info { field_id: " + std::to_string(field_id_.get()) +
        " data_type: JSON access_path { steps { object_key: \"safe\" } steps { "
        "object_key: \"value\" } } } }");
    EXPECT_TRUE(
        test::CanExprExecuteAllAtOnce(exists, indexed.get(), rows.size()));
    auto exists_result =
        test::EvalExprInBatches(exists, indexed.get(), rows.size());
    TargetBitmapView exists_bits(exists_result.result->GetRawData(),
                                 rows.size());
    TargetBitmapView exists_valid(exists_result.result->GetValidRawData(),
                                  rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_TRUE(exists_bits[i]);
        EXPECT_TRUE(exists_valid[i]);
    }
}

TEST_F(TypedJsonExpressionTest, RejectUnsupportedTypedOperators) {
    for (auto text : {
             "null_expr { column_info { " + Column("a") + " } op: IsNull }",
             "column_expr { info { " + Column("a") + " } }",
             "bloom_filter_expr { column_info { " + Column("a") + " } }",
         }) {
        try {
            query::ProtoParser(schema_).ParseExprs(
                ParseProto(text), query::ProtoParser::TypeIsAny);
            FAIL() << "unsupported typed operator must fail before execution";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::NotImplemented);
        }
    }
}

}  // namespace
}  // namespace milvus
