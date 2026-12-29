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
#include "exec/expression/UnaryExpr.h"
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
          const segcore::SegmentInternalInterface* segment = nullptr,
          int64_t row_count = -1) {
        if (row_count < 0) {
            row_count = rows_.size();
        }
        if (!segment) {
            segment = segment_.get();
        }
        for (int batch : {1, 3, 64}) {
            test::ExprBatchSizeGuard guard(batch);
            auto output =
                test::EvalExprInBatches(expression, segment, row_count);
            TargetBitmapView bits(output.result->GetRawData(), row_count);
            TargetBitmapView validity(output.result->GetValidRawData(),
                                      row_count);
            for (size_t i = 0; i < row_count; ++i) {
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
        exec::OffsetVector offsets;
        for (int64_t i = row_count; i > 0; --i) {
            offsets.push_back(i - 1);
        }
        offsets.push_back(0);
        offsets.push_back(row_count - 1);
        auto context = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, segment, row_count, MAX_TIMESTAMP);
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

    std::pair<ColumnVectorPtr, uint64_t>
    EvaluateWithFeatures(const expr::TypedExprPtr& expression,
                         const segcore::SegmentInternalInterface* segment,
                         int64_t row_count) {
        test::ExprBatchSizeGuard batch(row_count);
        query::PlanOptions options;
        options.feature_recorder = std::make_shared<FeatureRecorder>();
        auto context = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, segment, row_count, MAX_TIMESTAMP, 0, 0, options);
        context->set_read_schema(schema_);
        context->set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext exec_context(context.get());
        auto physical =
            exec::CompileExpressions({expression}, &exec_context, {}, false);
        exec::EvalCtx eval(&exec_context);
        VectorPtr output;
        physical[0]->Eval(eval, output);
        return {std::dynamic_pointer_cast<ColumnVector>(output),
                options.feature_recorder->Bits()};
    }

    bool
    HasFeature(uint64_t bits, FeatureBit feature) {
        return (bits & (uint64_t{1} << static_cast<uint32_t>(feature))) != 0;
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

TEST_F(TypedJsonExpressionTest, LiteralMembershipInTypedArray) {
    for (bool index : {false, true}) {
        const auto text = "term_expr { column_info { " + Column("v", index) +
                          " } is_in_field: true values { int64_val: 1 } }";
        Check(Parse(text),
              index ? std::vector<int>{0} : std::vector<int>{1},
              index ? std::vector<int>{0, 2, 8} : std::vector<int>{1});
    }
}

TEST_F(TypedJsonExpressionTest, RootArrayAndNumericObjectKey) {
    const std::vector<std::string> rows{
        "[10,20]", R"({"1":20})", "[10,30]", "[]", "[10,null]"};
    auto segment = segcore::CreateSealedSegment(schema_);
    segment->LoadFieldData(
        files_.Prepare(field_id_, {test::expr_index::JsonField(rows)}));
    for (bool index : {false, true}) {
        const auto column = "field_id: " + std::to_string(field_id_.get()) +
                            " data_type: JSON access_path { steps { " +
                            (index ? "array_index: 1" : "object_key: \"1\"") +
                            " } }";
        const auto text = "unary_range_expr { column_info { " + column +
                          " } op: Equal value { int64_val: 20 } }";
        Check(Parse(text),
              index ? std::vector<int>{0} : std::vector<int>{1},
              index ? std::vector<int>{0, 2} : std::vector<int>{1},
              segment.get(),
              rows.size());
    }
}

TEST_F(TypedJsonExpressionTest, PreciseIntegersAndBigintFallback) {
    const std::vector<std::string> rows{R"({"a":[0,9007199254740992]})",
                                        R"({"a":[0,9007199254740993]})",
                                        R"({"a":[0,9007199254740994]})",
                                        R"({"a":[0,18446744073709551616]})",
                                        R"({"a":[0,null]})",
                                        R"({"a":{"1":9007199254740993}})"};
    auto segment = segcore::CreateSealedSegment(schema_);
    segment->LoadFieldData(
        files_.Prepare(field_id_, {test::expr_index::JsonField(rows)}));
    Json big{simdjson::padded_string(rows[3])};
    JsonPath path(JsonPath::Steps{std::string("a"), int64_t{1}});
    EXPECT_EQ(big.at_numeric(path).error(), simdjson::BIGINT_ERROR);
    for (const auto& [op, matches] :
         std::vector<std::pair<std::string, std::vector<int>>>{
             {"Equal", {1}},
             {"NotEqual", {0, 2, 3}},
             {"GreaterThan", {2, 3}}}) {
        const auto text = "unary_range_expr { column_info { " + Column("a") +
                          " } op: " + op +
                          " value { int64_val: 9007199254740993 } }";
        Check(Parse(text), matches, {0, 1, 2, 3}, segment.get(), rows.size());
    }
    const auto range = "binary_range_expr { column_info { " + Column("a") +
                       " } lower_value { int64_val: 9007199254740993 } "
                       "upper_value { int64_val: 9007199254740994 } "
                       "lower_inclusive: true upper_inclusive: false }";
    Check(Parse(range), {1}, {0, 1, 2, 3}, segment.get(), rows.size());
    Check(Parse("unary_expr { op: Not child { " + range + " } }"),
          {0, 2, 3},
          {0, 1, 2, 3},
          segment.get(),
          rows.size());
}

TEST_F(TypedJsonExpressionTest, SealedNullableAndEmptyJsonRows) {
    auto schema = std::make_shared<Schema>();
    const auto field_id = schema->AddDebugField("json", DataType::JSON, true);
    ASSERT_EQ(field_id, field_id_);
    const std::vector<std::string> rows{R"({"a":[0,7]})",
                                        "",
                                        R"("")",
                                        R"({"a":[0,7]})",
                                        R"({"a":[0,8]})",
                                        R"({"a":[0,null]})",
                                        "{}"};
    const uint8_t validity =
        0x7e;  // SQL NULL in row 0; both empty encodings remain valid rows.
    auto field = test::expr_index::JsonField(rows, true, &validity);
    auto segment = segcore::CreateSealedSegment(schema);
    segment->LoadFieldData(files_.Prepare(field_id, {field}));
    auto parse = [&](const std::string& text) {
        return query::ProtoParser(schema).ParseExprs(ParseProto(text));
    };
    for (const auto& op : {"Equal", "NotEqual"}) {
        const auto text = "unary_range_expr { column_info { " + Column("a") +
                          " nullable: true } op: " + op +
                          " value { int64_val: 7 } }";
        Check(parse(text),
              std::string(op) == "Equal" ? std::vector<int>{3}
                                         : std::vector<int>{4},
              {3, 4},
              segment.get(),
              rows.size());
        Check(parse("unary_expr { op: Not child { " + text + " } }"),
              std::string(op) == "Equal" ? std::vector<int>{4}
                                         : std::vector<int>{3},
              {3, 4},
              segment.get(),
              rows.size());
    }
    auto exists = "exists_expr { info { " + Column("a") + " nullable: true } }";
    Check(parse(exists),
          {3, 4},
          {0, 1, 2, 3, 4, 5, 6},
          segment.get(),
          rows.size());
    Check(parse("unary_expr { op: Not child { " + exists + " } }"),
          {0, 1, 2, 5, 6},
          {0, 1, 2, 3, 4, 5, 6},
          segment.get(),
          rows.size());
}

TEST_F(TypedJsonExpressionTest, NgramRefinesCandidatesAndRejectsNumericPaths) {
    const std::vector<std::string> rows{
        R"({"safe":{"str":"ab--bc"},"a":["ab--bc"]})",
        R"({"safe":{"str":"bc--ab"},"a":{"0":"ab--bc"}})",
        R"({"safe":{"str":"ab-only"},"a":["bc--ab"]})",
        R"({"safe":{"str":"abbc"},"a":{"0":"bc--ab"}})"};
    auto field = test::expr_index::JsonField(rows);
    const auto prefix =
        "field_id: " + std::to_string(field_id_.get()) + " data_type: JSON ";
    const auto safe = prefix +
                      "access_path { steps { object_key: \"safe\" } steps { "
                      "object_key: \"str\" } }";
    const auto array =
        prefix +
        "access_path { steps { object_key: \"a\" } steps { array_index: 0 } }";
    const auto numeric_key = prefix +
                             "access_path { steps { object_key: \"a\" } steps "
                             "{ object_key: \"0\" } }";
    for (const auto& [column, pointer, matches, valid, ngram] :
         std::vector<std::tuple<std::string,
                                std::string,
                                std::vector<int>,
                                std::vector<int>,
                                bool>>{
             {safe, "/safe/str", {0, 3}, {0, 1, 2, 3}, true},
             {array, "/a/0", {0}, {0, 2}, false},
             {numeric_key, "/a/0", {1}, {1, 3}, false}}) {
        SCOPED_TRACE(column);
        auto segment = segcore::CreateSealedSegment(schema_);
        segment->LoadFieldData(files_.Prepare(field_id_, {field}));
        test::expr_index::InstallIndex(
            *segment,
            field_id_,
            DataType::JSON,
            test::expr_index::BuildIndex(field_id_,
                                         DataType::JSON,
                                         index::NGRAM_INDEX_TYPE,
                                         {field},
                                         {{JSON_PATH, pointer},
                                          {JSON_CAST_TYPE, "VARCHAR"},
                                          {index::MIN_GRAM, 2},
                                          {index::MAX_GRAM, 2}},
                                         DataType::NONE,
                                         false,
                                         true));
        const auto expression =
            Parse("unary_range_expr { column_info { " + column +
                  " } op: Match value { string_val: \"%ab%bc%\" } }");
        auto [result, bits] =
            EvaluateWithFeatures(expression, segment.get(), rows.size());
        EXPECT_EQ(HasFeature(bits, FeatureBit::FilterPathNgramIndex), ngram);
        EXPECT_EQ(HasFeature(bits, FeatureBit::ScalarIndexNgram), ngram);
        EXPECT_FALSE(HasFeature(bits, FeatureBit::FilterIndexDeclined));
        Check(expression, matches, valid, segment.get(), rows.size());
        // Both "ab" and "bc" occur in the reversed row. Exact LIKE ordering
        // must reject it after candidate generation, not accept the gram intersection.
        ASSERT_NE(result, nullptr);
        TargetBitmapView values(result->GetRawData(), rows.size());
        EXPECT_FALSE(values[ngram ? 1 : 3]);
    }
}

TEST_F(TypedJsonExpressionTest, RejectUnsupportedTypedOperators) {
    for (auto text : {
             "null_expr { column_info { " + Column("a") + " } op: IsNull }",
             "column_expr { info { " + Column("a") + " } }",
             "bloom_filter_expr { column_info { " + Column("a") + " } }",
             "unary_range_expr { column_info { " + Column("s") +
                 " } op: TextMatch value { string_val: \"abc\" } }",
             "compare_expr { left_column_info { " + Column("a") +
                 " } right_column_info { " + Column("a", false) +
                 " } op: Equal }",
             "call_expr { function_name: \"unknown\" function_parameters { "
             "column_expr { info { " +
                 Column("a") + " } } } }",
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
