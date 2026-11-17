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

// Selection, reordering, and end-to-end execution tests for multiple scalar
// indexes on a single field.

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "ExprBatchTestUtils.h"
#include "ExprIndexIntegrationTestUtils.h"
#include "common/FeatureBits.h"
#include "common/FieldData.h"
#include "common/Types.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/expression/LikeConjunctExpr.h"
#include "exec/expression/ValueLookupSource.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/INgramReader.h"
#include "pb/plan.pb.h"
#include "query/PlanNode.h"
#include "segcore/SegmentSealed.h"
#include "segcore/indexing/FieldIndexCapability.h"
#include "test_utils/GenExprProto.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;

namespace {

using milvus::test::expr_index::BuildIndex;
using milvus::test::expr_index::InstallIndex;
using milvus::test::expr_index::OpenedIndex;
using milvus::test::expr_index::RawFieldFiles;

const std::vector<std::string> kVarCharValues = {
    /* 0 */ "prefix_alpha",
    /* 1 */ "other_alpha",
    /* 2 */ "prefix_beta",
    /* 3 */ "other_beta",
    /* 4 */ "prefix_gamma",
    /* 5 */ "other_gamma",
    /* 6 */ "prefix_beta",
    /* 7 */ "other_delta",
    /* 8 */ "prefix_epsilon",
    /* 9 */ "other_epsilon",
};

const std::vector<int64_t> kInt64Values = {
    10, 20, 30, 40, 40, 50, 60, 70, 80, 90};

void
ExpectHitRows(const ColumnVectorPtr& result,
              const std::vector<size_t>& expected_rows,
              const std::string& what) {
    ASSERT_NE(result, nullptr) << what;
    TargetBitmapView values(result->GetRawData(), result->size());
    for (size_t i = 0; i < result->size(); ++i) {
        const bool expected =
            std::find(expected_rows.begin(), expected_rows.end(), i) !=
            expected_rows.end();
        EXPECT_EQ(values[i], expected) << what << ": row " << i;
    }
}

void
ExpectSameFilterResult(const ColumnVectorPtr& raw,
                       const ColumnVectorPtr& indexed,
                       const std::string& what) {
    ASSERT_NE(raw, nullptr) << what;
    ASSERT_NE(indexed, nullptr) << what;
    ASSERT_EQ(raw->size(), indexed->size()) << what;
    TargetBitmapView raw_values(raw->GetRawData(), raw->size());
    TargetBitmapView raw_valid(raw->GetValidRawData(), raw->size());
    TargetBitmapView index_values(indexed->GetRawData(), indexed->size());
    TargetBitmapView index_valid(indexed->GetValidRawData(), indexed->size());
    int64_t raw_hits = 0;
    int64_t index_hits = 0;
    for (size_t i = 0; i < raw->size(); ++i) {
        EXPECT_EQ(index_valid[i], raw_valid[i]) << what << ": row " << i;
        EXPECT_EQ(index_values[i], raw_values[i]) << what << ": row " << i;
        raw_hits += raw_valid[i] && raw_values[i];
        index_hits += index_valid[i] && index_values[i];
    }
    EXPECT_EQ(index_hits, raw_hits) << what;
}

ColumnVectorPtr
EvaluateFilter(const expr::TypedExprPtr& filter_expr,
               const segcore::SegmentInternalInterface* segment,
               int64_t row_count) {
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       filter_expr);
    return milvus::test::gen_filter_res(
        plan.get(), segment, row_count, MAX_TIMESTAMP);
}

ColumnVectorPtr
EvaluateWithFeatures(const SchemaPtr& schema,
                     const segcore::SegmentInternalInterface* segment,
                     int64_t row_count,
                     const expr::TypedExprPtr& filter_expr,
                     uint64_t& out_bits) {
    query::PlanOptions opts;
    opts.feature_recorder = std::make_shared<FeatureRecorder>();
    auto qc = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, row_count, MAX_TIMESTAMP, 0, 0, opts);
    qc->set_read_schema(schema);
    qc->set_read_snapshot(segment->CaptureReadSnapshot());
    exec::ExecContext ec(qc.get());
    auto compiled = exec::CompileExpressions({filter_expr}, &ec, {}, false);
    EXPECT_EQ(compiled.size(), 1u);
    exec::EvalCtx eval_ctx(&ec);
    VectorPtr out;
    compiled[0]->Eval(eval_ctx, out);
    out_bits = opts.feature_recorder->Bits();
    return std::dynamic_pointer_cast<ColumnVector>(out);
}

bool
HasFeatureBit(uint64_t bits, FeatureBit bit) {
    return (bits & (uint64_t{1} << static_cast<uint32_t>(bit))) != 0;
}

std::string
RenderReorderedAnd(const SchemaPtr& schema,
                   const segcore::SegmentInternalInterface* segment,
                   int64_t row_count,
                   const expr::TypedExprPtr& lhs,
                   const expr::TypedExprPtr& rhs) {
    auto conj = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, lhs, rhs);
    auto qc = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, segment, row_count, MAX_TIMESTAMP);
    qc->set_read_schema(schema);
    qc->set_read_snapshot(segment->CaptureReadSnapshot());
    exec::ExecContext ec(qc.get());
    auto compiled = exec::CompileExpressions({conj}, &ec, {}, false);
    EXPECT_EQ(compiled.size(), 1u);
    return compiled[0]->ToString();
}

void
InstallIndexWithId(segcore::SegmentSealed& segment,
                   FieldId field_id,
                   DataType field_type,
                   int64_t index_id,
                   OpenedIndex opened,
                   std::map<std::string, std::string> extra_params = {},
                   DataType element_type = DataType::NONE) {
    segcore::LoadIndexInfo info{};
    info.field_id = field_id.get();
    info.field_type = field_type;
    info.element_type = element_type;
    info.index_id = index_id;
    info.index_engine_version = 3;
    info.index_family = opened.family;
    info.index_value_type = opened.reader->ValueType();
    info.index_caps = opened.caps;
    info.num_rows = opened.reader->Count();
    for (const auto& [key, value] : opened.params.items()) {
        info.index_params.emplace(
            key, value.is_string() ? value.get<std::string>() : value.dump());
    }
    for (auto& [key, value] : extra_params) {
        info.index_params.emplace(std::move(key), std::move(value));
    }
    info.index = std::move(opened.index);
    info.load_resource_request = LoadResourceRequest{};
    segment.LoadIndex(info);
}

proto::plan::GenericValue
Int64Literal(int64_t value) {
    proto::plan::GenericValue val;
    val.set_int64_val(value);
    return val;
}

proto::plan::GenericValue
StringLiteral(std::string value) {
    proto::plan::GenericValue val;
    val.set_string_val(std::move(value));
    return val;
}

IndexCapabilityEntry
MakeCapEntry(FieldId field_id,
             int64_t id,
             const char* family,
             DataType value_type,
             index::ReaderCaps caps,
             size_t min_gram = 0) {
    IndexCapabilityEntry entry{
        IndexKey{field_id, IndexIdentity::PreBuiltIndex(id)}};
    entry.family = family;
    entry.value_type = value_type;
    entry.caps = caps;
    entry.params.ngram.min_gram = min_gram;
    return entry;
}

std::vector<int64_t>
CandidateIds(const exec::ExecPathDecision& decision) {
    std::vector<int64_t> ids;
    ids.reserve(decision.candidates.size());
    for (const auto& key : decision.candidates) {
        ids.push_back(std::stoll(key.identity.ToString()));
    }
    return ids;
}

}  // namespace

// Pure-memory metadata selection table covering family priorities, whole-array
// bitmap exclusion, NGRAM min_gram / offset-input gates, null-reader nesting,
// and cheap value-lookup requirements.
TEST(MultiScalarIndexExprTest, DetermineExecPathSelectionMatrix) {
    constexpr FieldId kField(100);
    const index::ReaderCaps kExactPred{.predicate = true, .exact = true};
    const index::ReaderCaps kExactPattern{.pattern_match = true, .exact = true};
    const index::ReaderCaps kNgramCaps{.ngram_candidates = true,
                                       .exact = false};

    // 1. Predicate priority: equality prefers bitmap > inverted > sort;
    //    ordered range prefers sort > inverted > bitmap; whole-array skips bitmap.
    {
        FieldIndexCapability caps(
            kField,
            {MakeCapEntry(kField, 10, "inverted", DataType::INT64, kExactPred),
             MakeCapEntry(kField, 11, "bitmap", DataType::INT64, kExactPred),
             MakeCapEntry(kField, 12, "sort", DataType::INT64, kExactPred)});

        exec::ExprIndexRequirement eq{
            .field_id = kField,
            .reader = exec::RequiredReader::Predicate,
            .value_type = DataType::INT64,
        };
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(eq, caps)),
                  (std::vector<int64_t>{11, 10, 12}));

        auto range = eq;
        range.is_range = true;
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(range, caps)),
                  (std::vector<int64_t>{12, 10, 11}));

        auto whole_array = eq;
        whole_array.is_whole_array = true;
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(whole_array, caps)),
                  (std::vector<int64_t>{10, 12}));
    }

    // 2. Pattern matching priority, inverted exclusion, and candidate order.
    {
        FieldIndexCapability caps(
            kField,
            {MakeCapEntry(
                 kField, 20, "inverted", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(kField, 21, "sort", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 22, "bitmap", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 23, "marisa", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 24, "fmindex", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 25, "ngram", DataType::VARCHAR, kNgramCaps, 3)});

        struct PatternCase {
            index::PatternOp op;
            const char* pattern;
            std::vector<int64_t> expected_ids;
        };
        const std::vector<PatternCase> cases = {
            // PrefixMatch: sort/marisa > inverted > fmindex > bitmap > ngram
            {index::PatternOp::PrefixMatch, "abc", {21, 23, 20, 24, 22, 25}},
            // InnerMatch/PostfixMatch: fmindex > ngram > bitmap/marisa > sort
            // (inverted does not support InnerMatch/PostfixMatch/RegexMatch)
            {index::PatternOp::InnerMatch, "abc", {24, 25, 22, 23, 21}},
            {index::PatternOp::PostfixMatch, "abc", {24, 25, 22, 23, 21}},
            // Match/RegexMatch: ngram > fmindex > bitmap/marisa > sort/inverted
            {index::PatternOp::Match, "%abc%", {25, 24, 22, 23, 20, 21}},
            {index::PatternOp::RegexMatch, "abc", {25, 24, 22, 23, 21}},
        };
        for (const auto& tc : cases) {
            exec::ExprIndexRequirement req{
                .field_id = kField,
                .reader = exec::RequiredReader::PatternMatch,
                .value_type = DataType::VARCHAR,
                .accepts_candidates = true,
                .has_pattern = true,
                .pattern_op = tc.op,
                .pattern = tc.pattern,
            };
            const auto decision = exec::DetermineExecPath(req, caps);
            EXPECT_EQ(decision.path, exec::ExprExecPath::ScalarIndex);
            EXPECT_EQ(CandidateIds(decision), tc.expected_ids);
        }
    }

    // 3. NGRAM min_gram pre-pin filter (single and multi-NGRAM) & offset input.
    {
        FieldIndexCapability caps(
            kField,
            {MakeCapEntry(
                 kField, 30, "ngram", DataType::VARCHAR, kNgramCaps, 4),
             MakeCapEntry(
                 kField, 31, "ngram", DataType::VARCHAR, kNgramCaps, 2)});
        exec::ExprIndexRequirement req{
            .field_id = kField,
            .reader = exec::RequiredReader::PatternMatch,
            .value_type = DataType::VARCHAR,
            .has_pattern = true,
            .pattern_op = index::PatternOp::InnerMatch,
            .pattern = "a",
        };
        auto too_short = exec::DetermineExecPath(req, caps);
        EXPECT_EQ(too_short.path, exec::ExprExecPath::RawData);
        EXPECT_TRUE(too_short.candidates.empty());

        req.pattern = "abc";
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(req, caps)),
                  (std::vector<int64_t>{31}));

        req.has_offset_input = true;
        EXPECT_EQ(exec::DetermineExecPath(req, caps).path,
                  exec::ExprExecPath::RawData);

        exec::ExprIndexRequirement null_req{
            .field_id = kField,
            .reader = exec::RequiredReader::Null,
            .value_type = DataType::VARCHAR,
            .has_offset_input = true,
        };
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(null_req, caps)),
                  (std::vector<int64_t>{30, 31}));
    }

    // 4. Null reader skips nested entry; ValueLookup requires cheap lookup.
    {
        FieldIndexCapability null_caps(
            kField,
            {MakeCapEntry(kField,
                          40,
                          "inverted",
                          DataType::INT64,
                          {.predicate = true, .nested = true, .exact = false}),
             MakeCapEntry(
                 kField, 41, "inverted", DataType::INT64, kExactPred)});
        exec::ExprIndexRequirement null_req{
            .field_id = kField,
            .reader = exec::RequiredReader::Null,
            .value_type = DataType::INT64,
        };
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(null_req, null_caps)),
                  (std::vector<int64_t>{41}));

        FieldIndexCapability lookup_caps(
            kField,
            {MakeCapEntry(kField,
                          50,
                          "bitmap",
                          DataType::INT64,
                          {.predicate = true,
                           .value_lookup = true,
                           .cheap_value_lookup = false,
                           .exact = true}),
             MakeCapEntry(kField,
                          51,
                          "bitmap",
                          DataType::INT64,
                          {.predicate = true,
                           .value_lookup = true,
                           .cheap_value_lookup = true,
                           .exact = true}),
             MakeCapEntry(kField,
                          52,
                          "sort",
                          DataType::INT64,
                          {.predicate = true,
                           .value_lookup = true,
                           .cheap_value_lookup = true,
                           .exact = true})});
        exec::ExprIndexRequirement lookup_req{
            .field_id = kField,
            .reader = exec::RequiredReader::ValueLookup,
            .value_type = DataType::INT64,
        };
        EXPECT_EQ(
            CandidateIds(exec::DetermineExecPath(lookup_req, lookup_caps)),
            (std::vector<int64_t>{52, 51}));
    }
}

// End-to-end FeatureRecorder verification that equality/IN prefer BITMAP while
// UnaryRange (>) and BinaryRange (BETWEEN) prefer STL_SORT even when the
// preferred family has the larger indexID.
TEST(MultiScalarIndexExprTest, EndToEndEqualityAndRangeFamilyPriority) {
    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);
    auto str_fid = schema->AddDebugField("varchar_field", DataType::VARCHAR);

    auto int_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_data->FillFieldData(kInt64Values.data(), kInt64Values.size());
    auto str_data = milvus::test::expr_index::StringField(kVarCharValues);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(int_fid, {int_data}));
    segment->LoadFieldData(files.Prepare(str_fid, {str_data}));

    // INT64: BITMAP gets smaller id (40), STL_SORT gets larger id (41).
    InstallIndexWithId(*segment,
                       int_fid,
                       DataType::INT64,
                       40,
                       BuildIndex(int_fid,
                                  DataType::INT64,
                                  milvus::index::BITMAP_INDEX_TYPE,
                                  {int_data}));
    InstallIndexWithId(*segment,
                       int_fid,
                       DataType::INT64,
                       41,
                       BuildIndex(int_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {int_data}));
    // VARCHAR: INVERTED gets smaller id (30), BITMAP gets larger id (31).
    InstallIndexWithId(*segment,
                       str_fid,
                       DataType::VARCHAR,
                       30,
                       BuildIndex(str_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {str_data}));
    InstallIndexWithId(*segment,
                       str_fid,
                       DataType::VARCHAR,
                       31,
                       BuildIndex(str_fid,
                                  DataType::VARCHAR,
                                  milvus::index::BITMAP_INDEX_TYPE,
                                  {str_data}));

    // INT64 Equal & Term IN -> BITMAP
    uint64_t bits = 0;
    auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::Equal,
        Int64Literal(40));
    ExpectHitRows(
        EvaluateWithFeatures(
            schema, segment.get(), kInt64Values.size(), eq_expr, bits),
        {3, 4},
        "INT64 == 40");
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexBitmap));
    EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexStlSort));

    auto in_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        std::vector<proto::plan::GenericValue>{Int64Literal(30),
                                               Int64Literal(90)},
        false);
    ExpectHitRows(
        EvaluateWithFeatures(
            schema, segment.get(), kInt64Values.size(), in_expr, bits),
        {2, 9},
        "INT64 IN [30, 90]");
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexBitmap));
    EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexStlSort));

    // INT64 UnaryRange (>) & BinaryRange (BETWEEN) -> STL_SORT
    auto gt_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(45));
    ExpectHitRows(
        EvaluateWithFeatures(
            schema, segment.get(), kInt64Values.size(), gt_expr, bits),
        {5, 6, 7, 8, 9},
        "INT64 > 45");
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexStlSort));
    EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexBitmap));

    auto between_expr = std::make_shared<expr::BinaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        Int64Literal(25),
        Int64Literal(65),
        true,
        true);
    ExpectHitRows(
        EvaluateWithFeatures(
            schema, segment.get(), kInt64Values.size(), between_expr, bits),
        {2, 3, 4, 5, 6},
        "INT64 BETWEEN 25 AND 65");
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexStlSort));
    EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexBitmap));

    // VARCHAR Equal -> BITMAP over INVERTED
    auto str_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(str_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        StringLiteral("prefix_beta"));
    ExpectHitRows(
        EvaluateWithFeatures(
            schema, segment.get(), kVarCharValues.size(), str_eq, bits),
        {2, 6},
        "VARCHAR == prefix_beta");
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexBitmap));
    EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexInverted));
}

TEST(MultiScalarIndexExprTest, VarCharInvertedAndNgramAndNgramOnlyFallback) {
    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto field_data = milvus::test::expr_index::StringField(kVarCharValues);

    RawFieldFiles raw_files;
    auto raw_segment = CreateSealedSegment(schema);
    raw_segment->LoadFieldData(raw_files.Prepare(varchar_fid, {field_data}));

    RawFieldFiles both_files;
    auto both_segment = CreateSealedSegment(schema);
    both_segment->LoadFieldData(both_files.Prepare(varchar_fid, {field_data}));
    InstallIndexWithId(*both_segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       3101,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {field_data}));
    InstallIndexWithId(*both_segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       3102,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 4}}));

    const auto capability =
        both_segment->ResolveIndexCapability(nullptr, varchar_fid);
    ASSERT_EQ(capability.entries().size(), 2u);
    EXPECT_TRUE(capability.entries()[0].caps.predicate);
    EXPECT_TRUE(capability.entries()[1].caps.ngram_candidates);

    auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        StringLiteral("prefix_beta"));
    auto prefix_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::PrefixMatch,
        StringLiteral("prefix"));
    auto inner_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        StringLiteral("beta"));

    auto raw_eq =
        EvaluateFilter(eq_expr, raw_segment.get(), kVarCharValues.size());
    ExpectHitRows(raw_eq, {2, 6}, "Equal");
    ExpectSameFilterResult(
        raw_eq,
        EvaluateFilter(eq_expr, both_segment.get(), kVarCharValues.size()),
        "Equal over INVERTED+NGRAM");
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        eq_expr, both_segment.get(), kVarCharValues.size()));

    ExpectSameFilterResult(
        EvaluateFilter(prefix_expr, raw_segment.get(), kVarCharValues.size()),
        EvaluateFilter(prefix_expr, both_segment.get(), kVarCharValues.size()),
        "PrefixMatch over INVERTED+NGRAM");
    ExpectSameFilterResult(
        EvaluateFilter(inner_expr, raw_segment.get(), kVarCharValues.size()),
        EvaluateFilter(inner_expr, both_segment.get(), kVarCharValues.size()),
        "InnerMatch over INVERTED+NGRAM");

    // NGRAM-only field must fall back to raw data on Equal.
    RawFieldFiles ngram_files;
    auto ngram_only = CreateSealedSegment(schema);
    ngram_only->LoadFieldData(ngram_files.Prepare(varchar_fid, {field_data}));
    InstallIndexWithId(*ngram_only,
                       varchar_fid,
                       DataType::VARCHAR,
                       3111,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 4}}));
    ExpectSameFilterResult(
        raw_eq,
        EvaluateFilter(eq_expr, ngram_only.get(), kVarCharValues.size()),
        "Equal over NGRAM-only");
    EXPECT_FALSE(milvus::test::CanExprExecuteAllAtOnce(
        eq_expr, ngram_only.get(), kVarCharValues.size()));
}

TEST(MultiScalarIndexExprTest, Int64StlSortAndInvertedBothOrderings) {
    auto schema = std::make_shared<Schema>();
    auto int64_fid = schema->AddDebugField("int64_field", DataType::INT64);
    auto field_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    field_data->FillFieldData(kInt64Values.data(), kInt64Values.size());

    RawFieldFiles raw_files;
    auto raw_segment = CreateSealedSegment(schema);
    raw_segment->LoadFieldData(raw_files.Prepare(int64_fid, {field_data}));

    auto greater_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int64_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(45));
    auto less_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int64_fid, DataType::INT64),
        proto::plan::OpType::LessThan,
        Int64Literal(35));
    auto in_expr = std::make_shared<expr::TermFilterExpr>(
        expr::ColumnInfo(int64_fid, DataType::INT64),
        std::vector<proto::plan::GenericValue>{
            Int64Literal(30), Int64Literal(90), Int64Literal(15)},
        false);

    auto raw_gt =
        EvaluateFilter(greater_expr, raw_segment.get(), kInt64Values.size());
    auto raw_lt =
        EvaluateFilter(less_expr, raw_segment.get(), kInt64Values.size());
    auto raw_in =
        EvaluateFilter(in_expr, raw_segment.get(), kInt64Values.size());

    for (const auto [sort_id, inv_id] :
         std::vector<std::pair<int64_t, int64_t>>{{3301, 3302}, {3312, 3311}}) {
        RawFieldFiles indexed_files;
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(indexed_files.Prepare(int64_fid, {field_data}));
        InstallIndexWithId(*seg,
                           int64_fid,
                           DataType::INT64,
                           sort_id,
                           BuildIndex(int64_fid,
                                      DataType::INT64,
                                      milvus::index::ASCENDING_SORT,
                                      {field_data}));
        InstallIndexWithId(*seg,
                           int64_fid,
                           DataType::INT64,
                           inv_id,
                           BuildIndex(int64_fid,
                                      DataType::INT64,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {field_data}));

        const auto cap = seg->ResolveIndexCapability(nullptr, int64_fid);
        ASSERT_EQ(cap.entries().size(), 2u);
        ExpectSameFilterResult(
            raw_gt,
            EvaluateFilter(greater_expr, seg.get(), kInt64Values.size()),
            "> 45");
        ExpectSameFilterResult(
            raw_lt,
            EvaluateFilter(less_expr, seg.get(), kInt64Values.size()),
            "< 35");
        ExpectSameFilterResult(
            raw_in,
            EvaluateFilter(in_expr, seg.get(), kInt64Values.size()),
            "IN");
        EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
            greater_expr, seg.get(), kInt64Values.size()));
        EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
            less_expr, seg.get(), kInt64Values.size()));
        EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
            in_expr, seg.get(), kInt64Values.size()));
    }
}

TEST(MultiScalarIndexExprTest,
     JsonTypedPathsAndNgramSiblingSelectExactPathAndType) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    const std::vector<std::string> json_rows = {
        R"({"a": {"b": 1, "c": 3}, "s": "alpha"})",
        R"({"a": {"b": 2, "c": 4}, "s": "beta"})",
        R"({"a": {"c": 3}, "s": "alpha"})",
        R"({"a": {"b": 1, "c": 5}, "s": "gamma"})",
    };
    auto json_field = milvus::test::expr_index::JsonField(json_rows);

    RawFieldFiles raw_files;
    auto raw_segment = CreateSealedSegment(schema);
    raw_segment->LoadFieldData(raw_files.Prepare(json_fid, {json_field}));

    RawFieldFiles indexed_files;
    auto seg = CreateSealedSegment(schema);
    seg->LoadFieldData(indexed_files.Prepare(json_fid, {json_field}));
    InstallIndexWithId(
        *seg,
        json_fid,
        DataType::JSON,
        3501,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a/c"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/a/c"}, {JSON_CAST_TYPE, "DOUBLE"}});
    InstallIndexWithId(
        *seg,
        json_fid,
        DataType::JSON,
        3502,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a/b"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/a/b"}, {JSON_CAST_TYPE, "DOUBLE"}});
    InstallIndexWithId(*seg,
                       json_fid,
                       DataType::JSON,
                       3503,
                       BuildIndex(json_fid,
                                  DataType::JSON,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {json_field},
                                  {{JSON_PATH, "/a/b"},
                                   {JSON_CAST_TYPE, "VARCHAR"},
                                   {milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 4}}),
                       {{JSON_PATH, "/a/b"}, {JSON_CAST_TYPE, "VARCHAR"}});
    InstallIndexWithId(
        *seg,
        json_fid,
        DataType::JSON,
        3504,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/s"}, {JSON_CAST_TYPE, "VARCHAR"}}),
        {{JSON_PATH, "/s"}, {JSON_CAST_TYPE, "VARCHAR"}});

    ASSERT_EQ(seg->ResolveIndexCapability(nullptr, json_fid).entries().size(),
              4u);

    auto path_b_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a", "b"}),
        proto::plan::OpType::Equal,
        Int64Literal(1));
    auto path_c_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a", "c"}),
        proto::plan::OpType::Equal,
        Int64Literal(3));
    auto path_s_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"s"}),
        proto::plan::OpType::Equal,
        StringLiteral("alpha"));

    auto path_b_res = EvaluateFilter(path_b_expr, seg.get(), json_rows.size());
    ExpectHitRows(path_b_res, {0, 3}, "JSON /a/b == 1");
    ExpectSameFilterResult(
        EvaluateFilter(path_b_expr, raw_segment.get(), json_rows.size()),
        path_b_res,
        "JSON /a/b == 1 vs raw");
    ExpectHitRows(EvaluateFilter(path_c_expr, seg.get(), json_rows.size()),
                  {0, 2},
                  "JSON /a/c == 3");
    ExpectHitRows(EvaluateFilter(path_s_expr, seg.get(), json_rows.size()),
                  {0, 2},
                  "JSON /s == alpha");
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        path_b_expr, seg.get(), json_rows.size()));
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        path_c_expr, seg.get(), json_rows.size()));
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        path_s_expr, seg.get(), json_rows.size()));
}

TEST(MultiScalarIndexExprTest, PostPinFallthroughFmIndexToNgramAndMarisa) {
    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto field_data = milvus::test::expr_index::StringField(kVarCharValues);

    auto make_seg = [&](bool with_ngram, bool with_marisa, RawFieldFiles& f) {
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(f.Prepare(varchar_fid, {field_data}));
        InstallIndexWithId(*seg,
                           varchar_fid,
                           DataType::VARCHAR,
                           7511,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::FMINDEX_INDEX_TYPE,
                                      {field_data}));
        if (with_ngram) {
            InstallIndexWithId(*seg,
                               varchar_fid,
                               DataType::VARCHAR,
                               7513,
                               BuildIndex(varchar_fid,
                                          DataType::VARCHAR,
                                          milvus::index::NGRAM_INDEX_TYPE,
                                          {field_data},
                                          {{milvus::index::MIN_GRAM, 3},
                                           {milvus::index::MAX_GRAM, 4}}));
        }
        if (with_marisa) {
            InstallIndexWithId(*seg,
                               varchar_fid,
                               DataType::VARCHAR,
                               7512,
                               BuildIndex(varchar_fid,
                                          DataType::VARCHAR,
                                          milvus::index::MARISA_TRIE,
                                          {field_data}));
        }
        return seg;
    };

    RawFieldFiles f1, f2, f3;
    auto fm_only = make_seg(false, false, f1);
    auto fm_ngram = make_seg(true, false, f2);
    auto fm_marisa = make_seg(false, true, f3);

    // High-hit literal: FMINDEX cost guard declines -> falls through to NGRAM
    // or MARISA, or RawData when FMINDEX is alone.
    auto inner_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        StringLiteral("beta"));
    EXPECT_FALSE(milvus::test::CanExprExecuteAllAtOnce(
        inner_expr, fm_only.get(), kVarCharValues.size()));

    uint64_t bits = 0;
    ExpectHitRows(
        EvaluateWithFeatures(
            schema, fm_ngram.get(), kVarCharValues.size(), inner_expr, bits),
        {2, 3, 6},
        "high-hit InnerMatch falls through FMINDEX to NGRAM");
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::FilterPathNgramIndex));
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexNgram));
    EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexFmindex));

    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        inner_expr, fm_marisa.get(), kVarCharValues.size()));
    ExpectHitRows(
        EvaluateFilter(inner_expr, fm_marisa.get(), kVarCharValues.size()),
        {2, 3, 6},
        "high-hit InnerMatch falls through FMINDEX to MARISA");

    // Selective (0-hit) literal: FMINDEX serves directly ahead of NGRAM.
    auto rare_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        StringLiteral("absent"));
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        rare_expr, fm_ngram.get(), kVarCharValues.size()));
    ExpectHitRows(
        EvaluateWithFeatures(
            schema, fm_ngram.get(), kVarCharValues.size(), rare_expr, bits),
        {},
        "selective InnerMatch runs FMINDEX directly");
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::FilterPathScalarIndex));
    EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexFmindex));
    EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::FilterPathNgramIndex));
}

TEST(MultiScalarIndexExprTest, ValueLookupAndArithRequireCheapLookup) {
    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int64_field", DataType::INT64);
    auto field_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    field_data->FillFieldData(kInt64Values.data(), kInt64Values.size());

    auto build_seg = [&](const std::string& index_type,
                         int64_t id,
                         Config params,
                         RawFieldFiles& f) {
        auto seg = CreateSealedSegment(schema);
        seg->LoadFieldData(f.Prepare(int_fid, {field_data}));
        InstallIndexWithId(*seg,
                           int_fid,
                           DataType::INT64,
                           id,
                           BuildIndex(int_fid,
                                      DataType::INT64,
                                      index_type,
                                      {field_data},
                                      std::move(params)));
        return seg;
    };

    RawFieldFiles f1, f2, f3;
    auto uncached_bitmap =
        build_seg(milvus::index::BITMAP_INDEX_TYPE, 7601, Config::object(), f1);
    auto cached_bitmap = build_seg(milvus::index::BITMAP_INDEX_TYPE,
                                   7602,
                                   {{milvus::index::ENABLE_OFFSET_CACHE, true}},
                                   f2);
    auto sort_seg =
        build_seg(milvus::index::ASCENDING_SORT, 7603, Config::object(), f3);

    EXPECT_FALSE(exec::ValueLookupSource(uncached_bitmap.get(),
                                         nullptr,
                                         int_fid,
                                         DataType::INT64,
                                         kInt64Values.size())
                     .HasReader());
    EXPECT_TRUE(exec::ValueLookupSource(cached_bitmap.get(),
                                        nullptr,
                                        int_fid,
                                        DataType::INT64,
                                        kInt64Values.size())
                    .HasReader());

    auto arith_expr = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::Equal,
        proto::plan::ArithOpType::Add,
        Int64Literal(50),
        Int64Literal(10));

    EXPECT_FALSE(milvus::test::CanExprExecuteAllAtOnce(
        arith_expr, uncached_bitmap.get(), kInt64Values.size()));
    ExpectHitRows(
        EvaluateFilter(arith_expr, uncached_bitmap.get(), kInt64Values.size()),
        {3, 4},
        "arith falls back on uncached BITMAP");

    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        arith_expr, cached_bitmap.get(), kInt64Values.size()));
    ExpectHitRows(
        EvaluateFilter(arith_expr, cached_bitmap.get(), kInt64Values.size()),
        {3, 4},
        "arith via offset-cached BITMAP");

    sort_seg->DropFieldData(int_fid);
    ASSERT_FALSE(sort_seg->HasFieldData(int_fid));
    EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
        arith_expr, sort_seg.get(), kInt64Values.size()));
    ExpectHitRows(
        EvaluateFilter(arith_expr, sort_seg.get(), kInt64Values.size()),
        {3, 4},
        "arith via index-only STL_SORT");
}

TEST(MultiScalarIndexExprTest, NgramNullWithOffsetsAndNullableArrayNull) {
    // 1. Index-only NGRAM serves IS NULL / IS NOT NULL with OffsetVector.
    {
        auto schema = std::make_shared<Schema>();
        auto varchar_fid = schema->AddDebugField(
            "varchar_nullable", DataType::VARCHAR, /*nullable=*/true);
        const std::vector<std::string> rows = {
            "alpha", "", "beta", "", "gamma"};
        const uint8_t validity = 0x15;  // rows 0, 2, 4 valid; 1, 3 null
        auto field_data = milvus::test::expr_index::StringField(
            rows, /*nullable=*/true, &validity);

        RawFieldFiles raw_files;
        auto raw_seg = CreateSealedSegment(schema);
        raw_seg->LoadFieldData(raw_files.Prepare(varchar_fid, {field_data}));

        auto ngram_only = CreateSealedSegment(schema);
        InstallIndexWithId(*ngram_only,
                           varchar_fid,
                           DataType::VARCHAR,
                           7202,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::NGRAM_INDEX_TYPE,
                                      {field_data},
                                      {{milvus::index::MIN_GRAM, 2},
                                       {milvus::index::MAX_GRAM, 4}}));
        ASSERT_FALSE(ngram_only->HasFieldData(varchar_fid));

        auto eval_null = [&](const segcore::SegmentInternalInterface* seg,
                             proto::plan::NullExpr_NullOp op,
                             exec::OffsetVector& offsets) {
            auto null_expr = std::make_shared<expr::NullExpr>(
                expr::ColumnInfo(varchar_fid,
                                 DataType::VARCHAR,
                                 std::vector<std::string>{},
                                 /*nullable=*/true),
                op);
            auto qc = std::make_shared<exec::QueryContext>(
                DEAFULT_QUERY_ID, seg, rows.size(), MAX_TIMESTAMP);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(seg->CaptureReadSnapshot());
            exec::ExecContext ec(qc.get());
            auto compiled =
                exec::CompileExpressions({null_expr}, &ec, {}, false);
            exec::EvalCtx eval_ctx(&ec, &offsets);
            VectorPtr out;
            compiled[0]->Eval(eval_ctx, out);
            return std::dynamic_pointer_cast<ColumnVector>(out);
        };

        exec::OffsetVector offsets = {0, 1, 3, 4};
        auto idx_null = eval_null(
            ngram_only.get(), proto::plan::NullExpr_NullOp_IsNull, offsets);
        ExpectHitRows(idx_null, {1, 2}, "NGRAM IS NULL with offsets");
        ExpectSameFilterResult(
            eval_null(
                raw_seg.get(), proto::plan::NullExpr_NullOp_IsNull, offsets),
            idx_null,
            "NGRAM IS NULL vs raw");

        auto idx_not_null = eval_null(
            ngram_only.get(), proto::plan::NullExpr_NullOp_IsNotNull, offsets);
        ExpectHitRows(idx_not_null, {0, 3}, "NGRAM IS NOT NULL with offsets");
        ExpectSameFilterResult(
            eval_null(
                raw_seg.get(), proto::plan::NullExpr_NullOp_IsNotNull, offsets),
            idx_not_null,
            "NGRAM IS NOT NULL vs raw");
    }

    // 2. Index-only nullable ARRAY<INT64> serves IS NULL / IS NOT NULL.
    {
        auto schema = std::make_shared<Schema>();
        auto arr_fid = schema->AddDebugArrayField(
            "arr_int", DataType::INT64, /*nullable=*/true);
        std::vector<Array> values;
        for (const auto& row :
             std::vector<std::vector<int64_t>>{{1, 2}, {}, {3}, {}, {4, 5}}) {
            proto::schema::ScalarField data;
            auto* out = data.mutable_long_data();
            for (int64_t v : row) {
                out->add_data(v);
            }
            values.emplace_back(data);
        }
        const uint8_t validity = 0x15;
        auto field_data =
            std::make_shared<FieldData<Array>>(DataType::ARRAY, true);
        field_data->FillFieldData(values.data(), &validity, values.size(), 0);

        RawFieldFiles raw_files;
        auto raw_seg = CreateSealedSegment(schema);
        raw_seg->LoadFieldData(raw_files.Prepare(arr_fid, {field_data}));

        auto idx_seg = CreateSealedSegment(schema);
        InstallIndex(*idx_seg,
                     arr_fid,
                     DataType::ARRAY,
                     BuildIndex(arr_fid,
                                DataType::ARRAY,
                                milvus::index::INVERTED_INDEX_TYPE,
                                {field_data},
                                Config::object(),
                                DataType::INT64),
                     DataType::INT64);

        expr::ColumnInfo col_info(arr_fid,
                                  DataType::ARRAY,
                                  DataType::INT64,
                                  std::vector<std::string>{},
                                  /*nullable=*/true);
        auto is_null = std::make_shared<expr::NullExpr>(
            col_info, proto::plan::NullExpr_NullOp_IsNull);
        auto is_not_null = std::make_shared<expr::NullExpr>(
            col_info, proto::plan::NullExpr_NullOp_IsNotNull);

        EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
            is_null, idx_seg.get(), values.size()));
        EXPECT_TRUE(milvus::test::CanExprExecuteAllAtOnce(
            is_not_null, idx_seg.get(), values.size()));
        ExpectSameFilterResult(
            EvaluateFilter(is_null, raw_seg.get(), values.size()),
            EvaluateFilter(is_null, idx_seg.get(), values.size()),
            "ARRAY<INT64> IS NULL");
        ExpectSameFilterResult(
            EvaluateFilter(is_not_null, raw_seg.get(), values.size()),
            EvaluateFilter(is_not_null, idx_seg.get(), values.size()),
            "ARRAY<INT64> IS NOT NULL");
    }
}

TEST(MultiScalarIndexExprTest, ConjunctionReorderingAndLikeFusion) {
    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    auto plain_fid = schema->AddDebugField("plain_str", DataType::VARCHAR);
    auto fm_ngram_fid = schema->AddDebugField(
        "fm_ngram_str", DataType::VARCHAR, /*nullable=*/true);
    auto ngram_only_fid = schema->AddDebugField(
        "ngram_only_str", DataType::VARCHAR, /*nullable=*/true);
    auto arr_int_fid =
        schema->AddDebugArrayField("arr_int", DataType::INT64, false);
    auto arr_float_fid =
        schema->AddDebugArrayField("arr_float", DataType::FLOAT, false);

    const size_t n = kVarCharValues.size();
    std::vector<std::string> json_rows;
    json_rows.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        json_rows.push_back(fmt::format(
            R"({{"a": "{}", "b": "b{}", "n": {}}})", kVarCharValues[i], i, i));
    }
    auto json_data = milvus::test::expr_index::JsonField(json_rows);
    auto str_data = milvus::test::expr_index::StringField(kVarCharValues);
    const std::vector<uint8_t> all_valid((n + 7) / 8, 0xFF);
    auto nullable_str_data = milvus::test::expr_index::StringField(
        kVarCharValues, /*nullable=*/true, all_valid.data());

    std::vector<Array> int_arrays;
    std::vector<Array> float_arrays;
    for (size_t i = 0; i < n; ++i) {
        proto::schema::ScalarField int_sf;
        int_sf.mutable_long_data()->add_data(static_cast<int64_t>(i));
        int_arrays.emplace_back(int_sf);
        proto::schema::ScalarField float_sf;
        float_sf.mutable_float_data()->add_data(static_cast<float>(i));
        float_arrays.emplace_back(float_sf);
    }
    auto arr_int_data =
        std::make_shared<FieldData<Array>>(DataType::ARRAY, false);
    arr_int_data->FillFieldData(int_arrays.data(), n);
    auto arr_float_data =
        std::make_shared<FieldData<Array>>(DataType::ARRAY, false);
    arr_float_data->FillFieldData(float_arrays.data(), n);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(json_fid, {json_data}));
    segment->LoadFieldData(files.Prepare(plain_fid, {str_data}));
    segment->LoadFieldData(files.Prepare(fm_ngram_fid, {nullable_str_data}));
    segment->LoadFieldData(files.Prepare(ngram_only_fid, {nullable_str_data}));
    segment->LoadFieldData(files.Prepare(arr_int_fid, {arr_int_data}));
    segment->LoadFieldData(files.Prepare(arr_float_fid, {arr_float_data}));

    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        7701,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_data},
                   {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}}),
        {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "VARCHAR"}});
    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        7702,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_data},
                   {{JSON_PATH, "/n"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/n"}, {JSON_CAST_TYPE, "DOUBLE"}});
    InstallIndexWithId(*segment,
                       fm_ngram_fid,
                       DataType::VARCHAR,
                       7703,
                       BuildIndex(fm_ngram_fid,
                                  DataType::VARCHAR,
                                  milvus::index::FMINDEX_INDEX_TYPE,
                                  {nullable_str_data}));
    InstallIndexWithId(*segment,
                       fm_ngram_fid,
                       DataType::VARCHAR,
                       7704,
                       BuildIndex(fm_ngram_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {nullable_str_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
    InstallIndexWithId(*segment,
                       ngram_only_fid,
                       DataType::VARCHAR,
                       7705,
                       BuildIndex(ngram_only_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {nullable_str_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
    InstallIndexWithId(*segment,
                       arr_int_fid,
                       DataType::ARRAY,
                       7706,
                       BuildIndex(arr_int_fid,
                                  DataType::ARRAY,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {arr_int_data},
                                  Config::object(),
                                  DataType::INT64),
                       {},
                       DataType::INT64);
    InstallIndexWithId(*segment,
                       arr_float_fid,
                       DataType::ARRAY,
                       7707,
                       BuildIndex(arr_float_fid,
                                  DataType::ARRAY,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {arr_float_data},
                                  Config::object(),
                                  DataType::FLOAT),
                       {},
                       DataType::FLOAT);

    auto plain_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(plain_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        StringLiteral("prefix_beta"));
    const auto tag = [](FieldId fid) {
        return "FieldId:" + std::to_string(fid.get());
    };
    const auto plain_tag = tag(plain_fid);

    // 1. JSON path/type promotion accuracy.
    auto json_a_prefix = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::PrefixMatch,
        StringLiteral("prefix"));
    auto json_n_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"n"}),
        proto::plan::OpType::Equal,
        Int64Literal(1));
    auto json_b_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"b"}),
        proto::plan::OpType::Equal,
        StringLiteral("b1"));
    auto json_n_wrong_type = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"n"}),
        proto::plan::OpType::Equal,
        StringLiteral("1"));

    EXPECT_LT(
        RenderReorderedAnd(schema, segment.get(), n, plain_eq, json_a_prefix)
            .find(tag(json_fid)),
        RenderReorderedAnd(schema, segment.get(), n, plain_eq, json_a_prefix)
            .find(plain_tag));
    EXPECT_LT(RenderReorderedAnd(schema, segment.get(), n, plain_eq, json_n_eq)
                  .find(tag(json_fid)),
              RenderReorderedAnd(schema, segment.get(), n, plain_eq, json_n_eq)
                  .find(plain_tag));
    EXPECT_LT(RenderReorderedAnd(schema, segment.get(), n, json_b_eq, plain_eq)
                  .find(plain_tag),
              RenderReorderedAnd(schema, segment.get(), n, json_b_eq, plain_eq)
                  .find(tag(json_fid)));
    EXPECT_LT(RenderReorderedAnd(
                  schema, segment.get(), n, json_n_wrong_type, plain_eq)
                  .find(plain_tag),
              RenderReorderedAnd(
                  schema, segment.get(), n, json_n_wrong_type, plain_eq)
                  .find(tag(json_fid)));

    // 2. FMINDEX+NGRAM: InnerMatch promotes ahead of unindexed VARCHAR (exact
    //    FMINDEX), while staying eligible for PhyLikeConjunctExpr fusion if
    //    runtime FMINDEX cost checks decline and fall back to NGRAM.
    auto fm_inner_a = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fm_ngram_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::InnerMatch,
        StringLiteral("prefix"));
    auto fm_inner_b = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fm_ngram_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::InnerMatch,
        StringLiteral("beta"));
    {
        const auto rendered =
            RenderReorderedAnd(schema, segment.get(), n, plain_eq, fm_inner_a);
        EXPECT_LT(rendered.find(tag(fm_ngram_fid)), rendered.find(plain_tag));
    }

    auto eval_like_conjunct = [&](const expr::TypedExprPtr& lhs,
                                  const expr::TypedExprPtr& rhs,
                                  const std::vector<size_t>& expected,
                                  bool expect_fused,
                                  const std::string& label) {
        auto conj = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, lhs, rhs);
        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext ec(qc.get());
        auto compiled = exec::CompileExpressions({conj}, &ec, {}, false);
        ASSERT_EQ(compiled.size(), 1u);
        auto conjunct =
            std::dynamic_pointer_cast<exec::PhyConjunctFilterExpr>(compiled[0]);
        ASSERT_NE(conjunct, nullptr);
        exec::EvalCtx eval_ctx(&ec);
        VectorPtr out;
        conjunct->Eval(eval_ctx, out);
        ExpectHitRows(
            std::dynamic_pointer_cast<ColumnVector>(out), expected, label);
        if (expect_fused) {
            ASSERT_EQ(conjunct->GetInputsRef().size(), 3u) << label;
            EXPECT_NE(std::dynamic_pointer_cast<exec::PhyLikeConjunctExpr>(
                          conjunct->GetInputsRef().back()),
                      nullptr)
                << label;
        } else {
            ASSERT_EQ(conjunct->GetInputsRef().size(), 2u) << label;
        }
    };

    // High-hit InnerMatch pair on FMINDEX+NGRAM: both FM cost guards decline
    // and fall back to NGRAM, so runtime fusion still builds PhyLikeConjunctExpr.
    eval_like_conjunct(fm_inner_a,
                       fm_inner_b,
                       {2, 6},
                       true,
                       "FMINDEX fallback InnerMatch fuses via NGRAM");

    // Selective InnerMatch pair on FMINDEX+NGRAM: both stay on FMINDEX without
    // creating PhyLikeConjunctExpr.
    auto fm_rare_a = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fm_ngram_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::InnerMatch,
        StringLiteral("absent1"));
    auto fm_rare_b = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fm_ngram_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::InnerMatch,
        StringLiteral("absent2"));
    eval_like_conjunct(fm_rare_a,
                       fm_rare_b,
                       {},
                       false,
                       "selective InnerMatch stays on FMINDEX without fusion");

    // Match (two-phase on both NGRAM and FMINDEX) still fuses on FMINDEX+NGRAM.
    auto fm_match_a = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fm_ngram_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::Match,
        StringLiteral("%prefix%"));
    auto fm_match_b = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(fm_ngram_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::Match,
        StringLiteral("%beta%"));
    eval_like_conjunct(
        fm_match_a, fm_match_b, {2, 6}, true, "fused Match over FMINDEX+NGRAM");

    // NGRAM-only InnerMatch still fuses via PhyLikeConjunctExpr.
    auto ng_inner_a = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(ngram_only_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::InnerMatch,
        StringLiteral("prefix"));
    auto ng_inner_b = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(ngram_only_fid, DataType::VARCHAR, {}, true),
        proto::plan::OpType::InnerMatch,
        StringLiteral("beta"));
    eval_like_conjunct(ng_inner_a,
                       ng_inner_b,
                       {2, 6},
                       true,
                       "fused InnerMatch over NGRAM-only");

    // 3. PhyNullExpr on NGRAM-only column promotes ahead of plain_str.
    auto ngram_null = std::make_shared<expr::NullExpr>(
        expr::ColumnInfo(ngram_only_fid, DataType::VARCHAR, {}, true),
        proto::plan::NullExpr_NullOp_IsNull);
    {
        const auto rendered =
            RenderReorderedAnd(schema, segment.get(), n, plain_eq, ngram_null);
        EXPECT_LT(rendered.find(tag(ngram_only_fid)), rendered.find(plain_tag));
    }

    // 4. Raw-only ARRAY predicates (arr[0] == 1, arr == [], ARRAY<FLOAT>)
    //    must NOT mis-promote ahead of plain_str.
    auto arr_elem_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(arr_int_fid, DataType::ARRAY, DataType::INT64, {"0"}),
        proto::plan::OpType::Equal,
        Int64Literal(1));
    proto::plan::GenericValue empty_arr_val;
    empty_arr_val.mutable_array_val()->set_same_type(true);
    auto arr_empty_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(arr_int_fid, DataType::ARRAY, DataType::INT64),
        proto::plan::OpType::Equal,
        empty_arr_val);
    proto::plan::GenericValue float_arr_val;
    float_arr_val.mutable_array_val()->set_same_type(true);
    float_arr_val.mutable_array_val()->add_array()->set_float_val(1.0f);
    auto arr_float_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(arr_float_fid, DataType::ARRAY, DataType::FLOAT),
        proto::plan::OpType::Equal,
        float_arr_val);

    for (const auto& [expr_ptr, fid] :
         std::vector<std::pair<expr::TypedExprPtr, FieldId>>{
             {expr::TypedExprPtr(arr_elem_eq), arr_int_fid},
             {expr::TypedExprPtr(arr_empty_eq), arr_int_fid},
             {expr::TypedExprPtr(arr_float_eq), arr_float_fid}}) {
        const auto rendered =
            RenderReorderedAnd(schema, segment.get(), n, expr_ptr, plain_eq);
        EXPECT_LT(rendered.find(plain_tag), rendered.find(tag(fid)))
            << "raw-only ARRAY predicate must stay behind plain_str: "
            << rendered;
    }
}
