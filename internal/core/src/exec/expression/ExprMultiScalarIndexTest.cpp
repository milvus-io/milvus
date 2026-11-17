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
#include <atomic>
#include <cstdint>
#include <folly/executors/CPUThreadPoolExecutor.h>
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
#include "exec/Driver.h"
#include "exec/Task.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/LikeConjunctExpr.h"
#include "exec/expression/RawExprCacheAdapter.h"
#include "exec/expression/ValueLookupSource.h"
#include "exec/operator/FilterBitsNode.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/INgramReader.h"
#include "pb/plan.pb.h"
#include "plan/PlanNode.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/indexing/FieldIndexCapability.h"
#include "segcore/segcore_init_c.h"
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
        if (raw_valid[i]) {
            EXPECT_EQ(index_values[i], raw_values[i]) << what << ": row " << i;
        }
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
             size_t min_gram = 0,
             size_t max_gram = 0) {
    IndexCapabilityEntry entry{
        IndexKey{field_id, IndexIdentity::PreBuiltIndex(id)}};
    entry.family = family;
    entry.value_type = value_type;
    entry.caps = caps;
    entry.params.ngram.min_gram = min_gram;
    entry.params.ngram.max_gram = max_gram;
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

    // 1. Predicate priority: equality prefers bitmap > inverted > sort > bsi;
    //    ordered range prefers sort > inverted > bsi > bitmap; whole-array skips bitmap.
    {
        FieldIndexCapability caps(
            kField,
            {MakeCapEntry(kField, 9, "bsi", DataType::INT64, kExactPred),
             MakeCapEntry(kField, 10, "inverted", DataType::INT64, kExactPred),
             MakeCapEntry(kField, 11, "bitmap", DataType::INT64, kExactPred),
             MakeCapEntry(kField, 12, "sort", DataType::INT64, kExactPred)});

        exec::ExprIndexRequirement eq{
            .field_id = kField,
            .reader = exec::RequiredReader::Predicate,
            .value_type = DataType::INT64,
        };
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(eq, caps)),
                  (std::vector<int64_t>{11, 10, 12, 9}));

        auto range = eq;
        range.is_range = true;
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(range, caps)),
                  (std::vector<int64_t>{12, 10, 9, 11}));

        // BITMAP + BSI coexistence: equality uses BITMAP, range uses BSI.
        FieldIndexCapability bitmap_bsi_caps(
            kField,
            {MakeCapEntry(kField, 9, "bsi", DataType::INT64, kExactPred),
             MakeCapEntry(kField, 11, "bitmap", DataType::INT64, kExactPred)});
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(eq, bitmap_bsi_caps)),
                  (std::vector<int64_t>{11, 9}));
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(range, bitmap_bsi_caps)),
                  (std::vector<int64_t>{9, 11}));

        auto whole_array = eq;
        whole_array.is_whole_array = true;
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(whole_array, caps)),
                  (std::vector<int64_t>{10, 12, 9}));

        // VARCHAR predicates: equality prefers bitmap > inverted > sort > marisa;
        // ordered range prefers sort > inverted > bitmap > marisa.
        FieldIndexCapability str_caps(
            kField,
            {MakeCapEntry(kField, 13, "marisa", DataType::VARCHAR, kExactPred),
             MakeCapEntry(kField, 14, "bitmap", DataType::VARCHAR, kExactPred),
             MakeCapEntry(
                 kField, 15, "inverted", DataType::VARCHAR, kExactPred),
             MakeCapEntry(kField, 16, "sort", DataType::VARCHAR, kExactPred)});
        exec::ExprIndexRequirement str_eq{
            .field_id = kField,
            .reader = exec::RequiredReader::Predicate,
            .value_type = DataType::VARCHAR,
        };
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(str_eq, str_caps)),
                  (std::vector<int64_t>{14, 15, 16, 13}));

        auto str_range = str_eq;
        str_range.is_range = true;
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(str_range, str_caps)),
                  (std::vector<int64_t>{16, 15, 14, 13}));
    }

    // 2. Pattern matching priority, inverted exclusion, and candidate order.
    {
        FieldIndexCapability caps(
            kField,
            {MakeCapEntry(
                 kField, 19, "marisa", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 20, "inverted", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(kField, 21, "sort", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 22, "bitmap", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 24, "fmindex", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 25, "ngram", DataType::VARCHAR, kNgramCaps, 3, 4)});

        struct PatternCase {
            index::PatternOp op;
            const char* pattern;
            std::vector<int64_t> expected_ids;
        };
        const std::vector<PatternCase> cases = {
            // PrefixMatch: sort > marisa > inverted > fmindex > bitmap > ngram
            {index::PatternOp::PrefixMatch, "abc", {21, 19, 20, 24, 22, 25}},
            // InnerMatch/PostfixMatch: fmindex > ngram > sort > bitmap > marisa
            // (inverted does not support InnerMatch/PostfixMatch/RegexMatch)
            {index::PatternOp::InnerMatch, "abc", {24, 25, 21, 22, 19}},
            {index::PatternOp::PostfixMatch, "abc", {24, 25, 21, 22, 19}},
            // Match/RegexMatch: ngram > fmindex > sort > inverted (Match only)
            // > bitmap > marisa
            {index::PatternOp::Match, "%abc%", {25, 24, 21, 20, 22, 19}},
            {index::PatternOp::RegexMatch, "abc", {25, 24, 21, 22, 19}},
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

        // Nested StructArray pattern indexes carry caps.exact = false for
        // whole-array equality, but single-phase PatternMatch on element domain
        // does not require candidate refinement.
        FieldIndexCapability nested_pattern_caps(
            kField,
            {MakeCapEntry(
                kField,
                26,
                "inverted",
                DataType::VARCHAR,
                {.pattern_match = true, .nested = true, .exact = false})});
        exec::ExprIndexRequirement nested_prefix{
            .field_id = kField,
            .reader = exec::RequiredReader::PatternMatch,
            .value_type = DataType::VARCHAR,
            .accepts_candidates = false,
            .has_pattern = true,
            .pattern_op = index::PatternOp::PrefixMatch,
            .pattern = "abc",
            .require_nested = true,
        };
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(nested_prefix,
                                                       nested_pattern_caps)),
                  (std::vector<int64_t>{26}));
    }

    // 3. NGRAM min_gram gate, offset input, and same-family ParamRank for
    //    NGRAM and FMINDEX.
    {
        FieldIndexCapability caps(
            kField,
            {MakeCapEntry(
                 kField, 30, "ngram", DataType::VARCHAR, kNgramCaps, 2, 3),
             MakeCapEntry(
                 kField, 31, "ngram", DataType::VARCHAR, kNgramCaps, 2, 6),
             MakeCapEntry(
                 kField, 32, "ngram", DataType::VARCHAR, kNgramCaps, 3, 6)});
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

        // Length 2: 32 (min_gram=3) rejected; both 30 and 31 are exact, so
        // larger max_gram (31) wins even with larger index_id.
        req.pattern = "ab";
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(req, caps)),
                  (std::vector<int64_t>{31, 30}));

        // Length 4: 31 and 32 are exact inner hits while 30 needs phase-2
        // refinement; larger min_gram (32) breaks the max_gram tie.
        req.pattern = "abcd";
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(req, caps)),
                  (std::vector<int64_t>{32, 31, 30}));

        // UTF-8 character count (4 chars, 12 bytes) matches [3, 6] and [2, 6]
        // as exact, not byte length.
        req.pattern = "\xe4\xbd\xa0\xe5\xa5\xbd\xe4\xb8\x96\xe7\x95\x8c";
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(req, caps)),
                  (std::vector<int64_t>{32, 31, 30}));

        // Length 7 (> max_gram): none exact; rank by (max_gram, min_gram) desc.
        req.pattern = "abcdefg";
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(req, caps)),
                  (std::vector<int64_t>{32, 31, 30}));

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
                  (std::vector<int64_t>{32, 31, 30}));

        // Multiple FMINDEX: prefer smaller sa_sample_rate, then smaller
        // block_bytes, independent of index_id.
        auto fm_coarse = MakeCapEntry(
            kField, 33, "fmindex", DataType::VARCHAR, kExactPattern);
        fm_coarse.params.fmindex = {.sa_sample_rate = 16, .block_bytes = 64};
        auto fm_fine_big_block = MakeCapEntry(
            kField, 34, "fmindex", DataType::VARCHAR, kExactPattern);
        fm_fine_big_block.params.fmindex = {.sa_sample_rate = 4,
                                            .block_bytes = 128};
        auto fm_fine_small_block = MakeCapEntry(
            kField, 35, "fmindex", DataType::VARCHAR, kExactPattern);
        fm_fine_small_block.params.fmindex = {.sa_sample_rate = 4,
                                              .block_bytes = 32};
        FieldIndexCapability fm_caps(
            kField, {fm_coarse, fm_fine_big_block, fm_fine_small_block});
        exec::ExprIndexRequirement fm_req{
            .field_id = kField,
            .reader = exec::RequiredReader::PatternMatch,
            .value_type = DataType::VARCHAR,
            .has_pattern = true,
            .pattern_op = index::PatternOp::InnerMatch,
            .pattern = "abc",
        };
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(fm_req, fm_caps)),
                  (std::vector<int64_t>{35, 34, 33}));
    }

    // 4. Null, JsonPath, ValueLookup priorities, and root-JSON PathMatches.
    {
        FieldIndexCapability null_caps(
            kField,
            {MakeCapEntry(kField,
                          40,
                          "inverted",
                          DataType::VARCHAR,
                          {.predicate = true, .nested = true, .exact = false}),
             MakeCapEntry(kField, 41, "marisa", DataType::VARCHAR, kExactPred),
             MakeCapEntry(kField,
                          42,
                          "rtree",
                          DataType::VARCHAR,
                          {.spatial = true, .exact = false}),
             MakeCapEntry(
                 kField, 43, "ngram", DataType::VARCHAR, kNgramCaps, 2, 4),
             MakeCapEntry(
                 kField, 44, "fmindex", DataType::VARCHAR, kExactPattern),
             MakeCapEntry(
                 kField, 45, "inverted", DataType::VARCHAR, kExactPred),
             MakeCapEntry(kField, 46, "sort", DataType::VARCHAR, kExactPred),
             MakeCapEntry(kField, 47, "bitmap", DataType::VARCHAR, kExactPred),
             MakeCapEntry(kField, 48, "bsi", DataType::VARCHAR, kExactPred)});
        exec::ExprIndexRequirement null_req{
            .field_id = kField,
            .reader = exec::RequiredReader::Null,
            .value_type = DataType::VARCHAR,
        };
        // Null skips nested (40) and ignores caps.exact on NGRAM/RTREE:
        // bitmap > sort > bsi > inverted > fmindex > ngram > rtree > marisa.
        EXPECT_EQ(CandidateIds(exec::DetermineExecPath(null_req, null_caps)),
                  (std::vector<int64_t>{47, 46, 48, 45, 44, 43, 42, 41}));

        // JsonPath (EXISTS): bitmap > sort > marisa > inverted > ngram.
        const index::ReaderCaps kJsonPred{
            .predicate = true, .json_paths = true, .exact = true};
        const index::ReaderCaps kJsonNgram{
            .ngram_candidates = true, .json_paths = true, .exact = false};
        auto make_json_cap = [&](int64_t id,
                                 const char* family,
                                 index::ReaderCaps caps) {
            auto e = MakeCapEntry(kField, id, family, DataType::VARCHAR, caps);
            e.json_path = "/k";
            e.json_cast_type = JsonCastType::FromString("VARCHAR");
            return e;
        };
        FieldIndexCapability json_exists_caps(
            kField,
            {make_json_cap(60, "ngram", kJsonNgram),
             make_json_cap(61, "inverted", kJsonPred),
             make_json_cap(62, "marisa", kJsonPred),
             make_json_cap(63, "sort", kJsonPred),
             make_json_cap(64, "bitmap", kJsonPred)});
        exec::ExprIndexRequirement exists_req{
            .field_id = kField,
            .reader = exec::RequiredReader::JsonPath,
            .is_json_field = true,
            .json_path = "/k",
        };
        EXPECT_EQ(
            CandidateIds(exec::DetermineExecPath(exists_req, json_exists_caps)),
            (std::vector<int64_t>{64, 63, 62, 61, 60}));

        // Non-JSON PathMatches rejects root-path JSON projection (empty path
        // with non-UNKNOWN json_cast_type).
        auto root_json =
            MakeCapEntry(kField, 65, "bitmap", DataType::VARCHAR, kJsonPred);
        root_json.json_cast_type = JsonCastType::FromString("VARCHAR");
        exec::ExprIndexRequirement non_json_eq{
            .field_id = kField,
            .reader = exec::RequiredReader::Predicate,
            .value_type = DataType::VARCHAR,
        };
        EXPECT_TRUE(exec::DetermineExecPath(
                        non_json_eq, FieldIndexCapability(kField, {root_json}))
                        .candidates.empty());

        // ValueLookup requires cheap lookup and orders sort > bitmap > marisa.
        FieldIndexCapability lookup_caps(
            kField,
            {MakeCapEntry(kField,
                          50,
                          "bitmap",
                          DataType::VARCHAR,
                          {.predicate = true,
                           .value_lookup = true,
                           .cheap_value_lookup = false,
                           .exact = true}),
             MakeCapEntry(kField,
                          51,
                          "marisa",
                          DataType::VARCHAR,
                          {.predicate = true,
                           .value_lookup = true,
                           .cheap_value_lookup = true,
                           .exact = true}),
             MakeCapEntry(kField,
                          52,
                          "bitmap",
                          DataType::VARCHAR,
                          {.predicate = true,
                           .value_lookup = true,
                           .cheap_value_lookup = true,
                           .exact = true}),
             MakeCapEntry(kField,
                          53,
                          "sort",
                          DataType::VARCHAR,
                          {.predicate = true,
                           .value_lookup = true,
                           .cheap_value_lookup = true,
                           .exact = true})});
        exec::ExprIndexRequirement lookup_req{
            .field_id = kField,
            .reader = exec::RequiredReader::ValueLookup,
            .value_type = DataType::VARCHAR,
        };
        EXPECT_EQ(
            CandidateIds(exec::DetermineExecPath(lookup_req, lookup_caps)),
            (std::vector<int64_t>{53, 52, 51}));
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

    // 2. Nullable ARRAY<INT64> keeps IS NULL / IS NOT NULL on raw data so
    //    empty arrays [] remain distinct from NULL even with indexes loaded.
    {
        auto schema = std::make_shared<Schema>();
        auto arr_fid = schema->AddDebugArrayField(
            "arr_int", DataType::INT64, /*nullable=*/true);
        std::vector<Array> values;
        // Rows: 0=[1,2], 1=NULL, 2=[] (empty non-null), 3=NULL, 4=[4,5]
        for (const auto& row :
             std::vector<std::vector<int64_t>>{{1, 2}, {}, {}, {}, {4, 5}}) {
            proto::schema::ScalarField data;
            auto* out = data.mutable_long_data();
            for (int64_t v : row) {
                out->add_data(v);
            }
            values.emplace_back(data);
        }
        const uint8_t validity = 0x15;  // rows 0, 2, 4 valid; rows 1, 3 NULL
        auto field_data =
            std::make_shared<FieldData<Array>>(DataType::ARRAY, true);
        field_data->FillFieldData(values.data(), &validity, values.size(), 0);

        RawFieldFiles raw_files;
        auto raw_seg = CreateSealedSegment(schema);
        raw_seg->LoadFieldData(raw_files.Prepare(arr_fid, {field_data}));

        RawFieldFiles idx_files;
        auto idx_seg = CreateSealedSegment(schema);
        idx_seg->LoadFieldData(idx_files.Prepare(arr_fid, {field_data}));
        InstallIndexWithId(*idx_seg,
                           arr_fid,
                           DataType::ARRAY,
                           7211,
                           BuildIndex(arr_fid,
                                      DataType::ARRAY,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {field_data},
                                      Config::object(),
                                      DataType::INT64),
                           {},
                           DataType::INT64);
        InstallIndexWithId(*idx_seg,
                           arr_fid,
                           DataType::ARRAY,
                           7212,
                           BuildIndex(arr_fid,
                                      DataType::ARRAY,
                                      milvus::index::BITMAP_INDEX_TYPE,
                                      {field_data},
                                      Config::object(),
                                      DataType::INT64),
                           {},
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

        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, idx_seg.get(), values.size(), MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(idx_seg->CaptureReadSnapshot());
        exec::ExecContext ec(qc.get());
        auto compiled =
            exec::CompileExpressions({is_null, is_not_null}, &ec, {}, false);
        ASSERT_EQ(compiled.size(), 2u);
        for (const auto& c : compiled) {
            auto seg_expr = std::dynamic_pointer_cast<exec::SegmentExpr>(c);
            ASSERT_NE(seg_expr, nullptr);
            EXPECT_FALSE(seg_expr->GetIndexRequirement().has_value());
        }

        auto idx_null_res =
            EvaluateFilter(is_null, idx_seg.get(), values.size());
        auto idx_not_null_res =
            EvaluateFilter(is_not_null, idx_seg.get(), values.size());
        ExpectHitRows(idx_null_res, {1, 3}, "ARRAY<INT64> IS NULL excludes []");
        ExpectHitRows(idx_not_null_res,
                      {0, 2, 4},
                      "ARRAY<INT64> IS NOT NULL includes []");
        ExpectSameFilterResult(
            EvaluateFilter(is_null, raw_seg.get(), values.size()),
            idx_null_res,
            "ARRAY<INT64> IS NULL vs raw");
        ExpectSameFilterResult(
            EvaluateFilter(is_not_null, raw_seg.get(), values.size()),
            idx_not_null_res,
            "ARRAY<INT64> IS NOT NULL vs raw");
    }
}

TEST(MultiScalarIndexExprTest,
     NullableNegationCrossBatchAndArrayEqualityMatchRaw) {
    // 1. Nullable VARCHAR and INT64 with BITMAP + INVERTED + STL_SORT:
    //    != and NOT IN must AND with row validity and match raw-data scan.
    // 2. Cross-batch execution (rows > batch size) exercises std::call_once
    //    selection stability and cross-batch cursors.
    {
        constexpr size_t kRows = 64;
        auto schema = std::make_shared<Schema>();
        auto str_fid =
            schema->AddDebugField("nstr", DataType::VARCHAR, /*nullable=*/true);
        auto int_fid =
            schema->AddDebugField("nint", DataType::INT64, /*nullable=*/true);

        std::vector<std::string> str_vals(kRows);
        std::vector<int64_t> int_vals(kRows);
        std::vector<uint8_t> str_valid((kRows + 7) / 8, 0);
        std::vector<uint8_t> int_valid((kRows + 7) / 8, 0);
        const std::vector<std::string> vocab = {
            "prefix_alpha", "other_beta", "prefix_gamma", "other_delta"};
        for (size_t i = 0; i < kRows; ++i) {
            str_vals[i] = vocab[i % vocab.size()];
            int_vals[i] = static_cast<int64_t>((i % 8) * 10);
            if (i % 5 != 0) {
                str_valid[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
            }
            if (i % 6 != 0) {
                int_valid[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
            }
        }

        auto str_data = milvus::test::expr_index::StringField(
            str_vals, /*nullable=*/true, str_valid.data());
        auto int_data =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, true);
        int_data->FillFieldData(int_vals.data(), int_valid.data(), kRows, 0);

        RawFieldFiles raw_files;
        auto raw_seg = CreateSealedSegment(schema);
        raw_seg->LoadFieldData(raw_files.Prepare(str_fid, {str_data}));
        raw_seg->LoadFieldData(raw_files.Prepare(int_fid, {int_data}));

        RawFieldFiles idx_files;
        auto idx_seg = CreateSealedSegment(schema);
        idx_seg->LoadFieldData(idx_files.Prepare(str_fid, {str_data}));
        idx_seg->LoadFieldData(idx_files.Prepare(int_fid, {int_data}));

        InstallIndexWithId(*idx_seg,
                           str_fid,
                           DataType::VARCHAR,
                           7801,
                           BuildIndex(str_fid,
                                      DataType::VARCHAR,
                                      milvus::index::BITMAP_INDEX_TYPE,
                                      {str_data}));
        InstallIndexWithId(*idx_seg,
                           str_fid,
                           DataType::VARCHAR,
                           7802,
                           BuildIndex(str_fid,
                                      DataType::VARCHAR,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {str_data}));
        InstallIndexWithId(*idx_seg,
                           str_fid,
                           DataType::VARCHAR,
                           7803,
                           BuildIndex(str_fid,
                                      DataType::VARCHAR,
                                      milvus::index::ASCENDING_SORT,
                                      {str_data}));
        InstallIndexWithId(*idx_seg,
                           int_fid,
                           DataType::INT64,
                           7811,
                           BuildIndex(int_fid,
                                      DataType::INT64,
                                      milvus::index::BITMAP_INDEX_TYPE,
                                      {int_data}));
        InstallIndexWithId(*idx_seg,
                           int_fid,
                           DataType::INT64,
                           7812,
                           BuildIndex(int_fid,
                                      DataType::INT64,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {int_data}));
        InstallIndexWithId(*idx_seg,
                           int_fid,
                           DataType::INT64,
                           7813,
                           BuildIndex(int_fid,
                                      DataType::INT64,
                                      milvus::index::ASCENDING_SORT,
                                      {int_data}));

        expr::ColumnInfo str_col(str_fid, DataType::VARCHAR, {}, true);
        expr::ColumnInfo int_col(int_fid, DataType::INT64, {}, true);

        const std::vector<std::pair<std::string, expr::TypedExprPtr>> cases = {
            {"nullable VARCHAR !=",
             std::make_shared<expr::UnaryRangeFilterExpr>(
                 str_col,
                 proto::plan::OpType::NotEqual,
                 StringLiteral("prefix_alpha"))},
            {"nullable VARCHAR NOT IN",
             std::make_shared<expr::LogicalUnaryExpr>(
                 expr::LogicalUnaryExpr::OpType::LogicalNot,
                 std::make_shared<expr::TermFilterExpr>(
                     str_col,
                     std::vector<proto::plan::GenericValue>{
                         StringLiteral("prefix_alpha"),
                         StringLiteral("other_delta")}))},
            {"nullable VARCHAR PrefixMatch",
             std::make_shared<expr::UnaryRangeFilterExpr>(
                 str_col,
                 proto::plan::OpType::PrefixMatch,
                 StringLiteral("prefix_"))},
            {"nullable INT64 !=",
             std::make_shared<expr::UnaryRangeFilterExpr>(
                 int_col, proto::plan::OpType::NotEqual, Int64Literal(20))},
            {"nullable INT64 NOT IN",
             std::make_shared<expr::LogicalUnaryExpr>(
                 expr::LogicalUnaryExpr::OpType::LogicalNot,
                 std::make_shared<expr::TermFilterExpr>(
                     int_col,
                     std::vector<proto::plan::GenericValue>{
                         Int64Literal(10), Int64Literal(40)}))},
            {"nullable INT64 >",
             std::make_shared<expr::UnaryRangeFilterExpr>(
                 int_col, proto::plan::OpType::GreaterThan, Int64Literal(30))},
        };

        milvus::test::ExprBatchSizeGuard batch_guard(16);
        const std::vector<int64_t> expected_batches = {16, 16, 16, 16};
        for (const auto& [label, expr_ptr] : cases) {
            auto raw_batched =
                milvus::test::EvalExprInBatches(expr_ptr, raw_seg.get(), kRows);
            auto idx_batched =
                milvus::test::EvalExprInBatches(expr_ptr, idx_seg.get(), kRows);
            EXPECT_EQ(idx_batched.batch_sizes, expected_batches) << label;
            ExpectSameFilterResult(
                raw_batched.result, idx_batched.result, label + " (batched)");
            ExpectSameFilterResult(
                EvaluateFilter(expr_ptr, raw_seg.get(), kRows),
                EvaluateFilter(expr_ptr, idx_seg.get(), kRows),
                label + " (FilterBitsNode)");
        }
    }

    // 3. Array == and != with BITMAP + INVERTED on the same field (including
    //    NULL and empty arrays), compared against raw-data scan.
    {
        auto schema = std::make_shared<Schema>();
        auto arr_fid = schema->AddDebugArrayField(
            "arr_multi", DataType::INT64, /*nullable=*/true);
        const std::vector<std::vector<int64_t>> rows = {
            {1, 2},     // 0: exact match
            {2, 1},     // 1: same elements, different order
            {1, 2, 3},  // 2: superset
            {},         // 3: empty non-null array
            {},         // 4: NULL
            {1, 2},     // 5: exact match
            {5},        // 6: disjoint
        };
        std::vector<Array> values;
        values.reserve(rows.size());
        for (const auto& row : rows) {
            proto::schema::ScalarField data;
            auto* out = data.mutable_long_data();
            for (int64_t v : row) {
                out->add_data(v);
            }
            values.emplace_back(data);
        }
        const uint8_t validity = 0x6F;  // row 4 is NULL; all others valid
        auto field_data =
            std::make_shared<FieldData<Array>>(DataType::ARRAY, true);
        field_data->FillFieldData(values.data(), &validity, values.size(), 0);

        RawFieldFiles raw_files;
        auto raw_seg = CreateSealedSegment(schema);
        raw_seg->LoadFieldData(raw_files.Prepare(arr_fid, {field_data}));

        RawFieldFiles idx_files;
        auto idx_seg = CreateSealedSegment(schema);
        idx_seg->LoadFieldData(idx_files.Prepare(arr_fid, {field_data}));
        InstallIndexWithId(*idx_seg,
                           arr_fid,
                           DataType::ARRAY,
                           7821,
                           BuildIndex(arr_fid,
                                      DataType::ARRAY,
                                      milvus::index::BITMAP_INDEX_TYPE,
                                      {field_data},
                                      Config::object(),
                                      DataType::INT64),
                           {},
                           DataType::INT64);
        InstallIndexWithId(*idx_seg,
                           arr_fid,
                           DataType::ARRAY,
                           7822,
                           BuildIndex(arr_fid,
                                      DataType::ARRAY,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {field_data},
                                      Config::object(),
                                      DataType::INT64),
                           {},
                           DataType::INT64);

        expr::ColumnInfo col_info(
            arr_fid, DataType::ARRAY, DataType::INT64, {}, /*nullable=*/true);
        proto::plan::GenericValue target_arr;
        target_arr.mutable_array_val()->set_same_type(true);
        target_arr.mutable_array_val()->add_array()->set_int64_val(1);
        target_arr.mutable_array_val()->add_array()->set_int64_val(2);

        auto arr_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            col_info, proto::plan::OpType::Equal, target_arr);
        auto arr_ne = std::make_shared<expr::UnaryRangeFilterExpr>(
            col_info, proto::plan::OpType::NotEqual, target_arr);

        ExpectSameFilterResult(
            EvaluateFilter(arr_eq, raw_seg.get(), values.size()),
            EvaluateFilter(arr_eq, idx_seg.get(), values.size()),
            "ARRAY<INT64> == [1, 2] with BITMAP+INVERTED");
        ExpectSameFilterResult(
            EvaluateFilter(arr_ne, raw_seg.get(), values.size()),
            EvaluateFilter(arr_ne, idx_seg.get(), values.size()),
            "ARRAY<INT64> != [1, 2] with BITMAP+INVERTED");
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

    // 5. Cold HYBRID alongside NGRAM promotes PrefixMatch without triggering
    //    lazy I/O (fallback family kBitmap still outranks NGRAM for prefix).
    {
        auto cold_schema = std::make_shared<Schema>();
        auto cold_plain_fid =
            cold_schema->AddDebugField("plain_str", DataType::VARCHAR);
        auto cold_hybrid_fid =
            cold_schema->AddDebugField("hybrid_ngram_str", DataType::VARCHAR);
        RawFieldFiles cold_files;
        auto cold_seg = CreateSealedSegment(cold_schema);
        cold_seg->LoadFieldData(cold_files.Prepare(cold_plain_fid, {str_data}));
        cold_seg->LoadFieldData(
            cold_files.Prepare(cold_hybrid_fid, {str_data}));

        InstallIndexWithId(*cold_seg,
                           cold_hybrid_fid,
                           DataType::VARCHAR,
                           7801,
                           BuildIndex(cold_hybrid_fid,
                                      DataType::VARCHAR,
                                      milvus::index::NGRAM_INDEX_TYPE,
                                      {str_data},
                                      {{milvus::index::MIN_GRAM, 2},
                                       {milvus::index::MAX_GRAM, 4}}));
        std::atomic<int> hybrid_factory_calls{0};
        segcore::LoadIndexInfo cold_hybrid{};
        cold_hybrid.field_id = cold_hybrid_fid.get();
        cold_hybrid.field_type = DataType::VARCHAR;
        cold_hybrid.index_id = 7802;
        cold_hybrid.index_params = {
            {milvus::index::INDEX_TYPE, milvus::index::HYBRID_INDEX_TYPE},
            {milvus::index::BITMAP_INDEX_CARDINALITY_LIMIT, "100"},
        };
        cold_hybrid.lazy_index_factory =
            [&](milvus::OpContext*) -> segcore::IndexInventory::ResolvedData {
            ++hybrid_factory_calls;
            ThrowInfo(ErrorCode::UnexpectedError,
                      "cold HYBRID factory must not run during reordering");
        };
        cold_seg->LoadIndex(cold_hybrid);

        auto cold_plain_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(cold_plain_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            StringLiteral("prefix_beta"));
        auto cold_prefix = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(cold_hybrid_fid, DataType::VARCHAR),
            proto::plan::OpType::PrefixMatch,
            StringLiteral("prefix"));
        const auto rendered = RenderReorderedAnd(
            cold_schema, cold_seg.get(), n, cold_plain_eq, cold_prefix);
        EXPECT_LT(rendered.find(tag(cold_hybrid_fid)),
                  rendered.find(tag(cold_plain_fid)))
            << rendered;
        EXPECT_EQ(hybrid_factory_calls.load(), 0);
    }

    // 6. System PK lookup index (PkIndexType::STL_SORT) is ignored by both
    //    scalar DetermineExecPath and conjunction reordering promotion.
    {
        constexpr FieldId kPkField(200);
        auto pk_entry = MakeCapEntry(kPkField,
                                     -200,
                                     "sort",
                                     DataType::VARCHAR,
                                     {.predicate = true,
                                      .pattern_match = true,
                                      .value_lookup = true,
                                      .cheap_value_lookup = true,
                                      .exact = true});
        pk_entry.pk_index_type = segcore::PkIndexType::STL_SORT;
        auto user_trie = MakeCapEntry(
            kPkField,
            7901,
            "marisa",
            DataType::VARCHAR,
            {.predicate = true, .pattern_match = true, .exact = true});

        exec::ExprIndexRequirement pk_prefix{
            .field_id = kPkField,
            .reader = exec::RequiredReader::PatternMatch,
            .value_type = DataType::VARCHAR,
            .has_pattern = true,
            .pattern_op = index::PatternOp::PrefixMatch,
            .pattern = "pre",
        };
        const auto pk_only_decision = exec::DetermineExecPath(
            pk_prefix, FieldIndexCapability(kPkField, {pk_entry}));
        EXPECT_EQ(pk_only_decision.path, exec::ExprExecPath::RawData);
        EXPECT_TRUE(pk_only_decision.candidates.empty());

        const auto coexisting_decision = exec::DetermineExecPath(
            pk_prefix, FieldIndexCapability(kPkField, {pk_entry, user_trie}));
        EXPECT_EQ(coexisting_decision.path, exec::ExprExecPath::ScalarIndex);
        EXPECT_EQ(CandidateIds(coexisting_decision),
                  (std::vector<int64_t>{7901}));

        auto pk_schema = std::make_shared<Schema>();
        auto pk_fid =
            pk_schema->AddDebugField("pk_str", DataType::VARCHAR, false);
        pk_schema->set_primary_field_id(pk_fid);
        auto other_fid =
            pk_schema->AddDebugField("other_str", DataType::VARCHAR);
        RawFieldFiles pk_files;
        auto pk_seg = CreateSealedSegment(pk_schema);
        pk_seg->LoadFieldData(pk_files.Prepare(pk_fid, {str_data}));
        pk_seg->LoadFieldData(pk_files.Prepare(other_fid, {str_data}));
        InstallIndexWithId(*pk_seg,
                           pk_fid,
                           DataType::VARCHAR,
                           -pk_fid.get(),
                           BuildIndex(pk_fid,
                                      DataType::VARCHAR,
                                      milvus::index::ASCENDING_SORT,
                                      {str_data}),
                           {{milvus::index::PK_INDEX_TYPE,
                             milvus::index::PK_INDEX_TYPE_STL_SORT}});

        auto other_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(other_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            StringLiteral("prefix_beta"));
        auto pk_prefix_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, DataType::VARCHAR),
            proto::plan::OpType::PrefixMatch,
            StringLiteral("prefix"));
        // Without a user index on pk_str, pk_prefix_expr stays in str_like_expr
        // behind other_eq (string_expr) instead of being promoted to indexed_expr.
        const auto rendered = RenderReorderedAnd(
            pk_schema, pk_seg.get(), n, pk_prefix_expr, other_eq);
        EXPECT_LT(rendered.find(tag(other_fid)), rendered.find(tag(pk_fid)))
            << "internal PK index must not promote predicate to indexed_expr: "
            << rendered;

        uint64_t pk_bits = 0;
        EvaluateWithFeatures(
            pk_schema, pk_seg.get(), n, pk_prefix_expr, pk_bits);
        EXPECT_TRUE(HasFeatureBit(pk_bits, FeatureBit::FilterPathBruteForce));
        EXPECT_FALSE(HasFeatureBit(pk_bits, FeatureBit::FilterIndexDeclined));
    }
}

// A query hint outranks the rule-based score: the named index is used even when
// another one scores better, and the hint's own order decides among several.
TEST(MultiScalarIndexExprTest, HintOutranksScore) {
    constexpr FieldId kField(100);
    const auto make_entry = [](int64_t id, const char* family) {
        milvus::segcore::IndexCapabilityEntry entry{milvus::segcore::IndexKey{
            kField, milvus::segcore::IndexIdentity::PreBuiltIndex(id)}};
        entry.family = family;
        entry.value_type = DataType::INT64;
        entry.caps.predicate = true;
        entry.caps.exact = true;
        return entry;
    };
    milvus::segcore::FieldIndexCapability caps(
        kField, {make_entry(6001, "inverted"), make_entry(6002, "bitmap")});

    milvus::exec::ExprIndexRequirement req;
    req.field_id = kField;
    req.reader = milvus::exec::RequiredReader::Predicate;
    req.value_type = DataType::INT64;
    EXPECT_EQ(
        milvus::exec::DetermineExecPath(req, caps).candidates.front().identity,
        milvus::segcore::IndexIdentity::PreBuiltIndex(6002));

    const std::vector<milvus::IndexHintOption> hint{
        {.field_id = kField.get(), .index_id = 6001}};
    req.index_hints = &hint;
    EXPECT_EQ(
        milvus::exec::DetermineExecPath(req, caps).candidates.front().identity,
        milvus::segcore::IndexIdentity::PreBuiltIndex(6001));

    const std::vector<milvus::IndexHintOption> other_field{
        {.field_id = 999, .index_id = 6001}};
    req.index_hints = &other_field;
    EXPECT_EQ(
        milvus::exec::DetermineExecPath(req, caps).candidates.front().identity,
        milvus::segcore::IndexIdentity::PreBuiltIndex(6002));
}

TEST(MultiScalarIndexExprTest,
     StrictHintRejectsLoadedIncompatibleAndAllowsAbsentIndex) {
    constexpr int64_t kNgramIndexId = 6101;
    constexpr int64_t kInvertedIndexId = 6102;
    constexpr int64_t kUnloadedIndexId = 6199;

    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto varchar_data = milvus::test::expr_index::StringField(kVarCharValues);

    auto run_strict_eq = [&](const segcore::SegmentInternalInterface* seg,
                             int64_t hinted_index_id,
                             bool strict) {
        proto::plan::GenericValue eq_val;
        eq_val.set_string_val("prefix_alpha");
        auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            eq_val);
        query::PlanOptions opts;
        opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = hinted_index_id}};
        opts.index_hint_strict = strict;

        std::vector<expr::TypedExprPtr> filters{eq_expr};
        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       seg,
                                                       kVarCharValues.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        exprs->Eval(0, 1, true, eval_ctx, results);
        return milvus::test::GetColumnVectorForTest(results[0]);
    };

    RawFieldFiles ngram_files;
    auto ngram_segment = CreateSealedSegment(schema);
    ngram_segment->LoadFieldData(
        ngram_files.Prepare(varchar_fid, {varchar_data}));
    InstallIndexWithId(*ngram_segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kNgramIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {varchar_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));

    // Non-strict falls back to raw scan; strict fails with unsupported_op.
    ExpectHitRows(run_strict_eq(ngram_segment.get(), kNgramIndexId, false),
                  {0},
                  "non-strict fallback over loaded incompatible NGRAM");
    try {
        (void)run_strict_eq(ngram_segment.get(), kNgramIndexId, true);
        FAIL() << "expected SegcoreError when loaded NGRAM cannot serve Equal";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
        EXPECT_NE(std::string(err.what()).find("unsupported_op"),
                  std::string::npos)
            << err.what();
    }

    // When a segment does NOT carry the hinted index (6199) at all (for example
    // a newly flushed, low-cardinality, or <1024-row segment), strict mode lets
    // the segment proceed with normal selection instead of failing the query.
    RawFieldFiles inv_files;
    auto inv_segment = CreateSealedSegment(schema);
    inv_segment->LoadFieldData(inv_files.Prepare(varchar_fid, {varchar_data}));
    InstallIndexWithId(*inv_segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kInvertedIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {varchar_data}));
    ExpectHitRows(run_strict_eq(inv_segment.get(), kUnloadedIndexId, true),
                  {0},
                  "strict hint on unloaded index passes through to INVERTED");
}

TEST(MultiScalarIndexExprTest, HintOrderOutranksFamilyPriority) {
    constexpr FieldId kField(100);
    auto make_entry = [&](int64_t index_id, const char* family) {
        milvus::segcore::IndexCapabilityEntry entry{milvus::segcore::IndexKey{
            kField, milvus::segcore::IndexIdentity::PreBuiltIndex(index_id)}};
        entry.family = family;
        entry.value_type = DataType::INT64;
        entry.caps.predicate = true;
        entry.caps.exact = true;
        return entry;
    };
    milvus::segcore::FieldIndexCapability caps(
        kField, {make_entry(6101, "bitmap"), make_entry(6102, "inverted")});

    milvus::exec::ExprIndexRequirement req;
    req.field_id = kField;
    req.reader = milvus::exec::RequiredReader::Predicate;
    req.value_type = DataType::INT64;
    const std::vector<milvus::IndexHintOption> hint{
        {.field_id = kField.get(), .index_id = 6102},
        {.field_id = kField.get(), .index_id = 6101},
    };
    req.index_hints = &hint;

    auto decision = milvus::exec::DetermineExecPath(req, caps);
    ASSERT_FALSE(decision.candidates.empty());
    EXPECT_EQ(decision.candidates.front().identity,
              milvus::segcore::IndexIdentity::PreBuiltIndex(6102));
}

TEST(MultiScalarIndexExprTest, StrictHintAllowsRawWhenFieldHasNoEntry) {
    auto schema = std::make_shared<Schema>();
    auto int_fid = schema->AddDebugField("int_field", DataType::INT64);
    auto int_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_data->FillFieldData(kInt64Values.data(), kInt64Values.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(int_fid, {int_data}));

    auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(int_fid, DataType::INT64),
        proto::plan::OpType::Equal,
        Int64Literal(40));
    query::PlanOptions opts;
    opts.index_hints = {{.field_id = int_fid.get(), .index_id = 6101}};
    opts.index_hint_strict = true;

    std::vector<expr::TypedExprPtr> filters{eq_expr};
    auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                   segment.get(),
                                                   kInt64Values.size(),
                                                   MAX_TIMESTAMP,
                                                   0,
                                                   0,
                                                   opts);
    auto ec = std::make_unique<exec::ExecContext>(qc.get());
    auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
    std::vector<VectorPtr> results;
    exec::EvalCtx eval_ctx(ec.get());
    ASSERT_NO_THROW(exprs->Eval(0, 1, true, eval_ctx, results));
    ExpectHitRows(milvus::test::GetColumnVectorForTest(results[0]),
                  {3, 4},
                  "unindexed segment passes strict hint via raw scan");
}

TEST(MultiScalarIndexExprTest, StrictHintIsScopedToItsJsonPath) {
    constexpr int64_t kIndexA = 6101;
    constexpr int64_t kIndexB = 6102;
    constexpr int64_t kUnloadedB = 6199;

    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    const std::vector<std::string> json_rows = {
        R"({"a": 1, "b": 10})",
        R"({"a": 2, "b": 20})",
        R"({"a": 1, "b": 30})",
    };
    auto json_field = milvus::test::expr_index::JsonField(json_rows);

    RawFieldFiles both_files;
    auto both_segment = CreateSealedSegment(schema);
    both_segment->LoadFieldData(both_files.Prepare(json_fid, {json_field}));
    InstallIndexWithId(
        *both_segment,
        json_fid,
        DataType::JSON,
        kIndexA,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}});
    InstallIndexWithId(
        *both_segment,
        json_fid,
        DataType::JSON,
        kIndexB,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "DOUBLE"}});

    auto eq_a = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::Equal,
        Int64Literal(1));
    auto eq_b = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"b"}),
        proto::plan::OpType::Equal,
        Int64Literal(20));
    auto both_expr = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::Or, eq_a, eq_b);

    auto eval_expr = [&](const segcore::SegmentInternalInterface* seg,
                         const expr::TypedExprPtr& expr,
                         int64_t hinted_id) {
        query::PlanOptions opts;
        opts.index_hints = {
            {.field_id = json_fid.get(), .index_id = hinted_id}};
        opts.index_hint_strict = true;
        std::vector<expr::TypedExprPtr> filters{expr};
        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, seg, json_rows.size(), MAX_TIMESTAMP, 0, 0, opts);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        exprs->Eval(0, 1, true, eval_ctx, results);
        return milvus::test::GetColumnVectorForTest(results[0]);
    };

    // Strict hint on /a succeeds while sibling /b uses its own /b index.
    ExpectHitRows(eval_expr(both_segment.get(), both_expr, kIndexA),
                  {0, 1, 2},
                  "strict /a hint does not block /b index");

    // Hinting an unloaded index on /b lets the segment fall back to raw data
    // on /b without failing strict mode even when /a is loaded on the segment.
    RawFieldFiles only_a_files;
    auto only_a_segment = CreateSealedSegment(schema);
    only_a_segment->LoadFieldData(only_a_files.Prepare(json_fid, {json_field}));
    InstallIndexWithId(
        *only_a_segment,
        json_fid,
        DataType::JSON,
        kIndexA,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}});
    ExpectHitRows(eval_expr(only_a_segment.get(), eq_b, kUnloadedB),
                  {1},
                  "unloaded /b hint passes strict mode via raw scan");
}

TEST(MultiScalarIndexExprTest,
     StrictHintConstantFoldValueLookupAndOffsetContract) {
    constexpr int64_t kNgramIndexId = 7451;
    constexpr int64_t kSortIndexId = 7452;

    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto left_int_fid = schema->AddDebugField("left_int", DataType::INT64);
    auto right_int_fid = schema->AddDebugField("right_int", DataType::INT64);

    auto varchar_data = milvus::test::expr_index::StringField(kVarCharValues);
    auto int_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_data->FillFieldData(kInt64Values.data(), kInt64Values.size());

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {varchar_data}));
    segment->LoadFieldData(files.Prepare(left_int_fid, {int_data}));
    segment->LoadFieldData(files.Prepare(right_int_fid, {int_data}));

    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kNgramIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {varchar_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
    InstallIndexWithId(*segment,
                       left_int_fid,
                       DataType::INT64,
                       kSortIndexId,
                       BuildIndex(left_int_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {int_data}));

    // 1. Non-nullable IS NOT NULL is constant-folded from schema: no index
    //    requirement, no brute-force metric, and passes strict mode.
    {
        auto is_not_null = std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(
                varchar_fid, DataType::VARCHAR, {}, /*nullable=*/false),
            proto::plan::NullExpr_NullOp_IsNotNull);
        query::PlanOptions opts;
        opts.feature_recorder = std::make_shared<FeatureRecorder>();
        opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = kNgramIndexId}};
        opts.index_hint_strict = true;

        std::vector<expr::TypedExprPtr> filters{is_not_null};
        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       kVarCharValues.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
        auto seg_expr =
            std::dynamic_pointer_cast<exec::SegmentExpr>(exprs->expr(0));
        ASSERT_NE(seg_expr, nullptr);
        EXPECT_FALSE(seg_expr->GetIndexRequirement().has_value());
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        ASSERT_NO_THROW(exprs->Eval(0, 1, true, eval_ctx, results));
        auto col = milvus::test::GetColumnVectorForTest(results[0]);
        ASSERT_NE(col, nullptr);
        EXPECT_EQ(col->size(), kVarCharValues.size());
        const uint64_t bits = opts.feature_recorder->Bits();
        EXPECT_EQ(bits & (uint64_t{1} << static_cast<uint32_t>(
                              FeatureBit::FilterPathBruteForce)),
                  0u);
    }

    // 2. ValueLookup expressions (PhyCompareFilterExpr) are full-scan value
    //    reads rather than index-pruning paths: strict hints on a column read
    //    only by CompareExpr fail with InvalidParameter even if the hinted
    //    index supports ValueLookup (STL_SORT), whereas combining with a
    //    pruning predicate on the same field satisfies strict mode.
    {
        auto str_cmp =
            std::make_shared<expr::CompareExpr>(varchar_fid,
                                                varchar_fid,
                                                DataType::VARCHAR,
                                                DataType::VARCHAR,
                                                proto::plan::OpType::Equal);
        query::PlanOptions bad_opts;
        bad_opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = kNgramIndexId}};
        bad_opts.index_hint_strict = true;

        std::vector<expr::TypedExprPtr> bad_filters{str_cmp};
        auto bad_qc =
            std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                 segment.get(),
                                                 kVarCharValues.size(),
                                                 MAX_TIMESTAMP,
                                                 0,
                                                 0,
                                                 bad_opts);
        auto bad_ec = std::make_unique<exec::ExecContext>(bad_qc.get());
        auto fallback_exprs =
            std::make_unique<exec::ExprSet>(bad_filters, bad_ec.get());
        std::vector<VectorPtr> fallback_results;
        exec::EvalCtx fallback_eval_ctx(bad_ec.get());
        EXPECT_THROW(fallback_exprs->Eval(
                         0, 1, true, fallback_eval_ctx, fallback_results),
                     SegcoreError);

        // Multi-predicate tree-level consumption: when another leaf on the same
        // field consumes the hinted NGRAM index, an incompatible sibling leaf
        // falls back cleanly under strict.
        proto::plan::GenericValue eq_lit;
        eq_lit.set_string_val("prefix_alpha");
        auto str_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            eq_lit);
        proto::plan::GenericValue like_lit;
        like_lit.set_string_val("alpha");
        auto str_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            like_lit);
        auto mixed_and = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, str_eq, str_like);
        std::vector<expr::TypedExprPtr> mixed_filters{mixed_and};
        auto mixed_ec = std::make_unique<exec::ExecContext>(bad_qc.get());
        auto mixed_exprs =
            std::make_unique<exec::ExprSet>(mixed_filters, mixed_ec.get());
        std::vector<VectorPtr> mixed_results;
        exec::EvalCtx mixed_eval_ctx(mixed_ec.get());
        ASSERT_NO_THROW(
            mixed_exprs->Eval(0, 1, true, mixed_eval_ctx, mixed_results));
        ExpectHitRows(
            milvus::test::GetColumnVectorForTest(mixed_results[0]),
            {0},
            "v == prefix_alpha AND v LIKE %alpha% under strict ngram");

        // CompareExpr alone with strict STL_SORT hint rejects because
        // ValueLookup does not satisfy pruning index_hints.
        auto int_cmp =
            std::make_shared<expr::CompareExpr>(left_int_fid,
                                                right_int_fid,
                                                DataType::INT64,
                                                DataType::INT64,
                                                proto::plan::OpType::Equal);
        query::PlanOptions sort_opts;
        sort_opts.index_hints = {
            {.field_id = left_int_fid.get(), .index_id = kSortIndexId}};
        sort_opts.index_hint_strict = true;

        auto sort_qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                            segment.get(),
                                                            kInt64Values.size(),
                                                            MAX_TIMESTAMP,
                                                            0,
                                                            0,
                                                            sort_opts);
        auto sort_ec = std::make_unique<exec::ExecContext>(sort_qc.get());
        auto cmp_only = std::make_unique<exec::ExprSet>(
            std::vector<expr::TypedExprPtr>{int_cmp}, sort_ec.get());
        std::vector<VectorPtr> cmp_results;
        exec::EvalCtx cmp_eval_ctx(sort_ec.get());
        try {
            cmp_only->Eval(0, 1, true, cmp_eval_ctx, cmp_results);
            FAIL() << "expected strict failure for CompareExpr-only query";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(err.what()).find("unsupported_op"),
                      std::string::npos)
                << err.what();
        }

        // Adding a pruning predicate on left_int consumes kSortIndexId and
        // satisfies strict mode across the tree.
        auto int_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(left_int_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(kInt64Values[0]));
        auto cmp_and_eq = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, int_cmp, int_eq);
        auto ok_ec = std::make_unique<exec::ExecContext>(sort_qc.get());
        auto ok_exprs = std::make_unique<exec::ExprSet>(
            std::vector<expr::TypedExprPtr>{cmp_and_eq}, ok_ec.get());
        std::vector<VectorPtr> ok_results;
        exec::EvalCtx ok_eval_ctx(ok_ec.get());
        ASSERT_NO_THROW(ok_exprs->Eval(0, 1, true, ok_eval_ctx, ok_results));
    }

    // 3. SupportOffsetInput() stays a pure structural capability probe while
    //    UsesHintedIndex() lets ElementFilterBitsNode disable offset mode when
    //    a hinted index was selected.
    {
        auto eq_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(left_int_fid, DataType::INT64),
            proto::plan::OpType::Equal,
            Int64Literal(kInt64Values[0]));
        query::PlanOptions strict_opts;
        strict_opts.index_hints = {
            {.field_id = left_int_fid.get(), .index_id = kSortIndexId}};
        strict_opts.index_hint_strict = true;

        std::vector<expr::TypedExprPtr> filters{eq_expr};
        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       kInt64Values.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       strict_opts);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
        EXPECT_TRUE(exprs->expr(0)->SupportOffsetInput());
        EXPECT_TRUE(exprs->expr(0)->UsesHintedIndex());
        EXPECT_TRUE(exprs->expr(0)->CanExecuteAllAtOnce());
    }
}

TEST(MultiScalarIndexExprTest, PatternMatchHintOrderAndStrictNgramReason) {
    constexpr int64_t kTrieIndexId = 7401;
    constexpr int64_t kNgramIndexId = 7402;

    auto schema = std::make_shared<Schema>();
    auto varchar_fid =
        schema->AddDebugField("varchar_field", DataType::VARCHAR);
    auto field_data = milvus::test::expr_index::StringField(kVarCharValues);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {field_data}));
    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kTrieIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::MARISA_TRIE,
                                  {field_data}));
    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kNgramIndexId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {field_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));

    auto eval_with_options = [&](const expr::TypedExprPtr& expr,
                                 const query::PlanOptions& opts) {
        std::vector<expr::TypedExprPtr> filters{expr};
        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       kVarCharValues.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        exprs->Eval(0, 1, true, eval_ctx, results);
        return milvus::test::GetColumnVectorForTest(results[0]);
    };

    proto::plan::GenericValue alpha_pat;
    alpha_pat.set_string_val("alpha");
    auto inner_alpha = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        alpha_pat,
        std::vector<proto::plan::GenericValue>{});

    // 1. Hint [Trie, Ngram] must pick Marisa Trie (index 0 in hint order)
    //    rather than letting Ngram preempt it.
    {
        query::PlanOptions opts;
        opts.feature_recorder = std::make_shared<FeatureRecorder>();
        opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = kTrieIndexId},
            {.field_id = varchar_fid.get(), .index_id = kNgramIndexId},
        };
        auto res = eval_with_options(inner_alpha, opts);
        ExpectHitRows(res, {0, 1}, "InnerMatch alpha via hinted Trie");
        const uint64_t bits = opts.feature_recorder->Bits();
        const auto has_bit = [bits](FeatureBit b) {
            return (bits & (uint64_t{1} << static_cast<uint32_t>(b))) != 0;
        };
        EXPECT_TRUE(has_bit(FeatureBit::ScalarIndexTrie));
        EXPECT_FALSE(has_bit(FeatureBit::ScalarIndexNgram));
    }

    // 2. Reversing the hint [Ngram, Trie] must pick Ngram.
    {
        query::PlanOptions opts;
        opts.feature_recorder = std::make_shared<FeatureRecorder>();
        opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = kNgramIndexId},
            {.field_id = varchar_fid.get(), .index_id = kTrieIndexId},
        };
        auto res = eval_with_options(inner_alpha, opts);
        ExpectHitRows(res, {0, 1}, "InnerMatch alpha via hinted Ngram");
        const uint64_t bits = opts.feature_recorder->Bits();
        const auto has_bit = [bits](FeatureBit b) {
            return (bits & (uint64_t{1} << static_cast<uint32_t>(b))) != 0;
        };
        EXPECT_TRUE(has_bit(FeatureBit::ScalarIndexNgram));
        EXPECT_FALSE(has_bit(FeatureBit::ScalarIndexTrie));
    }

    // 3. Single NGRAM strict hint on a too-short literal ("al", min_gram=3)
    //    must preserve "literal_not_supported" instead of "capability_mismatch".
    {
        proto::plan::GenericValue short_pat;
        short_pat.set_string_val("al");
        auto inner_short = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            short_pat,
            std::vector<proto::plan::GenericValue>{});

        query::PlanOptions opts;
        opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = kNgramIndexId}};
        opts.index_hint_strict = true;
        try {
            eval_with_options(inner_short, opts);
            FAIL() << "expected SegcoreError for strict too-short ngram hint";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(err.what()).find("unsupported_literal"),
                      std::string::npos)
                << err.what();
        }
    }

    // 4. Conjunction of >=2 LIKE predicates (batch PhyLikeConjunctExpr fusion)
    //    satisfies strict NGRAM hint when literals >= min_gram, and fails with
    //    unsupported_literal when literals < min_gram.
    {
        proto::plan::GenericValue prefix_pat;
        prefix_pat.set_string_val("prefix");
        auto inner_prefix = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            prefix_pat,
            std::vector<proto::plan::GenericValue>{});
        auto like_and_ok = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, inner_prefix, inner_alpha);

        query::PlanOptions strict_ngram_opts;
        strict_ngram_opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = kNgramIndexId}};
        strict_ngram_opts.index_hint_strict = true;
        ExpectHitRows(eval_with_options(like_and_ok, strict_ngram_opts),
                      {0},
                      "fused LIKE conjunction under strict NGRAM hint");

        proto::plan::GenericValue short_a;
        short_a.set_string_val("al");
        auto like_short_a = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            short_a,
            std::vector<proto::plan::GenericValue>{});
        proto::plan::GenericValue short_b;
        short_b.set_string_val("be");
        auto like_short_b = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            short_b,
            std::vector<proto::plan::GenericValue>{});
        auto like_and_short = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, like_short_a, like_short_b);
        try {
            eval_with_options(like_and_short, strict_ngram_opts);
            FAIL() << "expected SegcoreError for strict short LIKE conjunction";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(err.what()).find("unsupported_literal"),
                      std::string::npos)
                << err.what();
        }
    }
}

TEST(MultiScalarIndexExprTest,
     PkPredicateKeepsPkIndexOnUnrelatedSameFieldHint) {
    constexpr int64_t kNgramIndexId = 7501;
    constexpr int64_t kTrieIndexId = 7502;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::VARCHAR);
    schema->set_primary_field_id(pk_fid);
    const std::vector<std::string> pk_vals = {
        "a_alpha", "b_beta", "c_alpha", "d_gamma"};
    auto pk_data = milvus::test::expr_index::StringField(pk_vals);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_data}));
    InstallIndexWithId(*segment,
                       pk_fid,
                       DataType::VARCHAR,
                       kNgramIndexId,
                       BuildIndex(pk_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {pk_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
    InstallIndexWithId(
        *segment,
        pk_fid,
        DataType::VARCHAR,
        kTrieIndexId,
        BuildIndex(
            pk_fid, DataType::VARCHAR, milvus::index::MARISA_TRIE, {pk_data}));

    auto gt_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(pk_fid, DataType::VARCHAR),
        proto::plan::OpType::GreaterThan,
        StringLiteral("a_alpha"));
    auto like_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(pk_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        StringLiteral("alpha"));
    auto combined = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, gt_expr, like_expr);

    // Hinting only kNgramIndexId: pk > 'a_alpha' must stay on PkIndex instead
    // of opening the unhinted sibling Marisa Trie index.
    {
        query::PlanOptions opts;
        opts.feature_recorder = std::make_shared<FeatureRecorder>();
        opts.index_hints = {
            {.field_id = pk_fid.get(), .index_id = kNgramIndexId}};
        opts.index_hint_strict = true;

        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       pk_vals.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(
            std::vector<expr::TypedExprPtr>{combined}, ec.get());
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        ASSERT_NO_THROW(exprs->Eval(0, 1, true, eval_ctx, results));
        ExpectHitRows(milvus::test::GetColumnVectorForTest(results[0]),
                      {2},
                      "pk > a_alpha AND pk LIKE %alpha% keeps PkIndex");
        const uint64_t bits = opts.feature_recorder->Bits();
        const auto has_bit = [bits](FeatureBit b) {
            return (bits & (uint64_t{1} << static_cast<uint32_t>(b))) != 0;
        };
        EXPECT_TRUE(has_bit(FeatureBit::FilterPathPkIndex));
        EXPECT_TRUE(has_bit(FeatureBit::ScalarIndexNgram));
        EXPECT_FALSE(has_bit(FeatureBit::ScalarIndexTrie));
    }

    // Explicitly hinting kTrieIndexId overrides PkIndex for pk > 'a_alpha'.
    {
        query::PlanOptions opts;
        opts.feature_recorder = std::make_shared<FeatureRecorder>();
        opts.index_hints = {
            {.field_id = pk_fid.get(), .index_id = kTrieIndexId}};
        opts.index_hint_strict = true;

        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       pk_vals.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(
            std::vector<expr::TypedExprPtr>{gt_expr}, ec.get());
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        ASSERT_NO_THROW(exprs->Eval(0, 1, true, eval_ctx, results));
        ExpectHitRows(milvus::test::GetColumnVectorForTest(results[0]),
                      {1, 2, 3},
                      "explicit Trie hint overrides PkIndex");
        const uint64_t bits = opts.feature_recorder->Bits();
        const auto has_bit = [bits](FeatureBit b) {
            return (bits & (uint64_t{1} << static_cast<uint32_t>(b))) != 0;
        };
        EXPECT_TRUE(has_bit(FeatureBit::ScalarIndexTrie));
        EXPECT_FALSE(has_bit(FeatureBit::FilterPathPkIndex));
    }
}

TEST(MultiScalarIndexExprTest,
     LeafCacheSignaturePreservesDefaultAndIsolatesJsonCastFunction) {
    constexpr int64_t kPlainDoubleIdx = 7511;
    constexpr int64_t kCastDoubleIdx = 7512;

    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    const std::vector<std::string> json_rows = {
        R"({"a": 1.0})",
        R"({"a": "1.0"})",
        R"({"a": 2.0})",
    };
    auto json_field = milvus::test::expr_index::JsonField(json_rows);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema, milvus::empty_index_meta, 7510);
    segment->LoadFieldData(files.Prepare(json_fid, {json_field}));
    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        kPlainDoubleIdx,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}});
    InstallIndexWithId(*segment,
                       json_fid,
                       DataType::JSON,
                       kCastDoubleIdx,
                       BuildIndex(json_fid,
                                  DataType::JSON,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {json_field},
                                  {{JSON_PATH, "/a"},
                                   {JSON_CAST_TYPE, "DOUBLE"},
                                   {JSON_CAST_FUNCTION, "STRING_TO_DOUBLE"}}),
                       {{JSON_PATH, "/a"},
                        {JSON_CAST_TYPE, "DOUBLE"},
                        {JSON_CAST_FUNCTION, "STRING_TO_DOUBLE"}});

    auto& manager = exec::ExprResCacheManager::Instance();
    const bool prev_enabled = exec::ExprResCacheManager::IsEnabled();
    exec::ExprResCacheManager::SetEnabled(false);
    manager.Clear();
    exec::CacheConfig cfg;
    cfg.mode = exec::CacheMode::Memory;
    cfg.mem_max_bytes = 1U << 20;
    cfg.materialization_max_bytes = 1U << 20;
    cfg.compression_enabled = false;
    cfg.admission_threshold = 1;
    ASSERT_TRUE(manager.SetConfig(cfg));
    exec::ExprResCacheManager::SetEnabled(true);
    auto restore_cache = [&]() {
        exec::ExprResCacheManager::SetEnabled(false);
        manager.Clear();
        exec::ExprResCacheManager::SetEnabled(prev_enabled);
    };

    proto::plan::GenericValue one;
    one.set_float_val(1.0);
    auto eq_one = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::Equal,
        one);

    auto run = [&](int64_t hinted_id) {
        query::PlanOptions opts;
        opts.index_hints = {
            {.field_id = json_fid.get(), .index_id = hinted_id}};
        opts.index_hint_strict = true;
        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       json_rows.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(
            std::vector<expr::TypedExprPtr>{eq_one}, ec.get());
        auto raw_expr = exprs->expr(0);
        if (auto adapter = std::dynamic_pointer_cast<exec::RawExprCacheAdapter>(
                raw_expr)) {
            raw_expr = adapter->wrapped_expr();
        }
        auto seg_expr = std::dynamic_pointer_cast<exec::SegmentExpr>(raw_expr);
        EXPECT_NE(seg_expr, nullptr);
        if (seg_expr == nullptr) {
            return std::make_pair(ColumnVectorPtr{}, false);
        }
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        exprs->Eval(0, 1, true, eval_ctx, results);
        return std::make_pair(
            milvus::test::GetColumnVectorForTest(results[0]),
            seg_expr->MakeLeafCacheSignature() == seg_expr->CacheSignature());
    };

    try {
        // Plain DOUBLE index keeps raw CacheSignature() and matches only 1.0.
        auto [plain_res, plain_uses_raw_sig] = run(kPlainDoubleIdx);
        EXPECT_TRUE(plain_uses_raw_sig);
        ExpectHitRows(plain_res, {0}, "plain DOUBLE index matches numeric 1.0");

        // STRING_TO_DOUBLE index isolates its leaf cache signature and matches
        // both numeric 1.0 and string "1.0" without hitting the plain entry.
        auto [cast_res, cast_uses_raw_sig] = run(kCastDoubleIdx);
        EXPECT_FALSE(cast_uses_raw_sig);
        ExpectHitRows(
            cast_res, {0, 1}, "STRING_TO_DOUBLE index matches 1.0 and \"1.0\"");
    } catch (...) {
        restore_cache();
        throw;
    }
    restore_cache();
}

TEST(MultiScalarIndexExprTest, InternalPredicateIgnoresUserIndexHints) {
    constexpr int64_t kTagNgramId = 7521;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto tag_fid = schema->AddDebugField("sys_tag", DataType::VARCHAR);

    const std::vector<int64_t> pks = {1, 2, 3};
    const std::vector<std::string> tags = {
        "tag_alpha", "tag_beta", "tag_alpha"};
    auto pk_data = std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    pk_data->FillFieldData(pks.data(), pks.size());
    auto tag_data = milvus::test::expr_index::StringField(tags);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(pk_fid, {pk_data}));
    segment->LoadFieldData(files.Prepare(tag_fid, {tag_data}));
    InstallIndexWithId(*segment,
                       tag_fid,
                       DataType::VARCHAR,
                       kTagNgramId,
                       BuildIndex(tag_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {tag_data},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));

    auto pk_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(pk_fid, DataType::INT64),
        proto::plan::OpType::GreaterThan,
        Int64Literal(0));
    auto tag_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(tag_fid, DataType::VARCHAR),
        proto::plan::OpType::Equal,
        StringLiteral("tag_alpha"));
    tag_eq->SetIndexHintsAllowed(false);
    auto combined = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, pk_gt, tag_eq);

    query::PlanOptions opts;
    opts.index_hints = {{.field_id = tag_fid.get(), .index_id = kTagNgramId}};
    opts.index_hint_strict = true;

    auto qc = std::make_shared<exec::QueryContext>(
        DEAFULT_QUERY_ID, segment.get(), pks.size(), MAX_TIMESTAMP, 0, 0, opts);
    auto ec = std::make_unique<exec::ExecContext>(qc.get());
    auto exprs = std::make_unique<exec::ExprSet>(
        std::vector<expr::TypedExprPtr>{combined}, ec.get());
    std::vector<VectorPtr> results;
    exec::EvalCtx eval_ctx(ec.get());
    ASSERT_NO_THROW(exprs->Eval(0, 1, true, eval_ctx, results));
    ExpectHitRows(milvus::test::GetColumnVectorForTest(results[0]),
                  {0, 2},
                  "internal predicate ignores user strict hints");
}

TEST(MultiScalarIndexExprTest,
     TextMatchAndEntityTTLIgnoreStrictScalarIndexHints) {
    // 1. TEXT_MATCH always binds its dedicated full-text index rather than
    //    routing through scalar index_hints: non-strict scalar hints let
    //    TEXT_MATCH succeed via the text index, whereas strict scalar hints on
    //    the same field fail with capability_mismatch when unconsumed.
    {
        constexpr FieldId kTextField(101);
        constexpr int64_t kNgramIndexId = 7601;

        auto schema = std::make_shared<Schema>();
        schema->AddField(FieldMeta(FieldName("pk"),
                                   FieldId(100),
                                   DataType::INT64,
                                   /*nullable=*/false,
                                   std::nullopt));
        schema->set_primary_field_id(FieldId(100));
        std::map<std::string, std::string> analyzer_params;
        schema->AddField(FieldMeta(FieldName("str"),
                                   kTextField,
                                   DataType::VARCHAR,
                                   65536,
                                   /*nullable=*/false,
                                   /*enable_match=*/true,
                                   /*enable_analyzer=*/true,
                                   analyzer_params,
                                   std::nullopt));

        const std::vector<std::string> docs = {"football basketball",
                                               "swimming tennis"};
        auto str_data = milvus::test::expr_index::StringField(docs);

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(kTextField, {str_data}));
        segment->CreateTextIndex(kTextField);
        InstallIndexWithId(*segment,
                           kTextField,
                           DataType::VARCHAR,
                           kNgramIndexId,
                           BuildIndex(kTextField,
                                      DataType::VARCHAR,
                                      milvus::index::NGRAM_INDEX_TYPE,
                                      {str_data},
                                      {{milvus::index::MIN_GRAM, 3},
                                       {milvus::index::MAX_GRAM, 4}}));

        proto::plan::GenericValue query_val;
        query_val.set_string_val("football");
        auto text_match_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(kTextField, DataType::VARCHAR),
            proto::plan::OpType::TextMatch,
            query_val,
            std::vector<proto::plan::GenericValue>{Int64Literal(0)});

        auto eval_text_match = [&](bool strict) {
            query::PlanOptions opts;
            opts.index_hints = {
                {.field_id = kTextField.get(), .index_id = kNgramIndexId}};
            opts.index_hint_strict = strict;
            std::vector<expr::TypedExprPtr> filters{text_match_expr};
            auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                           segment.get(),
                                                           docs.size(),
                                                           MAX_TIMESTAMP,
                                                           0,
                                                           0,
                                                           opts);
            auto ec = std::make_unique<exec::ExecContext>(qc.get());
            auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
            std::vector<VectorPtr> results;
            exec::EvalCtx eval_ctx(ec.get());
            exprs->Eval(0, 1, true, eval_ctx, results);
            return milvus::test::GetColumnVectorForTest(results[0]);
        };

        ExpectHitRows(eval_text_match(/*strict=*/false),
                      {0},
                      "non-strict scalar hint lets TEXT_MATCH use text index");
        try {
            (void)eval_text_match(/*strict=*/true);
            FAIL() << "expected strict scalar hint to reject unconsumed NGRAM "
                      "under TEXT_MATCH";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(err.what()).find("unsupported_op"),
                      std::string::npos)
                << err.what();
        }
    }

    // 2. Internal Entity-TTL expression compiled alongside a user filter must
    //    not inherit user index_hints / index_hint_strict when evaluated with
    //    OffsetVector input (IterativeFilterNode).
    {
        auto schema = std::make_shared<Schema>();
        auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk_fid);
        auto ttl_fid =
            schema->AddDebugField("ttl_ts", DataType::TIMESTAMPTZ, true);
        schema->set_ttl_field_id(ttl_fid);

        const std::vector<int64_t> pks = {1, 2, 3, 4};
        const std::vector<int64_t> ttls = {1000, 2000, 3000, 4000};
        const uint8_t valid = 0x0F;
        auto pk_data =
            std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
        pk_data->FillFieldData(pks.data(), pks.size());
        auto ttl_data =
            std::make_shared<FieldData<int64_t>>(DataType::TIMESTAMPTZ, true);
        ttl_data->FillFieldData(ttls.data(), &valid, ttls.size(), 0);

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(pk_fid, {pk_data}));
        segment->LoadFieldData(files.Prepare(ttl_fid, {ttl_data}));
        InstallIndexWithId(*segment,
                           ttl_fid,
                           DataType::TIMESTAMPTZ,
                           7603,
                           BuildIndex(ttl_fid,
                                      DataType::TIMESTAMPTZ,
                                      milvus::index::ASCENDING_SORT,
                                      {ttl_data}));

        auto pk_gt = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(pk_fid, DataType::INT64),
            proto::plan::OpType::GreaterThan,
            Int64Literal(1));
        query::PlanOptions opts;
        opts.index_hints = {{.field_id = ttl_fid.get(), .index_id = 7603}};
        opts.index_hint_strict = true;

        std::vector<expr::TypedExprPtr> filters{pk_gt};
        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID,
            segment.get(),
            pks.size(),
            MAX_TIMESTAMP,
            0,
            0,
            opts,
            std::make_shared<exec::QueryConfig>(),
            nullptr,
            std::unordered_map<std::string,
                               std::shared_ptr<exec::BaseConfig>>{},
            /*entity_ttl_physical_time_us=*/2500);
        qc->set_read_schema(schema);
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(
            filters, ec.get(), /*null_rejecting=*/true);

        exec::OffsetVector offsets{0, 1, 2, 3};
        exec::EvalCtx eval_ctx(ec.get(), &offsets);
        std::vector<VectorPtr> results;
        ASSERT_NO_THROW(exprs->Eval(0, 1, true, eval_ctx, results));
        auto col = milvus::test::GetColumnVectorForTest(results[0]);
        ExpectHitRows(
            col, {2, 3}, "pk > 1 AND ttl > 2500 with strict hint on ttl");
    }
}

TEST(MultiScalarIndexExprTest,
     StrictHintJsonSiblingPathsDoNotCrossMaskWhileSamePathFallbackPasses) {
    constexpr int64_t kIndexA = 7701;
    constexpr int64_t kIndexBNgram = 7702;
    constexpr int64_t kIndexBShortNgram = 7703;

    auto schema = std::make_shared<Schema>();
    auto json_fid = schema->AddDebugField("json_field", DataType::JSON);
    const std::vector<std::string> json_rows = {
        R"({"a": 1, "b": "axb"})",
        R"({"a": 1, "b": "axyb"})",
        R"({"a": 2, "b": "axb"})",
    };
    auto json_field = milvus::test::expr_index::JsonField(json_rows);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(json_fid, {json_field}));
    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        kIndexA,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}});
    InstallIndexWithId(*segment,
                       json_fid,
                       DataType::JSON,
                       kIndexBNgram,
                       BuildIndex(json_fid,
                                  DataType::JSON,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {json_field},
                                  {{JSON_PATH, "/b"},
                                   {JSON_CAST_TYPE, "VARCHAR"},
                                   {milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}),
                       {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "VARCHAR"}});
    InstallIndexWithId(*segment,
                       json_fid,
                       DataType::JSON,
                       kIndexBShortNgram,
                       BuildIndex(json_fid,
                                  DataType::JSON,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {json_field},
                                  {{JSON_PATH, "/b"},
                                   {JSON_CAST_TYPE, "VARCHAR"},
                                   {milvus::index::MIN_GRAM, 2},
                                   {milvus::index::MAX_GRAM, 4}}),
                       {{JSON_PATH, "/b"}, {JSON_CAST_TYPE, "VARCHAR"}});

    auto eval_json = [&](const expr::TypedExprPtr& expr,
                         const std::vector<IndexHintOption>& hints,
                         bool strict) {
        query::PlanOptions opts;
        opts.index_hints = hints;
        opts.index_hint_strict = strict;
        std::vector<expr::TypedExprPtr> filters{expr};
        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       json_rows.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        auto ec = std::make_unique<exec::ExecContext>(qc.get());
        auto exprs = std::make_unique<exec::ExprSet>(filters, ec.get());
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(ec.get());
        exprs->Eval(0, 1, true, eval_ctx, results);
        return milvus::test::GetColumnVectorForTest(results[0]);
    };

    auto eq_a = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
        proto::plan::OpType::Equal,
        Int64Literal(1));

    // 1. j["a"] == 1 AND j["b"] LIKE "%x%" with index_hints=[idx_a, idx_b_ngram]
    //    where j["b"] literal "x" < min_gram(3) (or capability mismatch) must
    //    fail strict validation rather than letting idx_a on /a mask /b.
    proto::plan::GenericValue x_pat;
    x_pat.set_string_val("x");
    auto like_b_short = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"b"}),
        proto::plan::OpType::InnerMatch,
        x_pat);
    auto a_and_short_b = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, eq_a, like_b_short);

    const std::vector<IndexHintOption> sibling_hints = {
        {.field_id = json_fid.get(), .index_id = kIndexA},
        {.field_id = json_fid.get(), .index_id = kIndexBNgram},
    };
    ExpectHitRows(eval_json(a_and_short_b, sibling_hints, /*strict=*/false),
                  {0, 1},
                  "advisory [idx_a, idx_b_ngram] falls back on /b");
    try {
        (void)eval_json(a_and_short_b, sibling_hints, /*strict=*/true);
        FAIL() << "expected strict failure when j[\"b\"] cannot consume "
                  "idx_b_ngram";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
        EXPECT_NE(std::string(err.what()).find("unsupported_literal"),
                  std::string::npos)
            << err.what();
    }

    proto::plan::GenericValue axb_val;
    axb_val.set_string_val("axb");
    auto eq_b_str = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"b"}),
        proto::plan::OpType::Equal,
        axb_val);
    auto a_and_eq_b = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, eq_a, eq_b_str);
    try {
        (void)eval_json(a_and_eq_b, sibling_hints, /*strict=*/true);
        FAIL() << "expected strict failure when j[\"b\"] == 'axb' fails NGRAM "
                  "capability";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
        EXPECT_NE(std::string(err.what()).find("unsupported_op"),
                  std::string::npos)
            << err.what();
    }

    // 2. Target-level OR fallback on the SAME JSON path /b remains valid:
    //    [kIndexBNgram(min=3), kIndexBShortNgram(min=2)] on "%xy%" uses rank-1
    //    kIndexBShortNgram and passes strict mode!
    proto::plan::GenericValue xy_pat;
    xy_pat.set_string_val("xy");
    auto like_b_xy = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(json_fid, DataType::JSON, {"b"}),
        proto::plan::OpType::InnerMatch,
        xy_pat);
    auto a_and_xy_b = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, eq_a, like_b_xy);
    const std::vector<IndexHintOption> same_path_fallback = {
        {.field_id = json_fid.get(), .index_id = kIndexA},
        {.field_id = json_fid.get(), .index_id = kIndexBNgram},
        {.field_id = json_fid.get(), .index_id = kIndexBShortNgram},
    };
    ExpectHitRows(eval_json(a_and_xy_b, same_path_fallback, /*strict=*/true),
                  {1},
                  "same-path JSON NGRAM fallback list passes strict mode");
}

TEST(MultiScalarIndexExprTest,
     CanPromoteToIndexedExprHonorsIndexHintsForNgramFusionAndFmIndex) {
    // (a) Hinted NGRAM on PrefixMatch (s LIKE 'prefix%' AND s LIKE 'pre%') stays
    //     in like_indices for PhyLikeConjunctExpr batch fusion even when
    //     unhinted MARISA and INVERTED indexes exist on the field.
    {
        constexpr int64_t kTrieId = 7801;
        constexpr int64_t kInvId = 7802;
        constexpr int64_t kNgramId = 7803;

        auto schema = std::make_shared<Schema>();
        auto varchar_fid =
            schema->AddDebugField("varchar_field", DataType::VARCHAR);
        auto field_data = milvus::test::expr_index::StringField(kVarCharValues);

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(varchar_fid, {field_data}));
        InstallIndexWithId(*segment,
                           varchar_fid,
                           DataType::VARCHAR,
                           kTrieId,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::MARISA_TRIE,
                                      {field_data}));
        InstallIndexWithId(*segment,
                           varchar_fid,
                           DataType::VARCHAR,
                           kInvId,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::INVERTED_INDEX_TYPE,
                                      {field_data}));
        InstallIndexWithId(*segment,
                           varchar_fid,
                           DataType::VARCHAR,
                           kNgramId,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::NGRAM_INDEX_TYPE,
                                      {field_data},
                                      {{milvus::index::MIN_GRAM, 3},
                                       {milvus::index::MAX_GRAM, 4}}));

        proto::plan::GenericValue p1;
        p1.set_string_val("prefix");
        auto prefix_a = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::PrefixMatch,
            p1);
        proto::plan::GenericValue p2;
        p2.set_string_val("pre");
        auto prefix_b = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::PrefixMatch,
            p2);
        auto prefix_and = std::make_shared<expr::LogicalBinaryExpr>(
            expr::LogicalBinaryExpr::OpType::And, prefix_a, prefix_b);

        query::PlanOptions opts;
        opts.feature_recorder = std::make_shared<FeatureRecorder>();
        opts.index_hints = {
            {.field_id = varchar_fid.get(), .index_id = kNgramId}};

        auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                       segment.get(),
                                                       kVarCharValues.size(),
                                                       MAX_TIMESTAMP,
                                                       0,
                                                       0,
                                                       opts);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext ec(qc.get());
        auto compiled = exec::CompileExpressions({prefix_and}, &ec, {}, false);
        ASSERT_EQ(compiled.size(), 1u);
        auto conjunct =
            std::dynamic_pointer_cast<exec::PhyConjunctFilterExpr>(compiled[0]);
        ASSERT_NE(conjunct, nullptr);
        exec::EvalCtx eval_ctx(&ec);
        VectorPtr out;
        conjunct->Eval(eval_ctx, out);
        ExpectHitRows(std::dynamic_pointer_cast<ColumnVector>(out),
                      {0, 2, 4, 6, 8},
                      "hinted NGRAM fuses PrefixMatch conjunction");
        ASSERT_EQ(conjunct->GetInputsRef().size(), 3u);
        EXPECT_NE(std::dynamic_pointer_cast<exec::PhyLikeConjunctExpr>(
                      conjunct->GetInputsRef().back()),
                  nullptr);
        const uint64_t bits = opts.feature_recorder->Bits();
        const auto has_bit = [bits](FeatureBit b) {
            return (bits & (uint64_t{1} << static_cast<uint32_t>(b))) != 0;
        };
        EXPECT_TRUE(has_bit(FeatureBit::ScalarIndexNgram));
        EXPECT_FALSE(has_bit(FeatureBit::ScalarIndexTrie));
        EXPECT_FALSE(has_bit(FeatureBit::ScalarIndexInverted));
    }

    // (b) Hinted FMINDEX on InnerMatch / PostfixMatch promotes to indexed_expr
    //     ahead of unindexed predicates (and skips PhyLikeConjunctExpr on
    //     multi-LIKE) even when unhinted NGRAM exists on the field.
    {
        constexpr int64_t kFmId = 7811;
        constexpr int64_t kNgramId = 7812;

        std::vector<std::string> rows(200, std::string(400, 'x'));
        rows[3] = "hdr_needle_one_sfx";
        rows[7] = "hdr_needle_one_tail";

        auto schema = std::make_shared<Schema>();
        auto varchar_fid =
            schema->AddDebugField("varchar_field", DataType::VARCHAR);
        auto plain_fid =
            schema->AddDebugField("plain_field", DataType::VARCHAR);
        auto field_data = milvus::test::expr_index::StringField(rows);

        RawFieldFiles files;
        auto segment = CreateSealedSegment(schema);
        segment->LoadFieldData(files.Prepare(varchar_fid, {field_data}));
        segment->LoadFieldData(files.Prepare(plain_fid, {field_data}));
        InstallIndexWithId(*segment,
                           varchar_fid,
                           DataType::VARCHAR,
                           kFmId,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::FMINDEX_INDEX_TYPE,
                                      {field_data}));
        InstallIndexWithId(*segment,
                           varchar_fid,
                           DataType::VARCHAR,
                           kNgramId,
                           BuildIndex(varchar_fid,
                                      DataType::VARCHAR,
                                      milvus::index::NGRAM_INDEX_TYPE,
                                      {field_data},
                                      {{milvus::index::MIN_GRAM, 3},
                                       {milvus::index::MAX_GRAM, 4}}));

        proto::plan::GenericValue plain_lit;
        plain_lit.set_string_val("hdr_needle_one_sfx");
        auto plain_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(plain_fid, DataType::VARCHAR),
            proto::plan::OpType::Equal,
            plain_lit);

        proto::plan::GenericValue inner_lit;
        inner_lit.set_string_val("needle_one");
        auto inner_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            inner_lit);

        proto::plan::GenericValue suffix_lit;
        suffix_lit.set_string_val("_sfx");
        auto postfix_like = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::PostfixMatch,
            suffix_lit);

        // Single-LIKE InnerMatch promoted ahead of unindexed plain_eq.
        {
            auto single_and = std::make_shared<expr::LogicalBinaryExpr>(
                expr::LogicalBinaryExpr::OpType::And, plain_eq, inner_like);
            query::PlanOptions opts;
            opts.feature_recorder = std::make_shared<FeatureRecorder>();
            opts.index_hints = {
                {.field_id = varchar_fid.get(), .index_id = kFmId}};
            auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                           segment.get(),
                                                           rows.size(),
                                                           MAX_TIMESTAMP,
                                                           0,
                                                           0,
                                                           opts);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(segment->CaptureReadSnapshot());
            exec::ExecContext ec(qc.get());
            auto compiled =
                exec::CompileExpressions({single_and}, &ec, {}, false);
            ASSERT_EQ(compiled.size(), 1u);
            const auto rendered = compiled[0]->ToString();
            const auto fm_pos =
                rendered.find("FieldId:" + std::to_string(varchar_fid.get()));
            const auto plain_pos =
                rendered.find("FieldId:" + std::to_string(plain_fid.get()));
            ASSERT_NE(fm_pos, std::string::npos);
            ASSERT_NE(plain_pos, std::string::npos);
            EXPECT_LT(fm_pos, plain_pos) << rendered;

            exec::EvalCtx eval_ctx(&ec);
            VectorPtr out;
            compiled[0]->Eval(eval_ctx, out);
            ExpectHitRows(std::dynamic_pointer_cast<ColumnVector>(out),
                          {3},
                          "single InnerMatch via hinted FMINDEX");
            const uint64_t bits = opts.feature_recorder->Bits();
            const auto has_bit = [bits](FeatureBit b) {
                return (bits & (uint64_t{1} << static_cast<uint32_t>(b))) != 0;
            };
            EXPECT_TRUE(has_bit(FeatureBit::ScalarIndexFmindex));
            EXPECT_FALSE(has_bit(FeatureBit::ScalarIndexNgram));
        }

        // Multi-LIKE (InnerMatch + PostfixMatch) promoted to indexed_expr
        // without PhyLikeConjunctExpr when FMINDEX is hinted.
        {
            auto inner_and_postfix = std::make_shared<expr::LogicalBinaryExpr>(
                expr::LogicalBinaryExpr::OpType::And, inner_like, postfix_like);
            auto multi_and = std::make_shared<expr::LogicalBinaryExpr>(
                expr::LogicalBinaryExpr::OpType::And,
                plain_eq,
                inner_and_postfix);
            query::PlanOptions opts;
            opts.feature_recorder = std::make_shared<FeatureRecorder>();
            opts.index_hints = {
                {.field_id = varchar_fid.get(), .index_id = kFmId}};
            auto qc = std::make_shared<exec::QueryContext>(DEAFULT_QUERY_ID,
                                                           segment.get(),
                                                           rows.size(),
                                                           MAX_TIMESTAMP,
                                                           0,
                                                           0,
                                                           opts);
            qc->set_read_schema(schema);
            qc->set_read_snapshot(segment->CaptureReadSnapshot());
            exec::ExecContext ec(qc.get());
            auto compiled =
                exec::CompileExpressions({multi_and}, &ec, {}, false);
            ASSERT_EQ(compiled.size(), 1u);
            auto conjunct =
                std::dynamic_pointer_cast<exec::PhyConjunctFilterExpr>(
                    compiled[0]);
            ASSERT_NE(conjunct, nullptr);
            const auto rendered = conjunct->ToString();
            const auto fm_pos =
                rendered.find("FieldId:" + std::to_string(varchar_fid.get()));
            const auto plain_pos =
                rendered.find("FieldId:" + std::to_string(plain_fid.get()));
            ASSERT_NE(fm_pos, std::string::npos);
            ASSERT_NE(plain_pos, std::string::npos);
            EXPECT_LT(fm_pos, plain_pos) << rendered;

            exec::EvalCtx eval_ctx(&ec);
            VectorPtr out;
            conjunct->Eval(eval_ctx, out);
            ExpectHitRows(
                std::dynamic_pointer_cast<ColumnVector>(out),
                {3},
                "multi-LIKE InnerMatch+PostfixMatch via hinted FMINDEX");
            ASSERT_EQ(conjunct->GetInputsRef().size(), 3u);
            EXPECT_EQ(std::dynamic_pointer_cast<exec::PhyLikeConjunctExpr>(
                          conjunct->GetInputsRef().back()),
                      nullptr);
            const uint64_t bits = opts.feature_recorder->Bits();
            const auto has_bit = [bits](FeatureBit b) {
                return (bits & (uint64_t{1} << static_cast<uint32_t>(b))) != 0;
            };
            EXPECT_TRUE(has_bit(FeatureBit::ScalarIndexFmindex));
            EXPECT_FALSE(has_bit(FeatureBit::ScalarIndexNgram));
        }
    }
}

TEST(MultiScalarIndexExprTest,
     NonHintConstantFoldedPredicatesMatchRawAndStayOffIndex) {
    // Verify non-hint queries for constant-folded paths (empty json_contains,
    // non-nullable IS NULL/IS NOT NULL, and empty JSON IN []) stay off scalar
    // indexes and match raw-data scans exactly.
    auto schema = std::make_shared<Schema>();
    auto str_fid = schema->AddDebugField("str", DataType::VARCHAR);
    auto int_fid = schema->AddDebugField("num", DataType::INT64);
    auto json_fid = schema->AddDebugField("j", DataType::JSON);

    const std::vector<std::string> str_rows = {"a", "b", "c", "d"};
    const std::vector<int64_t> int_rows = {1, 2, 3, 4};
    const std::vector<std::string> json_rows = {
        R"({"tags": [1, 2], "k": "a"})",
        R"({"tags": [], "k": "b"})",
        R"({"k": "c"})",
        R"({"tags": [3], "k": "d"})",
    };

    auto str_data = milvus::test::expr_index::StringField(str_rows);
    auto int_data =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    int_data->FillFieldData(int_rows.data(), int_rows.size());
    auto json_data = milvus::test::expr_index::JsonField(json_rows);

    RawFieldFiles raw_files;
    auto raw_seg = CreateSealedSegment(schema);
    raw_seg->LoadFieldData(raw_files.Prepare(str_fid, {str_data}));
    raw_seg->LoadFieldData(raw_files.Prepare(int_fid, {int_data}));
    raw_seg->LoadFieldData(raw_files.Prepare(json_fid, {json_data}));

    RawFieldFiles idx_files;
    auto idx_seg = CreateSealedSegment(schema);
    idx_seg->LoadFieldData(idx_files.Prepare(str_fid, {str_data}));
    idx_seg->LoadFieldData(idx_files.Prepare(int_fid, {int_data}));
    idx_seg->LoadFieldData(idx_files.Prepare(json_fid, {json_data}));

    InstallIndexWithId(*idx_seg,
                       str_fid,
                       DataType::VARCHAR,
                       8901,
                       BuildIndex(str_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {str_data}));
    InstallIndexWithId(*idx_seg,
                       int_fid,
                       DataType::INT64,
                       8902,
                       BuildIndex(int_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {int_data}));
    InstallIndexWithId(
        *idx_seg,
        json_fid,
        DataType::JSON,
        8903,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_data},
                   {{JSON_PATH, "/tags"}, {JSON_CAST_TYPE, "ARRAY_DOUBLE"}}),
        {{JSON_PATH, "/tags"}, {JSON_CAST_TYPE, "ARRAY_DOUBLE"}});
    InstallIndexWithId(
        *idx_seg,
        json_fid,
        DataType::JSON,
        8904,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_data},
                   {{JSON_PATH, "/k"}, {JSON_CAST_TYPE, "VARCHAR"}}),
        {{JSON_PATH, "/k"}, {JSON_CAST_TYPE, "VARCHAR"}});

    using Op = proto::plan::JSONContainsExpr;
    const std::vector<std::pair<std::string, expr::TypedExprPtr>> cases = {
        {"non-nullable VARCHAR IS NULL",
         std::make_shared<expr::NullExpr>(
             expr::ColumnInfo(str_fid, DataType::VARCHAR, {}, false),
             proto::plan::NullExpr_NullOp_IsNull)},
        {"non-nullable VARCHAR IS NOT NULL",
         std::make_shared<expr::NullExpr>(
             expr::ColumnInfo(str_fid, DataType::VARCHAR, {}, false),
             proto::plan::NullExpr_NullOp_IsNotNull)},
        {"non-nullable INT64 IS NULL",
         std::make_shared<expr::NullExpr>(
             expr::ColumnInfo(int_fid, DataType::INT64, {}, false),
             proto::plan::NullExpr_NullOp_IsNull)},
        {"empty json_contains_all",
         std::make_shared<expr::JsonContainsExpr>(
             expr::ColumnInfo(json_fid, DataType::JSON, {"tags"}),
             Op::ContainsAll,
             true,
             std::vector<proto::plan::GenericValue>{})},
        {"empty json_contains_any",
         std::make_shared<expr::JsonContainsExpr>(
             expr::ColumnInfo(json_fid, DataType::JSON, {"tags"}),
             Op::ContainsAny,
             true,
             std::vector<proto::plan::GenericValue>{})},
        {"empty JSON path IN []",
         std::make_shared<expr::TermFilterExpr>(
             expr::ColumnInfo(json_fid, DataType::JSON, {"k"}),
             std::vector<proto::plan::GenericValue>{})},
    };

    const size_t n = str_rows.size();
    for (const auto& [label, expr_ptr] : cases) {
        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, idx_seg.get(), n, MAX_TIMESTAMP);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(idx_seg->CaptureReadSnapshot());
        exec::ExecContext ec(qc.get());
        auto compiled = exec::CompileExpressions({expr_ptr}, &ec, {}, false);
        ASSERT_EQ(compiled.size(), 1u) << label;
        auto seg_expr =
            std::dynamic_pointer_cast<exec::SegmentExpr>(compiled[0]);
        ASSERT_NE(seg_expr, nullptr) << label;
        EXPECT_FALSE(seg_expr->GetIndexRequirement().has_value()) << label;

        uint64_t bits = 0;
        auto idx_res =
            EvaluateWithFeatures(schema, idx_seg.get(), n, expr_ptr, bits);
        ASSERT_NE(idx_res, nullptr) << label;
        EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::FilterPathScalarIndex))
            << label;
        EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexInverted))
            << label;
        EXPECT_FALSE(HasFeatureBit(bits, FeatureBit::ScalarIndexStlSort))
            << label;
        ExpectSameFilterResult(EvaluateFilter(expr_ptr, raw_seg.get(), n),
                               EvaluateFilter(expr_ptr, idx_seg.get(), n),
                               label + " vs raw");
    }
}

TEST(MultiScalarIndexExprTest,
     StrictIndexHintReportsIndexUnusableOnFmIndexCostGuardAndBrokenReader) {
    constexpr int64_t kFmId = 7951;
    constexpr int64_t kJsonOtherId = 7952;
    constexpr int64_t kJsonBrokenAId = 7953;

    auto schema = std::make_shared<Schema>();
    auto varchar_fid = schema->AddDebugField("title", DataType::VARCHAR);
    auto json_fid = schema->AddDebugField("meta", DataType::JSON);

    auto str_field = milvus::test::expr_index::StringField(kVarCharValues);
    const std::vector<std::string> jsons(kVarCharValues.size(),
                                         R"({"a": 1, "other": 2})");
    auto json_field = milvus::test::expr_index::JsonField(jsons);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(varchar_fid, {str_field}));
    segment->LoadFieldData(files.Prepare(json_fid, {json_field}));

    InstallIndexWithId(*segment,
                       varchar_fid,
                       DataType::VARCHAR,
                       kFmId,
                       BuildIndex(varchar_fid,
                                  DataType::VARCHAR,
                                  milvus::index::FMINDEX_INDEX_TYPE,
                                  {str_field}));
    InstallIndexWithId(
        *segment,
        json_fid,
        DataType::JSON,
        kJsonOtherId,
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/other"}, {JSON_CAST_TYPE, "DOUBLE"}}),
        {{JSON_PATH, "/other"}, {JSON_CAST_TYPE, "DOUBLE"}});

    struct UnusableJsonPathsReader final : index::IIndexReaderBase {
        explicit UnusableJsonPathsReader(index::IIndexReaderBasePtr inner)
            : inner_(std::move(inner)), caps_(inner_->Caps()) {
            caps_.json_paths = true;
        }
        index::ReaderCaps
        Caps() const override {
            return caps_;
        }
        index::Domain
        CoordDomain() const override {
            return inner_->CoordDomain();
        }
        int64_t
        Count() const override {
            return inner_->Count();
        }
        DataType
        ValueType() const override {
            return inner_->ValueType();
        }
        index::IIndexReaderBasePtr inner_;
        index::ReaderCaps caps_;
    };
    auto broken_json_a =
        BuildIndex(json_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {json_field},
                   {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}});
    milvus::test::expr_index::DecorateIndex(
        broken_json_a,
        [](index::IIndexReaderBasePtr inner) -> index::IIndexReaderBasePtr {
            return std::make_unique<UnusableJsonPathsReader>(std::move(inner));
        });
    InstallIndexWithId(*segment,
                       json_fid,
                       DataType::JSON,
                       kJsonBrokenAId,
                       std::move(broken_json_a),
                       {{JSON_PATH, "/a"}, {JSON_CAST_TYPE, "DOUBLE"}});

    const auto n = kVarCharValues.size();
    auto eval_with_opts = [&](const expr::TypedExprPtr& expr_ptr,
                              const query::PlanOptions& opts) {
        std::vector<expr::TypedExprPtr> filters{expr_ptr};
        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP, 0, 0, opts);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext ec(qc.get());
        exec::ExprSet exprs(filters, &ec);
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(&ec);
        exprs.Eval(0, 1, true, eval_ctx, results);
        return milvus::test::GetColumnVectorForTest(results[0]);
    };

    // 1. High-hit FMINDEX cost-guard decline falls back in advisory mode and
    //    reports "unusable" (not "unsupported_literal") in strict mode.
    {
        proto::plan::GenericValue pat;
        pat.set_string_val("beta");
        auto inner_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(varchar_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat);

        query::PlanOptions advisory_opts;
        advisory_opts.index_hints = {{.field_id = varchar_fid.get(),
                                      .index_id = kFmId,
                                      .index_name = "idx_title_fm"}};
        ExpectHitRows(eval_with_opts(inner_expr, advisory_opts),
                      {2, 3, 6},
                      "advisory FMINDEX cost-guard fallback matches raw scan");

        query::PlanOptions strict_opts = advisory_opts;
        strict_opts.index_hint_strict = true;
        try {
            (void)eval_with_opts(inner_expr, strict_opts);
            FAIL() << "expected strict index_hints rejection on FMINDEX "
                      "cost-guard decline";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(err.what())
                          .find("index_hints index \"idx_title_fm\" on field "
                                "\"title\" cannot be satisfied (strict mode): "
                                "unusable"),
                      std::string::npos)
                << err.what();
        }
    }

    // 2. Post-pin reader open failure reports "unusable", outranking
    //    pre-pin "path_uncovered" on another hinted sibling.
    {
        auto json_a_eq = std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(json_fid, DataType::JSON, {"a"}),
            proto::plan::OpType::Equal,
            Int64Literal(1),
            std::vector<proto::plan::GenericValue>());

        query::PlanOptions strict_opts;
        strict_opts.index_hint_strict = true;
        strict_opts.index_hints = {
            {.field_id = json_fid.get(),
             .index_id = kJsonOtherId,
             .index_name = "idx_meta_other"},
            {.field_id = json_fid.get(),
             .index_id = kJsonBrokenAId,
             .index_name = "idx_meta_broken_a"},
        };
        try {
            (void)eval_with_opts(json_a_eq, strict_opts);
            FAIL() << "expected strict index_hints rejection on broken reader";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            EXPECT_NE(
                std::string(err.what())
                    .find("index_hints index \"idx_meta_broken_a\" on field "
                          "\"meta\" path \"/a\" cannot be satisfied "
                          "(strict mode): unusable"),
                std::string::npos)
                << err.what();
        }
    }
}

TEST(MultiScalarIndexExprTest,
     StrictHintSourceFormattingAndMultiHintAttribution) {
    constexpr int64_t kTitleInvId = 8101;
    constexpr int64_t kTitleNg4Id = 8102;
    constexpr int64_t kTitleNg3Id = 8103;
    constexpr int64_t kScoreSortId = 8104;
    constexpr int64_t kMetaDelimId = 8105;
    constexpr int64_t kDynTopId = 8106;
    constexpr int64_t kDynNestedId = 8107;
    constexpr int64_t kReviewsBodyNgId = 8108;

    auto schema = std::make_shared<Schema>();
    auto title_fid = schema->AddDebugField("title", DataType::VARCHAR);
    auto score_fid = schema->AddDebugField("score", DataType::INT64);
    auto meta_fid = schema->AddDebugField("meta", DataType::JSON);
    auto dyn_fid = schema->AddDebugField("$meta", DataType::JSON);
    schema->set_dynamic_field_id(dyn_fid);
    auto reviews_body_fid =
        schema->AddDebugField("reviews[body]", DataType::VARCHAR);

    const auto n = kVarCharValues.size();
    auto title_field = milvus::test::expr_index::StringField(kVarCharValues);
    auto reviews_field = milvus::test::expr_index::StringField(kVarCharValues);
    auto score_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    score_field->FillFieldData(kInt64Values.data(), n);

    const std::string kWeirdKey = "a, strict mode): 'b";
    const std::string kWeirdPtr = milvus::Json::pointer({kWeirdKey});
    std::vector<std::string> meta_jsons(n,
                                        R"({"a, strict mode): 'b": "hello"})");
    std::vector<std::string> dyn_jsons(
        n, R"({"dyn_str": "hello", "dyn_obj": {"k": "world"}})");
    auto meta_field = milvus::test::expr_index::JsonField(meta_jsons);
    auto dyn_field = milvus::test::expr_index::JsonField(dyn_jsons);

    RawFieldFiles files;
    auto segment = CreateSealedSegment(schema);
    segment->LoadFieldData(files.Prepare(title_fid, {title_field}));
    segment->LoadFieldData(files.Prepare(score_fid, {score_field}));
    segment->LoadFieldData(files.Prepare(meta_fid, {meta_field}));
    segment->LoadFieldData(files.Prepare(dyn_fid, {dyn_field}));
    segment->LoadFieldData(files.Prepare(reviews_body_fid, {reviews_field}));

    InstallIndexWithId(*segment,
                       title_fid,
                       DataType::VARCHAR,
                       kTitleInvId,
                       BuildIndex(title_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {title_field}));
    InstallIndexWithId(*segment,
                       title_fid,
                       DataType::VARCHAR,
                       kTitleNg4Id,
                       BuildIndex(title_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {title_field},
                                  {{milvus::index::MIN_GRAM, 4},
                                   {milvus::index::MAX_GRAM, 5}}));
    InstallIndexWithId(*segment,
                       title_fid,
                       DataType::VARCHAR,
                       kTitleNg3Id,
                       BuildIndex(title_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {title_field},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));
    InstallIndexWithId(*segment,
                       score_fid,
                       DataType::INT64,
                       kScoreSortId,
                       BuildIndex(score_fid,
                                  DataType::INT64,
                                  milvus::index::ASCENDING_SORT,
                                  {score_field}));
    InstallIndexWithId(
        *segment,
        meta_fid,
        DataType::JSON,
        kMetaDelimId,
        BuildIndex(meta_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {meta_field},
                   {{JSON_PATH, kWeirdPtr}, {JSON_CAST_TYPE, "VARCHAR"}}),
        {{JSON_PATH, kWeirdPtr}, {JSON_CAST_TYPE, "VARCHAR"}});
    InstallIndexWithId(
        *segment,
        dyn_fid,
        DataType::JSON,
        kDynTopId,
        BuildIndex(dyn_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {dyn_field},
                   {{JSON_PATH, "/dyn_str"}, {JSON_CAST_TYPE, "VARCHAR"}}),
        {{JSON_PATH, "/dyn_str"}, {JSON_CAST_TYPE, "VARCHAR"}});
    InstallIndexWithId(
        *segment,
        dyn_fid,
        DataType::JSON,
        kDynNestedId,
        BuildIndex(dyn_fid,
                   DataType::JSON,
                   milvus::index::INVERTED_INDEX_TYPE,
                   {dyn_field},
                   {{JSON_PATH, "/dyn_obj/k"}, {JSON_CAST_TYPE, "VARCHAR"}}),
        {{JSON_PATH, "/dyn_obj/k"}, {JSON_CAST_TYPE, "VARCHAR"}});
    InstallIndexWithId(*segment,
                       reviews_body_fid,
                       DataType::VARCHAR,
                       kReviewsBodyNgId,
                       BuildIndex(reviews_body_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {reviews_field},
                                  {{milvus::index::MIN_GRAM, 4},
                                   {milvus::index::MAX_GRAM, 5}}));

    auto expect_strict_error = [&](const expr::TypedExprPtr& expr_ptr,
                                   std::vector<IndexHintOption> hints,
                                   const std::string& want_sub) {
        query::PlanOptions opts;
        opts.index_hint_strict = true;
        opts.index_hints = std::move(hints);
        std::vector<expr::TypedExprPtr> filters{expr_ptr};
        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP, 0, 0, opts);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        exec::ExecContext ec(qc.get());
        exec::ExprSet exprs(filters, &ec);
        std::vector<VectorPtr> results;
        exec::EvalCtx eval_ctx(&ec);
        try {
            exprs.Eval(0, 1, true, eval_ctx, results);
            FAIL() << "expected strict failure containing: " << want_sub;
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            const std::string msg(err.what());
            EXPECT_NE(msg.find(want_sub), std::string::npos) << msg;
            EXPECT_EQ(msg.find("$meta"), std::string::npos) << msg;
        }
    };

    // 1. Multi-hint fallback attribution: ["idx_inv", "idx_ng4"] on LIKE "%al%"
    //    must blame idx_ng4 (unsupported_literal), NOT idx_inv!
    proto::plan::GenericValue pat_al;
    pat_al.set_string_val("al");
    auto title_like_al = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(title_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        pat_al);
    expect_strict_error(
        title_like_al,
        {{.field_id = title_fid.get(),
          .index_id = kTitleInvId,
          .index_name = "idx_title_inv"},
         {.field_id = title_fid.get(),
          .index_id = kTitleNg4Id,
          .index_name = "idx_title_ng4"}},
        R"(index_hints index "idx_title_ng4" on field "title" cannot be satisfied (strict mode): unsupported_literal)");

    // Equal gate specificity tie-breaks to the user's first hint ("idx_title_ng3").
    proto::plan::GenericValue pat_a;
    pat_a.set_string_val("a");
    auto title_like_a = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(title_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        pat_a);
    expect_strict_error(
        title_like_a,
        {{.field_id = title_fid.get(),
          .index_id = kTitleNg3Id,
          .index_name = "idx_title_ng3"},
         {.field_id = title_fid.get(),
          .index_id = kTitleNg4Id,
          .index_name = "idx_title_ng4"}},
        R"(index_hints index "idx_title_ng3" on field "title" cannot be satisfied (strict mode): unsupported_literal)");

    // 2. BinaryArithOpEvalRangeExpr (`score + 10 == 50`) uses ValueLookup as a
    //    storage fallback, which does NOT satisfy pruning index_hints in strict mode.
    auto score_arith = std::make_shared<expr::BinaryArithOpEvalRangeExpr>(
        expr::ColumnInfo(score_fid, DataType::INT64),
        proto::plan::OpType::Equal,
        proto::plan::ArithOpType::Add,
        Int64Literal(50),
        Int64Literal(10));
    expect_strict_error(
        score_arith,
        {{.field_id = score_fid.get(),
          .index_id = kScoreSortId,
          .index_name = "idx_score_sort"}},
        R"(index_hints index "idx_score_sort" on field "score" cannot be satisfied (strict mode): unsupported_op)");

    // 3. Static JSON path containing delimiters, dynamic top-level & nested paths
    //    (hiding "$meta"), and StructArray subfield name.
    expect_strict_error(
        std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(meta_fid, DataType::JSON, {kWeirdKey}),
            proto::plan::OpType::Equal,
            Int64Literal(42)),
        {{.field_id = meta_fid.get(),
          .index_id = kMetaDelimId,
          .index_name = "idx_meta_delim"}},
        fmt::format(
            "index_hints index \"idx_meta_delim\" on field \"meta\" path "
            "\"{}\" cannot be satisfied (strict mode): type_mismatch",
            kWeirdPtr));

    expect_strict_error(
        std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(dyn_fid, DataType::JSON, {"dyn_str"}, true),
            proto::plan::OpType::InnerMatch,
            pat_al),
        {{.field_id = dyn_fid.get(),
          .index_id = kDynTopId,
          .index_name = "idx_dyn_str"}},
        R"(index_hints index "idx_dyn_str" on field "dyn_str" cannot be satisfied (strict mode): unsupported_op)");

    expect_strict_error(
        std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(dyn_fid, DataType::JSON, {"dyn_obj", "k"}, true),
            proto::plan::OpType::Equal,
            Int64Literal(99)),
        {{.field_id = dyn_fid.get(),
          .index_id = kDynNestedId,
          .index_name = "idx_dyn_nested"}},
        R"(index_hints index "idx_dyn_nested" on field "dyn_obj" path "/k" cannot be satisfied (strict mode): type_mismatch)");

    expect_strict_error(
        std::make_shared<expr::UnaryRangeFilterExpr>(
            expr::ColumnInfo(reviews_body_fid, DataType::VARCHAR),
            proto::plan::OpType::InnerMatch,
            pat_al),
        {{.field_id = reviews_body_fid.get(),
          .index_id = kReviewsBodyNgId,
          .index_name = "idx_reviews_body"}},
        R"(index_hints index "idx_reviews_body" on field "reviews[body]" cannot be satisfied (strict mode): unsupported_literal)");
}

namespace {
std::atomic<int> g_hint_in_filter_hook_calls{0};

class InFilterSupportingSegment final : public ChunkedSegmentSealedImpl {
 public:
    explicit InFilterSupportingSegment(SchemaPtr schema)
        : ChunkedSegmentSealedImpl(std::move(schema),
                                   milvus::empty_index_meta,
                                   SegcoreConfig::default_config(),
                                   /*segment_id=*/0,
                                   /*sorted=*/false) {
    }

    bool
    SupportsFilterStrategy(milvus::OpContext* /*op_ctx*/,
                           FieldId /*field_id*/,
                           knowhere::FilterStrategy strategy,
                           bool* out_is_disk_index = nullptr) const override {
        if (out_is_disk_index != nullptr) {
            *out_is_disk_index = false;
        }
        return strategy == knowhere::FilterStrategy::Pre ||
               strategy == knowhere::FilterStrategy::In;
    }
};
}  // namespace

TEST(MultiScalarIndexExprTest,
     IndexHintsBypassInFilterAdmissionAndEnforceStrict) {
    constexpr int64_t kTitleInvId = 8201;
    constexpr int64_t kTitleNg3Id = 8202;

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk_fid);
    auto vec_fid =
        schema->AddDebugField("vec", DataType::VECTOR_FLOAT, 16, "L2");
    auto title_fid = schema->AddDebugField("title", DataType::VARCHAR);
    auto score_fid = schema->AddDebugField("score", DataType::INT64);

    const auto n = kVarCharValues.size();
    auto title_field = milvus::test::expr_index::StringField(kVarCharValues);
    auto score_field =
        std::make_shared<FieldData<int64_t>>(DataType::INT64, false);
    score_field->FillFieldData(kInt64Values.data(), n);

    RawFieldFiles files;
    auto segment = std::make_unique<InFilterSupportingSegment>(schema);
    segment->LoadFieldData(files.Prepare(title_fid, {title_field}));
    segment->LoadFieldData(files.Prepare(score_fid, {score_field}));

    InstallIndexWithId(*segment,
                       title_fid,
                       DataType::VARCHAR,
                       kTitleInvId,
                       BuildIndex(title_fid,
                                  DataType::VARCHAR,
                                  milvus::index::INVERTED_INDEX_TYPE,
                                  {title_field}));
    InstallIndexWithId(*segment,
                       title_fid,
                       DataType::VARCHAR,
                       kTitleNg3Id,
                       BuildIndex(title_fid,
                                  DataType::VARCHAR,
                                  milvus::index::NGRAM_INDEX_TYPE,
                                  {title_field},
                                  {{milvus::index::MIN_GRAM, 3},
                                   {milvus::index::MAX_GRAM, 4}}));

    // `title LIKE '%beta%' AND score == 40` matches only row 3.
    // `score` has no scalar index, so it acts as a heavy scan leaf eligible
    // for auto in_filter sampling when no index_hints are supplied.
    auto title_like_beta = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(title_fid, DataType::VARCHAR),
        proto::plan::OpType::InnerMatch,
        StringLiteral("beta"));
    auto score_eq_40 = std::make_shared<expr::UnaryRangeFilterExpr>(
        expr::ColumnInfo(score_fid, DataType::INT64),
        proto::plan::OpType::Equal,
        Int64Literal(40));
    auto pred = std::make_shared<expr::LogicalBinaryExpr>(
        expr::LogicalBinaryExpr::OpType::And, title_like_beta, score_eq_40);

    query::PlaceholderGroup ph_group;
    ph_group.emplace_back();
    ph_group.back().element_level_ = false;

    g_hint_in_filter_hook_calls.store(0, std::memory_order_relaxed);
    SegcoreRegisterInFilterDecisionHook(
        +[](double, int64_t, int64_t, bool) -> bool {
            g_hint_in_filter_hook_calls.fetch_add(1, std::memory_order_relaxed);
            return true;
        });
    struct HookResetGuard {
        ~HookResetGuard() {
            SegcoreRegisterInFilterDecisionHook(nullptr);
        }
    } hook_guard;

    auto prefetch_pool = std::make_shared<folly::CPUThreadPoolExecutor>(1);

    auto run_filter_bits = [&](int32_t auto_sample_rows,
                               query::PlanOptions opts) {
        milvus::SearchInfo search_info;
        search_info.field_id_ = vec_fid;
        search_info.topk_ = 5;
        search_info.in_filter_execution = true;
        search_info.auto_in_filter_sample_rows = auto_sample_rows;

        auto qc = std::make_shared<exec::QueryContext>(
            DEAFULT_QUERY_ID, segment.get(), n, MAX_TIMESTAMP, 0, 0, opts);
        qc->set_read_schema(schema);
        qc->set_read_snapshot(segment->CaptureReadSnapshot());
        qc->set_search_info(search_info);
        qc->set_placeholder_group(&ph_group);

        auto logical = std::make_shared<plan::FilterBitsNode>(
            "filter", pred, std::vector<plan::PlanNodePtr>{});
        auto task = exec::Task::Create(
            "hint_in_filter_test", plan::PlanFragment(logical), 0, qc);
        exec::DriverContext driver(task, 0, 0, 0, 0);
        exec::PhyFilterBitsNode node(0, &driver, logical);
        node.PrefetchAsync(prefetch_pool);
        node.WaitPrefetch();
        auto out = node.GetOutput();
        return std::make_pair(std::move(qc), std::move(out));
    };

    // 1. Control without index_hints: both explicit (sample_rows=0) and auto
    //    (sample_rows=32) in_filter admit OffsetPredicate and emit all-zero bits.
    for (int32_t sample_rows : {0, 32}) {
        g_hint_in_filter_hook_calls.store(0, std::memory_order_relaxed);
        auto [qc, out] = run_filter_bits(sample_rows, query::PlanOptions{});
        ASSERT_NE(qc->offset_predicate, nullptr);
        ASSERT_NE(out, nullptr);
        EXPECT_EQ(g_hint_in_filter_hook_calls.load(std::memory_order_relaxed),
                  sample_rows > 0 ? 1 : 0);
        auto col = std::static_pointer_cast<ColumnVector>(out->child(0));
        TargetBitmapView excluded(col->GetRawData(), col->size());
        for (size_t i = 0; i < n; ++i) {
            EXPECT_FALSE(excluded[i]) << "row " << i;
        }
    }

    // 2. With usable index_hints: both explicit and auto in_filter must bypass
    //    in_filter admission, evaluate Pre-Filter via the hinted NGRAM index,
    //    and return the real exclusion bitmap (only row 3 passes -> bit 3 == 0).
    for (int32_t sample_rows : {0, 32}) {
        g_hint_in_filter_hook_calls.store(0, std::memory_order_relaxed);
        query::PlanOptions opts;
        opts.index_hints = {{.field_id = title_fid.get(),
                             .index_id = kTitleNg3Id,
                             .index_name = "idx_title_ng3"}};
        opts.index_hint_strict = true;
        opts.feature_recorder = std::make_shared<FeatureRecorder>();

        auto [qc, out] = run_filter_bits(sample_rows, opts);
        EXPECT_EQ(qc->offset_predicate, nullptr);
        EXPECT_EQ(g_hint_in_filter_hook_calls.load(std::memory_order_relaxed),
                  0);
        ASSERT_NE(out, nullptr);
        auto col = std::static_pointer_cast<ColumnVector>(out->child(0));
        TargetBitmapView excluded(col->GetRawData(), col->size());
        for (size_t i = 0; i < n; ++i) {
            EXPECT_EQ(excluded[i], i != 3) << "row " << i;
        }
        const uint64_t bits = opts.feature_recorder->Bits();
        EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::FilterPathNgramIndex));
        EXPECT_TRUE(HasFeatureBit(bits, FeatureBit::ScalarIndexNgram));
    }

    // 3. With strict unusable index_hints: both explicit and auto in_filter
    //    must reject instead of silently bypassing ValidateStrictIndexHints.
    for (int32_t sample_rows : {0, 32}) {
        g_hint_in_filter_hook_calls.store(0, std::memory_order_relaxed);
        query::PlanOptions opts;
        opts.index_hints = {{.field_id = title_fid.get(),
                             .index_id = kTitleInvId,
                             .index_name = "idx_title_inv"}};
        opts.index_hint_strict = true;

        try {
            (void)run_filter_bits(sample_rows, opts);
            FAIL() << "expected strict index_hints rejection with sample_rows="
                   << sample_rows;
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::InvalidParameter);
            EXPECT_NE(std::string(err.what())
                          .find("index_hints index \"idx_title_inv\" on field "
                                "\"title\" cannot be satisfied (strict mode): "
                                "unsupported_op"),
                      std::string::npos)
                << err.what();
        }
        EXPECT_EQ(g_hint_in_filter_hook_calls.load(std::memory_order_relaxed),
                  0);
    }
}
